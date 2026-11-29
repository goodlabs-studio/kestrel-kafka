// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// R02 (pre-merge review of 2026-11-26): the maximum message size is enforced by kfake itself, in its Produce handler, from the topic
// configuration as it is now. The sidecar used to enforce a second, remembered copy of the limit a topic was created with, which kept
// answering after a client changed or deleted the topic and answered before kfake's own authorisation and leadership checks. These tests
// state the behaviour of the one limit there is.

func sizeClient(t *testing.T, addrs []string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addrs...), kgo.DefaultProduceTopic("t"),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.ProducerBatchMaxBytes(1_000_000),
		kgo.ProducerBatchCompression(kgo.NoCompression())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func produceOf(t *testing.T, cl *kgo.Client, size int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Value: bytes.Repeat([]byte("x"), size)}).FirstErr()
}

func setMaxMessageBytes(t *testing.T, cl *kgo.Client, topic, value string) {
	t.Helper()
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType, res.ResourceName = kmsg.ConfigResourceTypeTopic, topic
	cfg := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	cfg.Name, cfg.Op, cfg.Value = "max.message.bytes", kmsg.IncrementalAlterConfigOpSet, &value
	res.Configs = append(res.Configs, cfg)
	req.Resources = append(req.Resources, res)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.Resources[0].ErrorCode; code != 0 {
		t.Fatalf("IncrementalAlterConfigs of %s: %d", topic, code)
	}
}

func startLimited(h *harness, id string, brokers uint32, topic string, limit string) *wire.StartSessionResponse {
	s := spec(brokers, nil)
	s.Topics = []*wire.TopicSpec{{Name: topic, Partitions: 1, Configs: map[string]string{"max.message.bytes": limit}}}
	return h.start(id, s)
}

// Given a topic created with max.message.bytes=200, when a client changes it with IncrementalAlterConfigs, then a Produce follows
// the new limit, up and down: the limit is the topic's configuration now, not the one it was created with.
func TestProduceFollowsAMaxMessageBytesChangedByIncrementalAlterConfigs(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := startLimited(h, "s1", 1, "t", "200")
	cl := sizeClient(t, started.BootstrapAddresses)

	if err := produceOf(t, cl, 1000); !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("premise: a record over the limit it was created with is refused: %v", err)
	}
	setMaxMessageBytes(t, cl, "t", "5000")
	if err := produceOf(t, cl, 1000); err != nil {
		t.Fatalf("the limit was raised to 5000, so a record of 1000 bytes is acknowledged: %v", err)
	}
	setMaxMessageBytes(t, cl, "t", "300")
	if err := produceOf(t, cl, 50); err != nil {
		t.Fatalf("a record within the lowered limit is acknowledged: %v", err)
	}
	if err := produceOf(t, cl, 500); !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("the limit was lowered to 300, so a record of 500 bytes is refused: %v", err)
	}
}

// Given a topic created with max.message.bytes=200, when it is deleted by a client and created again without the setting, then it
// has the default limit and a record of 1000 bytes is acknowledged: no limit outlives the topic that had it.
func TestADeletedAndRecreatedTopicInheritsNoLimitOfItsPredecessor(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := startLimited(h, "s1", 1, "t", "200")
	cl := sizeClient(t, started.BootstrapAddresses)
	if err := produceOf(t, cl, 1000); !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("premise: the topic refuses a record over its limit: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	del := kmsg.NewPtrDeleteTopicsRequest()
	dt := kmsg.NewDeleteTopicsRequestTopic()
	dt.Topic = kmsg.StringPtr("t")
	del.Topics = append(del.Topics, dt)
	del.TimeoutMillis = 5000
	dresp, err := del.RequestWith(ctx, cl)
	if err != nil || dresp.Topics[0].ErrorCode != 0 {
		t.Fatalf("delete: %v %+v", err, dresp)
	}
	create := kmsg.NewPtrCreateTopicsRequest()
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = "t", 1, 1
	create.Topics = append(create.Topics, ct)
	create.TimeoutMillis = 5000
	cresp, err := create.RequestWith(ctx, cl)
	if err != nil || cresp.Topics[0].ErrorCode != 0 {
		t.Fatalf("create: %v %+v", err, cresp)
	}
	fresh := sizeClient(t, started.BootstrapAddresses)
	if err := produceOf(t, fresh, 1000); err != nil {
		t.Fatalf("the recreated topic has no limit of 200 any more: %v", err)
	}
}

// Given a topic with max.message.bytes=200, the checks kfake makes before the size keep their precedence: a request that is not
// authorised is answered TOPIC_AUTHORIZATION_FAILED and one sent to a broker that is not the leader NOT_LEADER_OR_FOLLOWER, however
// large; a principal that may write, sending to the leader, gets MESSAGE_TOO_LARGE.
func TestAuthorisationAndLeadershipTakePrecedenceOverMessageTooLarge(t *testing.T) {
	h := newHarness(t, control.Options{})
	s := spec(2, nil)
	s.Topics = []*wire.TopicSpec{{Name: "t", Partitions: 1, Configs: map[string]string{"max.message.bytes": "200"}}}
	s.Security = &wire.SecuritySpec{Sasl: &wire.SaslSpec{Authorisation: true, Users: []*wire.SaslUser{
		{Mechanism: wire.SaslMechanism_SASL_MECHANISM_PLAIN, Name: "writer", Password: "pw-writer", Acls: []*wire.AclEntry{
			{Resource: wire.AclResource_ACL_RESOURCE_TOPIC, Name: "t", Pattern: wire.AclPattern_ACL_PATTERN_LITERAL, Operation: wire.AclOperation_ACL_OPERATION_ALL, Allow: true}}},
		{Mechanism: wire.SaslMechanism_SASL_MECHANISM_PLAIN, Name: "reader", Password: "pw-reader", Acls: []*wire.AclEntry{
			{Resource: wire.AclResource_ACL_RESOURCE_TOPIC, Name: "t", Pattern: wire.AclPattern_ACL_PATTERN_LITERAL, Operation: wire.AclOperation_ACL_OPERATION_DESCRIBE, Allow: true}}},
	}}}
	started := h.start("s1", s)

	oversized := func(t *testing.T, user string, toLeader bool) int16 {
		t.Helper()
		cl := sizeClient(t, started.BootstrapAddresses, kgo.SASL(plain.Auth{User: user, Pass: "pw-" + user}.AsMechanism()), kgo.RequestRetries(0))
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		meta, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		var leader int32 = -1
		for _, topic := range meta.Topics {
			if topic.Topic != nil && *topic.Topic == "t" {
				leader = topic.Partitions[0].Leader
			}
		}
		if leader < 0 {
			t.Fatalf("%s cannot see the topic: %+v", user, meta.Topics)
		}
		target := leader
		if !toLeader {
			target = (leader + 1) % 2
		}
		req := kmsg.NewPtrProduceRequest()
		req.Acks, req.TimeoutMillis = -1, 5000
		rt := kmsg.NewProduceRequestTopic()
		rt.Topic = "t"
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Partition, rp.Records = 0, bytes.Repeat([]byte("x"), 1000)
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		resp, err := cl.Broker(int(target)).RetriableRequest(ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", user, err)
		}
		return resp.(*kmsg.ProduceResponse).Topics[0].Partitions[0].ErrorCode
	}

	if code := oversized(t, "reader", true); code != kerr.TopicAuthorizationFailed.Code {
		t.Fatalf("an oversized Produce of a principal that may not write: %d, want TOPIC_AUTHORIZATION_FAILED", code)
	}
	if code := oversized(t, "writer", false); code != kerr.NotLeaderForPartition.Code {
		t.Fatalf("an oversized Produce sent to a broker that is not the leader: %d, want NOT_LEADER_OR_FOLLOWER", code)
	}
	if code := oversized(t, "writer", true); code != kerr.MessageTooLarge.Code {
		t.Fatalf("an oversized Produce of a principal that may write, to the leader: %d, want MESSAGE_TOO_LARGE", code)
	}
}
