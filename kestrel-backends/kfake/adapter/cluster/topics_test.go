// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

type topicInfo struct {
	id         [16]byte
	partitions int
	exists     bool
}

func request[R kmsg.Response](t *testing.T, bootstrap string, req kmsg.Request) R {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("%T: %v", req, err)
	}
	return resp.(R)
}

// describe is what a client reads from Metadata about one topic.
func describe(t *testing.T, bootstrap, topic string, autoCreate bool) topicInfo {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = autoCreate
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	resp := request[*kmsg.MetadataResponse](t, bootstrap, req)
	if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != 0 {
		return topicInfo{}
	}
	return topicInfo{id: resp.Topics[0].TopicID, partitions: len(resp.Topics[0].Partitions), exists: true}
}

func topicConfigs(t *testing.T, bootstrap, topic string) map[string]string {
	t.Helper()
	req := kmsg.NewPtrDescribeConfigsRequest()
	res := kmsg.NewDescribeConfigsRequestResource()
	res.ResourceType = kmsg.ConfigResourceTypeTopic
	res.ResourceName = topic
	req.Resources = append(req.Resources, res)
	resp := request[*kmsg.DescribeConfigsResponse](t, bootstrap, req)
	out := map[string]string{}
	for _, r := range resp.Resources {
		for _, c := range r.Configs {
			if c.Value != nil {
				out[c.Name] = *c.Value
			}
		}
	}
	return out
}

func startTopics(t *testing.T, spec Spec) *Cluster {
	t.Helper()
	spec.Brokers, spec.Major, spec.Minor = 1, 3, 7
	c, err := Start(spec)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestAStartupTopicWithConfigsIsCreatedAndReportsThemBack(t *testing.T) {
	c := startTopics(t, Spec{Topics: []Topic{
		{Name: "plain", Partitions: 1},
		{Name: "configured", Partitions: 3, Configs: map[string]string{"retention.ms": "123456", "cleanup.policy": "compact"}},
	}})
	got := describe(t, c.Addrs()[0], "configured", false)
	if !got.exists || got.partitions != 3 {
		t.Fatalf("configured topic: %+v", got)
	}
	configs := topicConfigs(t, c.Addrs()[0], "configured")
	if configs["retention.ms"] != "123456" || configs["cleanup.policy"] != "compact" {
		t.Fatalf("configs reported back: %v", configs)
	}
	if !describe(t, c.Addrs()[0], "plain", false).exists {
		t.Fatal("the topic without configs is missing")
	}
}

func TestTopicsAreCreatedAndDeletedWhileTheClusterRuns(t *testing.T) {
	c := startTopics(t, Spec{})
	addr := c.Addrs()[0]
	if describe(t, addr, "late", false).exists {
		t.Fatal("a topic nobody created exists")
	}

	if err := c.CreateTopic("late", 2, map[string]string{"retention.ms": "999"}); err != nil {
		t.Fatal(err)
	}
	first := describe(t, addr, "late", false)
	if !first.exists || first.partitions != 2 || first.id == ([16]byte{}) {
		t.Fatalf("created topic as a client sees it: %+v", first)
	}
	if again := describe(t, addr, "late", false); again.id != first.id {
		t.Fatal("the topic id changed between two reads")
	}
	if topicConfigs(t, addr, "late")["retention.ms"] != "999" {
		t.Fatal("a topic created at runtime does not report its configs")
	}

	if err := c.DeleteTopic("late"); err != nil {
		t.Fatal(err)
	}
	if describe(t, addr, "late", false).exists {
		t.Fatal("a deleted topic is still in Metadata")
	}
	if err := c.CreateTopic("late", 2, nil); err != nil {
		t.Fatal(err)
	}
	if recreated := describe(t, addr, "late", false); recreated.id == first.id {
		t.Fatal("a topic created again kept the id of the one that was deleted")
	}
}

func TestACreateOrDeleteThatCannotHappenIsAnError(t *testing.T) {
	c := startTopics(t, Spec{Topics: []Topic{{Name: "there", Partitions: 1}}})
	if err := c.CreateTopic("there", 1, nil); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("creating a topic that exists: %v, want ErrAlreadyExists", err)
	}
	if err := c.DeleteTopic("not-there"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleting a topic that does not exist: %v, want ErrNotFound", err)
	}
	if err := c.MoveLeader("not-there", 0, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("moving the leader of a partition that does not exist: %v, want ErrNotFound", err)
	}
}

func TestAutoCreationCreatesATopicOnlyWhenAsked(t *testing.T) {
	on := startTopics(t, Spec{AutoCreate: AutoCreate{Enabled: true, Partitions: 4}})
	if got := describe(t, on.Addrs()[0], "auto", true); !got.exists || got.partitions != 4 {
		t.Fatalf("auto-created topic: %+v", got)
	}
	if describe(t, on.Addrs()[0], "declined", false).exists {
		t.Fatal("a client that did not allow creation got a topic")
	}

	off := startTopics(t, Spec{})
	if describe(t, off.Addrs()[0], "auto", true).exists {
		t.Fatal("a topic was created although auto-creation is off")
	}
}

func TestATopicCreatedThroughTheClusterIsNotARequest(t *testing.T) {
	c := startTopics(t, Spec{})
	seen := 0
	c.Engine().Subscribe(func(_ requestmatch.Request) { seen++ })
	if err := c.CreateTopic("quiet", 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteTopic("quiet"); err != nil {
		t.Fatal(err)
	}
	if seen != 0 {
		t.Fatalf("topic administration was counted as %d requests", seen)
	}
}
