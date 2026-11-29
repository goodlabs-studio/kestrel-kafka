// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// R01 (pre-merge review of 2026-11-26): a controller request delegated by a broker that is not the controller must keep the
// authentication and the authorisation of the client that made it. The delegated copy used to run as the backend's own trusted
// request, and the delegating control ran before kfake's SASL admission, so a client that had not authenticated, or that had no
// ACL for the operation, changed the cluster through any broker but the controller.

// delegationAuthCluster is a two-broker cluster with SASL and ACLs, delegation on, and these principals: root (superuser), nobody
// (no ACL), topics (every operation on the topics "t-*"), and victim (a SCRAM principal root may rotate and nobody may not).
func delegationAuthCluster(t *testing.T) (c *Cluster, controllerBroker, otherBroker int32) {
	t.Helper()
	c, err := Start(Spec{Brokers: 2, Major: 3, Minor: 7, SASL: &SASL{Authorisation: true, Users: []SASLUser{
		{Mechanism: "PLAIN", Name: "root", Password: "pw-root", Superuser: true},
		{Mechanism: "PLAIN", Name: "nobody", Password: "pw-nobody"},
		{Mechanism: "PLAIN", Name: "topics", Password: "pw-topics", ACLs: []ACL{
			{Resource: ACLTopic, Name: "t-", Prefixed: true, Operation: ACLCreate, Allow: true},
			{Resource: ACLTopic, Name: "t-", Prefixed: true, Operation: ACLDescribe, Allow: true},
			{Resource: ACLTopic, Name: "t-", Prefixed: true, Operation: ACLDelete, Allow: true},
			{Resource: ACLTopic, Name: "t-", Prefixed: true, Operation: ACLAlter, Allow: true},
		}},
		{Mechanism: "SCRAM-SHA-256", Name: "victim", Password: "pw-victim"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	c.InstallControllerDelegation(func() string { return "request-under-test" }, func(DelegationReport) {})
	c.SetControllerForwarding(true)
	controllerBroker = c.Controller()
	return c, controllerBroker, (controllerBroker + 1) % 2
}

// as sends req to the broker (never routed to the controller by the client) as the principal, who authenticates with PLAIN, or without
// authenticating when user is empty.
func as(t *testing.T, c *Cluster, broker int32, user string, req kmsg.Request) (kmsg.Response, error) {
	t.Helper()
	opts := []kgo.Opt{kgo.SeedBrokers(c.Addrs()...), kgo.RequestRetries(0)}
	if user != "" {
		opts = append(opts, kgo.SASL(plain.Auth{User: user, Pass: "pw-" + user}.AsMechanism()))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return cl.Broker(int(broker)).RetriableRequest(ctx, req)
}

// partitionsOf is the number of partitions the cluster has for the topic, as root sees it, or -1 when there is no such topic.
func partitionsOf(t *testing.T, c *Cluster, topic string) int {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	resp, err := as(t, c, c.Controller(), "root", req)
	if err != nil {
		t.Fatalf("root reads the cluster's state: %v", err)
	}
	topics := resp.(*kmsg.MetadataResponse).Topics
	if len(topics) != 1 || topics[0].ErrorCode != 0 {
		return -1
	}
	return len(topics[0].Partitions)
}

func createTopicsRequest(topic string) *kmsg.CreateTopicsRequest {
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	return req
}

func createPartitionsRequest(topic string, total int32) *kmsg.CreatePartitionsRequest {
	req := kmsg.NewPtrCreatePartitionsRequest()
	req.TimeoutMillis = 5000
	rt := kmsg.NewCreatePartitionsRequestTopic()
	rt.Topic, rt.Count = topic, total
	req.Topics = append(req.Topics, rt)
	return req
}

func deleteTopicsRequest(topic string) *kmsg.DeleteTopicsRequest {
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.TimeoutMillis = 5000
	dt := kmsg.NewDeleteTopicsRequestTopic()
	dt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, dt)
	return req
}

func rotateVictimRequest() *kmsg.AlterUserSCRAMCredentialsRequest {
	req := kmsg.NewPtrAlterUserSCRAMCredentialsRequest()
	up := kmsg.NewAlterUserSCRAMCredentialsRequestUpsertion()
	up.Name, up.Mechanism, up.Iterations, up.Salt, up.SaltedPassword = "victim", 1, 4096, make([]byte, 16), make([]byte, 32)
	req.Upsertions = append(req.Upsertions, up)
	return req
}

func victimAuthenticates(t *testing.T, c *Cluster) bool {
	t.Helper()
	return metadataWith(t, c, kgo.SASL(scram.Auth{User: "victim", Pass: "pw-victim"}.AsSha256Mechanism())) == nil
}

// Given delegation on, when a client that has not authenticated puts a controller request to a broker that is not the controller,
// then it is refused as it would be by the controller itself (the connection is not served) and the cluster is unchanged.
func TestADelegatedRequestOfAClientThatDidNotAuthenticateIsNeverServed(t *testing.T) {
	c, _, other := delegationAuthCluster(t)
	addr := c.Addrs()[other]
	for name, req := range map[string]kmsg.Request{
		"CreateTopics":              createTopicsRequest("t-anonymous"),
		"AlterUserScramCredentials": rotateVictimRequest(),
	} {
		// The bytes of the request on a connection that never ran SASL: no client library is in the way of the request.
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		resp, err := exchange(conn, req, 7)
		_ = conn.Close()
		if err == nil {
			t.Fatalf("%s: a client that never authenticated was answered by a SASL cluster: %+v", name, resp)
		}
	}
	if got := partitionsOf(t, c, "t-anonymous"); got != -1 {
		t.Fatalf("the independent witness shows the topic the anonymous client asked for: %d partitions", got)
	}
	if !victimAuthenticates(t, c) {
		t.Fatal("the independent witness shows the credential of victim was changed by an anonymous client")
	}
}

// Given delegation on and ACLs, when a principal without the ACL puts each controller request to a broker that is not the controller,
// then the answer is the authorisation error the controller gives that principal on its own connection, and the cluster is unchanged;
// when an authorised principal does, it is executed.
func TestADelegatedRequestKeepsTheAuthorisationOfThePrincipalWhoMadeIt(t *testing.T) {
	c, controller, other := delegationAuthCluster(t)

	// CreateTopics.
	resp, err := as(t, c, other, "nobody", createTopicsRequest("t-denied"))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode; code != kerr.TopicAuthorizationFailed.Code {
		t.Fatalf("CreateTopics by a principal with no ACL: %d, want TOPIC_AUTHORIZATION_FAILED", code)
	}
	if got := partitionsOf(t, c, "t-denied"); got != -1 {
		t.Fatalf("the topic was created for a principal that may not: %d partitions", got)
	}
	resp, err = as(t, c, other, "topics", createTopicsRequest("t-allowed"))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode; code != 0 {
		t.Fatalf("CreateTopics by a principal with the ACL: %d", code)
	}
	if got := partitionsOf(t, c, "t-allowed"); got != 1 {
		t.Fatalf("the authorised creation took effect: %d partitions", got)
	}

	// CreatePartitions.
	resp, err = as(t, c, other, "nobody", createPartitionsRequest("t-allowed", 3))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.CreatePartitionsResponse).Topics[0].ErrorCode; code != kerr.TopicAuthorizationFailed.Code {
		t.Fatalf("CreatePartitions by a principal with no ACL: %d", code)
	}
	if got := partitionsOf(t, c, "t-allowed"); got != 1 {
		t.Fatalf("the partitions were expanded for a principal that may not: %d", got)
	}
	resp, err = as(t, c, other, "topics", createPartitionsRequest("t-allowed", 3))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.CreatePartitionsResponse).Topics[0].ErrorCode; code != 0 {
		t.Fatalf("CreatePartitions by a principal with the ACL: %d", code)
	}
	if got := partitionsOf(t, c, "t-allowed"); got != 3 {
		t.Fatalf("the authorised expansion took effect: %d partitions", got)
	}

	// DeleteTopics.
	resp, err = as(t, c, other, "nobody", deleteTopicsRequest("t-allowed"))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.DeleteTopicsResponse).Topics[0].ErrorCode; code != kerr.TopicAuthorizationFailed.Code {
		t.Fatalf("DeleteTopics by a principal with no ACL: %d", code)
	}
	if got := partitionsOf(t, c, "t-allowed"); got != 3 {
		t.Fatalf("the topic was deleted for a principal that may not: %d", got)
	}
	resp, err = as(t, c, other, "topics", deleteTopicsRequest("t-allowed"))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.DeleteTopicsResponse).Topics[0].ErrorCode; code != 0 {
		t.Fatalf("DeleteTopics by a principal with the ACL: %d", code)
	}
	if got := partitionsOf(t, c, "t-allowed"); got != -1 {
		t.Fatalf("the authorised deletion took effect: %d partitions", got)
	}

	// AlterUserScramCredentials.
	resp, err = as(t, c, other, "nobody", rotateVictimRequest())
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.AlterUserSCRAMCredentialsResponse).Results[0].ErrorCode; code != kerr.ClusterAuthorizationFailed.Code {
		t.Fatalf("AlterUserScramCredentials by a principal with no ACL: %d", code)
	}
	if !victimAuthenticates(t, c) {
		t.Fatal("the independent witness shows the credential of victim was changed for a principal that may not")
	}
	resp, err = as(t, c, other, "root", rotateVictimRequest())
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.AlterUserSCRAMCredentialsResponse).Results[0].ErrorCode; code != 0 {
		t.Fatalf("AlterUserScramCredentials by the superuser: %d", code)
	}
	if victimAuthenticates(t, c) {
		t.Fatal("the authorised rotation took effect: the old password no longer authenticates")
	}

	// The same requests put to the controller itself answer the same, which is what keeping the authorisation means.
	resp, err = as(t, c, controller, "nobody", createTopicsRequest("t-denied"))
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode; code != kerr.TopicAuthorizationFailed.Code {
		t.Fatalf("on the controller itself: %d", code)
	}
}
