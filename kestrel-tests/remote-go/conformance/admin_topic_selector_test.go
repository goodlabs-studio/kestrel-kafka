// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The topic predicate of the administrative topic requests (ADR-0005 amendment of #58, `fault.match.api-19/20/37.topic`) over the
// remote protocol, against the real sidecar and with requests written by hand, so no client retries or interprets an answer. It is
// an extension of the existing selector (`FaultSelector.topic`, no wire change) and is not a catalogue row of its own.
//
// Given a rule that fails CreateTopics, DeleteTopics or CreatePartitions with an error and names one topic,
// When a request names only another topic, then it is answered by the cluster and does not count;
// When a request names the topic among others, then the WHOLE request is answered with the error for every topic it names, nothing
// of it is applied (no topic created, deleted or grown), and it is one occurrence, evidenced by the rule's own matched and applied
// events; and
// When a topic predicate names an API that names no topics, or a partition is named, the rule is refused, nothing is armed, and it
// is never armed as an unscoped rule.
// (A backend that lacks the cell is refused UNSUPPORTED naming it: HostContractTest in the Java host and AdminFaultContract.)

const unknownTopicOrPartition = int16(3)

func topicErrorRule(api int32, id, topic string, code int32) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId:   id,
		Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	}
}

func createTopicsRaw(t *testing.T, addr string, names ...string) *kmsg.CreateTopicsResponse {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(4)
	req.TimeoutMillis = 5000
	for _, n := range names {
		ct := kmsg.NewCreateTopicsRequestTopic()
		ct.Topic, ct.NumPartitions, ct.ReplicationFactor = n, 1, 1
		req.Topics = append(req.Topics, ct)
	}
	resp := kmsg.NewPtrCreateTopicsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 4)); err != nil {
		t.Fatal(err)
	}
	return resp
}

func deleteTopicsRaw(t *testing.T, addr string, names ...string) *kmsg.DeleteTopicsResponse {
	t.Helper()
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.SetVersion(3) // v4 and later have the flexible header, which rawAnswer does not write
	req.TimeoutMillis = 5000
	req.TopicNames = names
	resp := kmsg.NewPtrDeleteTopicsResponse()
	resp.SetVersion(3)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 3)); err != nil {
		t.Fatal(err)
	}
	return resp
}

// growRaw asks CreatePartitions (v1, the last version with the plain header) to raise each topic to count partitions.
func growRaw(t *testing.T, addr string, count int32, names ...string) *kmsg.CreatePartitionsResponse {
	t.Helper()
	req := kmsg.NewPtrCreatePartitionsRequest()
	req.SetVersion(1)
	req.TimeoutMillis = 5000
	for _, n := range names {
		rt := kmsg.NewCreatePartitionsRequestTopic()
		rt.Topic, rt.Count = n, count
		req.Topics = append(req.Topics, rt)
	}
	resp := kmsg.NewPtrCreatePartitionsResponse()
	resp.SetVersion(1)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 1)); err != nil {
		t.Fatal(err)
	}
	return resp
}

// topicState is what Metadata says of topic: its error code and its partition count.
func topicState(t *testing.T, addr, topic string) (code int16, partitions int) {
	t.Helper()
	got := metadataReports(t, addr, topic, []string{topic})
	var c, p int
	if _, err := fmt.Sscan(got["topicError"], &c); err != nil {
		t.Fatalf("topic error %q: %v", got["topicError"], err)
	}
	if _, err := fmt.Sscan(got["partitionCount"], &p); err != nil {
		t.Fatalf("partition count %q: %v", got["partitionCount"], err)
	}
	return int16(c), p
}

func requireTopic(t *testing.T, addr, topic string, wantPartitions int, why string) {
	t.Helper()
	if code, n := topicState(t, addr, topic); code != 0 || n != wantPartitions {
		t.Fatalf("%s: %s has error %d and %d partitions, want none and %d", why, topic, code, n, wantPartitions)
	}
}

// requireAbsent requires the cluster's own answer for a topic that does not exist, not any error.
func requireAbsent(t *testing.T, addr, topic, why string) {
	t.Helper()
	if code, _ := topicState(t, addr, topic); code != unknownTopicOrPartition {
		t.Fatalf("%s: %s must be UNKNOWN_TOPIC_OR_PARTITION (%d), the metadata says %d", why, topic, unknownTopicOrPartition, code)
	}
}

// requireFiredBy requires, for the rule, a FIRED wait (not a timeout, an observation failure or a release) carrying the rule's own
// applied event and a MATCHED wait carrying its matched event, so the evidence of the fault is the backend's record and not only
// the wire answer.
func requireFiredBy(t *testing.T, f *fixture, session, rule string) {
	t.Helper()
	applied := f.waitFault(t, session, rule, waitFired, 20000)
	if applied.GetFired().GetFaultApplied().GetRuleId() != rule {
		t.Fatalf("rule %s: the FIRED wait does not carry its applied event: %v", rule, applied)
	}
	matched := f.waitFault(t, session, rule, waitMatched, 20000)
	if matched.GetFired().GetRuleMatched().GetRuleId() != rule {
		t.Fatalf("rule %s: the MATCHED wait does not carry its matched event: %v", rule, matched)
	}
}

func TestAnAdministrativeRuleThatNamesATopicAnswersTheWholeRequestThatNamesItAndAppliesNothingAndIsNeverArmedUnscoped(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const notController = int32(41)

	// CreateTopics: a request that names only another topic is the cluster's own; one that names the topic among others is
	// answered NOT_CONTROLLER for EVERY topic it names, creates none of them, and is one occurrence.
	f.arm(t, id, "c1", topicErrorRule(int32(kmsg.CreateTopics), "create", "wanted", notController))
	if resp := createTopicsRaw(t, addr, "other"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("a request that names only another topic is not matched: %+v", resp.Topics)
	}
	requireTopic(t, addr, "other", 1, "created by the cluster's own answer")
	resp := createTopicsRaw(t, addr, "bystander", "wanted")
	if len(resp.Topics) != 2 || resp.Topics[0].ErrorCode != int16(notController) || resp.Topics[1].ErrorCode != int16(notController) {
		t.Fatalf("the whole request that names the topic is answered with the error for every topic it names: %+v", resp.Topics)
	}
	requireAbsent(t, addr, "bystander", "a request answered NOT_CONTROLLER applies nothing, not even for the topic the rule did not name")
	requireAbsent(t, addr, "wanted", "a request answered NOT_CONTROLLER applies nothing")
	if resp := createTopicsRaw(t, addr, "wanted"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("the rule fired once, so the next request is the cluster's own: %+v", resp.Topics)
	}
	requireTopic(t, addr, "wanted", 1, "created once the fault was consumed")
	requireFiredBy(t, f, id, "create")

	// DeleteTopics: the same, and a delete that is answered the error deletes none of its topics.
	f.arm(t, id, "d1", topicErrorRule(int32(kmsg.DeleteTopics), "delete", "wanted", notController))
	if resp := deleteTopicsRaw(t, addr, "other"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("a delete that names only another topic is the cluster's own: %+v", resp.Topics)
	}
	requireAbsent(t, addr, "other", "deleted by the cluster's own answer")
	createTopicsRaw(t, addr, "other") // put it back: the next delete names it together with the topic of the rule
	resp2 := deleteTopicsRaw(t, addr, "other", "wanted")
	if len(resp2.Topics) != 2 || resp2.Topics[0].ErrorCode != int16(notController) || resp2.Topics[1].ErrorCode != int16(notController) {
		t.Fatalf("the whole delete that names the topic is answered with the error for every topic it names: %+v", resp2.Topics)
	}
	requireTopic(t, addr, "other", 1, "a delete answered NOT_CONTROLLER deletes none of its topics")
	requireTopic(t, addr, "wanted", 1, "a delete answered NOT_CONTROLLER deletes none of its topics")
	requireFiredBy(t, f, id, "delete")

	// CreatePartitions: a request that names only another topic grows it; one that names the topic among others is answered
	// NOT_CONTROLLER for every topic it names and grows none of them; the next request grows.
	f.arm(t, id, "g1", topicErrorRule(int32(kmsg.CreatePartitions), "grow", "wanted", notController))
	if resp := growRaw(t, addr, 2, "other"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("a request that names only another topic is not matched: %+v", resp.Topics)
	}
	requireTopic(t, addr, "other", 2, "grown by the cluster's own answer")
	resp3 := growRaw(t, addr, 3, "other", "wanted")
	if len(resp3.Topics) != 2 || resp3.Topics[0].ErrorCode != int16(notController) || resp3.Topics[1].ErrorCode != int16(notController) {
		t.Fatalf("the whole request that names the topic is answered with the error for every topic it names: %+v", resp3.Topics)
	}
	requireTopic(t, addr, "other", 2, "no partition count changes under an answered NOT_CONTROLLER (the topic the rule did not name)")
	requireTopic(t, addr, "wanted", 1, "no partition count changes under an answered NOT_CONTROLLER (the topic the rule named)")
	if resp := growRaw(t, addr, 2, "wanted"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("the rule fired once, so the next request is the cluster's own: %+v", resp.Topics)
	}
	requireTopic(t, addr, "wanted", 2, "grown once the fault was consumed")
	requireFiredBy(t, f, id, "grow")

	// A partition is never part of the predicate: the backend refuses it and arms nothing; and a topic predicate on an API that
	// names no topics is refused as unmatchable, never armed for every request of the API.
	partitioned := topicErrorRule(int32(kmsg.CreateTopics), "p1", "wanted", notController)
	zero := uint32(0)
	partitioned.Selector.Partition = &zero
	refused, err := f.armRaw(id, "p1", partitioned)
	if err != nil || refused.GetState() != remotev1.OperationState_FAILED ||
		refused.GetError().GetKind() != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a partition of an administrative request is refused and nothing is armed: %v %v", refused, err)
	}
	hb, err := f.armRaw(id, "h1", topicErrorRule(int32(kmsg.Heartbeat), "hb", "wanted", 25))
	if err != nil || hb.GetState() != remotev1.OperationState_FAILED || hb.GetError().GetKind() != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a topic predicate on an API that names no topics is refused as unmatchable, never armed for every request of the API: %v %v", hb, err)
	}
	armed := f.armed(t, id)
	for _, rejected := range []string{"p1", "hb"} {
		if slices.Contains(armed, rejected) {
			t.Fatalf("the rejected rule %s is armed: %v", rejected, armed)
		}
	}
	// And the cluster is unscathed by them: an administrative request is still the cluster's own.
	if resp := createTopicsRaw(t, addr, "after-refusals"); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("a refused rule must not act on any request: %+v", resp.Topics)
	}
	f.finish(t, id, "f")
}
