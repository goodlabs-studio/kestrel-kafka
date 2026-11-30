// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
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
// of it is applied, and it is one occurrence; and
// When a topic predicate names an API that names no topics, the rule is refused and never armed as an unscoped rule.

func topicErrorRule(api int32, id, topic string, code int32) *remotev1.FaultRuleSpec {
	rule := &remotev1.FaultRuleSpec{
		RuleId:   id,
		Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	}
	return rule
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

func topicExists(t *testing.T, addr, topic string) bool {
	t.Helper()
	got := metadataReports(t, addr, topic, []string{topic})
	return got["partitionCount"] != "0" && got["topicError"] == "0"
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
	if resp := createTopicsRaw(t, addr, "other"); resp.Topics[0].ErrorCode != 0 || !topicExists(t, addr, "other") {
		t.Fatalf("a request that names only another topic is not matched: %+v", resp.Topics)
	}
	resp := createTopicsRaw(t, addr, "bystander", "wanted")
	if len(resp.Topics) != 2 || resp.Topics[0].ErrorCode != int16(notController) || resp.Topics[1].ErrorCode != int16(notController) {
		t.Fatalf("the whole request that names the topic is answered with the error for every topic it names: %+v", resp.Topics)
	}
	if topicExists(t, addr, "bystander") || topicExists(t, addr, "wanted") {
		t.Fatal("a request answered NOT_CONTROLLER must apply nothing, not even for the topic the rule did not name")
	}
	if resp := createTopicsRaw(t, addr, "wanted"); resp.Topics[0].ErrorCode != 0 || !topicExists(t, addr, "wanted") {
		t.Fatalf("the rule fired once, so the next request is the cluster's own: %+v", resp.Topics)
	}
	f.waitFault(t, id, "create", waitFired, 20000)

	// DeleteTopics: the same, and a delete that is answered the error deletes none of its topics.
	f.arm(t, id, "d1", topicErrorRule(int32(kmsg.DeleteTopics), "delete", "wanted", notController))
	if resp := deleteTopicsRaw(t, addr, "other"); resp.Topics[0].ErrorCode != 0 || topicExists(t, addr, "other") {
		t.Fatalf("a delete that names only another topic is the cluster's own and deletes it: %+v", resp.Topics)
	}
	createTopicsRaw(t, addr, "other") // put it back: the next delete names it together with the topic of the rule
	resp2 := deleteTopicsRaw(t, addr, "other", "wanted")
	if len(resp2.Topics) != 2 || resp2.Topics[0].ErrorCode != int16(notController) || resp2.Topics[1].ErrorCode != int16(notController) {
		t.Fatalf("the whole delete that names the topic is answered with the error for every topic it names: %+v", resp2.Topics)
	}
	if !topicExists(t, addr, "other") || !topicExists(t, addr, "wanted") {
		t.Fatal("a delete answered NOT_CONTROLLER deletes none of its topics")
	}
	f.waitFault(t, id, "delete", waitFired, 20000)

	// A partition is never part of the predicate: the backend refuses it and arms nothing; and a topic predicate on an API that
	// names no topics is refused naming the cell it lacks, never armed as a rule for every request of the API.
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
	// What a backend that lacks the cell does is a property of the Java handle (FaultCapabilities.required names the cell and the
	// backend is refused before anything is sent): AdminFaultContract and its bites test.
	f.finish(t, id, "f")
}
