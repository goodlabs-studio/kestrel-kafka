// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C202, C203 and C204 (#56, G08, G09, G23): a mutation as a rule's action, the targeted coordinator moves, and a typed error answered
// beside a response patch on one request, over the remote protocol against the real sidecar.

func (f *fixture) createBrokers(t *testing.T, key string, brokers uint32) *remotev1.Opened {
	t.Helper()
	req := createRequest(key, f.sess)
	req.Specification.Brokers = brokers
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateSession().GetOpened() == nil {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	return op.GetCreateSession().GetOpened()
}

func applyMutationRule(id string, api int32, group *string, topic *string, partition *uint32, nth uint32, scope remotev1.OccurrenceScope,
	phase remotev1.RequestPhase, m *remotev1.MutateStep) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId:   id,
		Selector: &remotev1.FaultSelector{ApiKey: &api, Group: group, Topic: topic, Partition: partition, Occurrence: nth, Scope: scope},
		Phase:    phase,
		Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_ApplyMutation{ApplyMutation: &remotev1.ApplyMutationAction{Mutation: m}}},
	}
}

func moveGroupStep(group *string, broker *int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_MoveGroupCoordinator{
		MoveGroupCoordinator: &remotev1.MoveGroupCoordinatorMutation{Group: group, BrokerId: broker}}}
}

func moveTxnStep(txn *string, broker *int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_MoveTransactionCoordinator{
		MoveTransactionCoordinator: &remotev1.MoveTransactionCoordinatorMutation{TransactionalId: txn, BrokerId: broker}}}
}

func (f *fixture) leaderOf(t *testing.T, id string) int32 {
	t.Helper()
	w := f.mustRead(t, id, topologyQ([]string{"t"}, nil), unordered)
	topics := w.GetPresent().GetTopology().GetTopics()
	if len(topics) != 1 || len(topics[0].GetPartitions()) != 1 {
		t.Fatalf("the topology names topic t with one partition: %v", w)
	}
	return int32(topics[0].GetPartitions()[0].GetLeader())
}

func (f *fixture) coordinatorsOf(t *testing.T, id string, groups ...string) map[string]int32 {
	t.Helper()
	w := f.mustRead(t, id, topologyQ(nil, groups), unordered)
	out := map[string]int32{}
	for _, c := range w.GetPresent().GetTopology().GetCoordinators() {
		out[c.GetGroup()] = int32(c.GetCoordinator())
	}
	if len(out) != len(groups) {
		t.Fatalf("the topology states each group's coordinator: %v", w)
	}
	return out
}

func TestC202_aMutationIsARulesActionArmedBeforeApplyAndTheNthProduceCompletesALeaderMoveOnceBeforeItsResponseAndTheTopologyWitnessesIt(t *testing.T) {
	f := newFixture(t)
	opened := f.createBrokers(t, "k1", 3)
	id := opened.GetSessionId()
	topic, partition := "t", uint32(0)
	before := remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY
	scope := remotev1.OccurrenceScope_OCCURRENCE_SCOPE_TOPIC_PARTITION

	// An action without its mutation, a leader move without its new leader, another phase and a secret-bearing mutation are refused.
	_, err := f.armRaw(id, "a1", applyMutationRule("m1", 0, nil, &topic, &partition, 2, scope, before, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	noLeader := &remotev1.MutateStep{Mutation: &remotev1.MutateStep_MoveLeader{MoveLeader: &remotev1.MoveLeaderMutation{
		Partition: &remotev1.TopicPartitionRef{Topic: "t"}}}}
	_, err = f.armRaw(id, "a2", applyMutationRule("m2", 0, nil, &topic, &partition, 2, scope, before, noLeader))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a3", applyMutationRule("m3", 0, nil, &topic, &partition, 2, scope, remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, moveLeaderStep("t", 0, 1)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	secret := scramChangeStep("u", "never-echoed")
	_, err = f.armRaw(id, "a4", applyMutationRule("m4", 0, nil, &topic, &partition, 2, scope, before, secret))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	for _, key := range []string{"a1", "a2", "a3", "a4"} {
		f.assertNoRecord(t, id, key)
	}
	// A cell the session does not advertise (a leader move on a Metadata request) is refused naming its id.
	_, err = f.armRaw(id, "a5", applyMutationRule("m5", 3, nil, nil, nil, 1, remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER, before, moveLeaderStep("t", 0, 1)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-apply.mutation.api-3.move-leader") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a5")

	was := f.leaderOf(t, id)
	target := (was + 1) % 3
	f.arm(t, id, "b1", applyMutationRule("move-on-second", 0, nil, &topic, &partition, 2, scope, before, moveLeaderStep("t", 0, target)))
	for i := 0; i < 3; i++ {
		produce(t, opened.GetBootstrapServers()[0])
		if i == 0 {
			if got := f.leaderOf(t, id); got != was {
				t.Fatalf("nothing moved before the 2nd Produce: leader %d, was %d", got, was)
			}
		}
	}
	fired := f.waitFault(t, id, "move-on-second", waitFired, 20000)
	if fired.GetFired().GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the wait returns the fault at the before-apply phase: %v", fired)
	}
	if got := f.leaderOf(t, id); got != target {
		t.Fatalf("the leader is the target once the trigger completed: %d, want %d", got, target)
	}
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	life := lifeOf(eventsOf(t, finished), "move-on-second")
	if len(life.armed) != 1 || len(life.applied) != 1 {
		t.Fatalf("the trace shows the rule armed once and applied once: %+v", life)
	}
}

func TestC203_aGroupCoordinatorMovesAloneStandaloneOrOnTheNthHeartbeatOfItsGroupAndAMoveThatWouldMoveNothingOrNamesNoGroupIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := f.createBrokers(t, "k1", 3)
	id := opened.GetSessionId()
	g1, g2 := "g1", "g2"
	empty := ""

	_, err := f.mutateRaw(id, "m0", moveGroupStep(nil, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.mutateRaw(id, "m0b", moveGroupStep(&empty, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.mutateRaw(id, "m0c", moveTxnStep(nil, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	// Standalone: the next broker, then a named one; the other group never moves.
	before := f.coordinatorsOf(t, id, g1, g2)
	f.mutate(t, id, "m1", moveGroupStep(&g1, nil))
	after := f.coordinatorsOf(t, id, g1, g2)
	if after[g1] != (before[g1]+1)%3 || after[g2] != before[g2] {
		t.Fatalf("g1 moved to the next broker after %d and g2 stayed: before %v after %v", before[g1], before, after)
	}
	dest := (after[g1] + 1) % 3
	f.mutate(t, id, "m2", moveGroupStep(&g1, &dest))
	if got := f.coordinatorsOf(t, id, g1)[g1]; got != dest {
		t.Fatalf("the destination named: %d, want %d", got, dest)
	}
	// What the cluster refuses (a move that would move nothing, a broker that is not a member) is a failed operation, not a refused call.
	for key, tc := range map[string]struct {
		broker int32
		kind   remotev1.ErrorKind
	}{"m3": {dest, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT}, "m4": {9, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND}} {
		broker := tc.broker
		op, err := f.mutateRaw(id, key, moveGroupStep(&g1, &broker))
		if err != nil || op.GetState() != remotev1.OperationState_FAILED || op.GetError().GetKind() != tc.kind {
			t.Fatalf("%s: a move to broker %d is a failed operation of kind %v: %v %v", key, broker, tc.kind, op, err)
		}
	}
	if got := f.coordinatorsOf(t, id, g1)[g1]; got != dest {
		t.Fatalf("a refused move changes nothing: %d", got)
	}

	// As a rule's action on the 2nd Heartbeat of g1: the group selector is on the remote API, and the heartbeat that claims the trigger is
	// handled natively (by the coordinator it was sent to) before the coordinator moves.
	hb := int32(12)
	rule := applyMutationRule("move-on-heartbeat", hb, &g1, nil, nil, 2, remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveGroupStep(&g1, nil))
	f.arm(t, id, "b1", rule)
	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	was := f.coordinatorsOf(t, id, g1, g2)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		req := kmsg.NewPtrHeartbeatRequest()
		req.Group, req.Generation, req.MemberID = g1, 1, "m"
		if _, err := cl.Broker(int(was[g1])).RetriableRequest(ctx, req); err != nil {
			t.Fatal(err)
		}
		other := kmsg.NewPtrHeartbeatRequest() // a heartbeat of another group does not count towards g1's rule
		other.Group, other.Generation, other.MemberID = g2, 1, "m"
		if _, err := cl.Broker(int(was[g2])).RetriableRequest(ctx, other); err != nil {
			t.Fatal(err)
		}
	}
	f.waitFault(t, id, "move-on-heartbeat", waitFired, 20000)
	now := f.coordinatorsOf(t, id, g1, g2)
	if now[g1] != (was[g1]+1)%3 || now[g2] != was[g2] {
		t.Fatalf("only g1 moved, to the next broker: was %v now %v", was, now)
	}

	// The transaction coordinator trigger is a cell of AddPartitionsToTxn; Heartbeat has none, and the refusal names the id.
	txn := "txn-1"
	_, err = f.armRaw(id, "c1", applyMutationRule("r1", hb, nil, nil, nil, 1, remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveTxnStep(&txn, nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-apply.mutation.api-12.move-transaction-coordinator") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "c1")
	api24 := int32(24)
	f.arm(t, id, "b2", applyMutationRule("move-txn", api24, nil, nil, nil, 1, remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveTxnStep(&txn, nil)))
}

func TestC204_aTypedErrorBeforeApplyAndAThrottlePatchBeforeSendComposeOnOneRequestAndEveryOtherOverlapIsTheEarliestArmedAlone(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	api, code, ms := int32(19), int32(89), int32(2750)
	errRule := &remotev1.FaultRuleSpec{
		RuleId:   "quota",
		Selector: &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	}
	f.arm(t, id, "a1", errRule)
	f.arm(t, id, "a2", patchRuleOn(19, "throttle", throttlePatch(&ms)))

	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	create := func() *kmsg.CreateTopicsResponse {
		req := kmsg.NewPtrCreateTopicsRequest()
		req.TimeoutMillis = 5000
		ct := kmsg.NewCreateTopicsRequestTopic()
		ct.Topic, ct.NumPartitions, ct.ReplicationFactor = "quota-topic", 1, 1
		req.Topics = append(req.Topics, ct)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp.(*kmsg.CreateTopicsResponse)
	}
	first := create()
	if first.Topics[0].ErrorCode != 89 || first.ThrottleMillis != 2750 {
		t.Fatalf("the answer is the error carrying the throttle: error %d, throttle %d", first.Topics[0].ErrorCode, first.ThrottleMillis)
	}
	second := create()
	if second.Topics[0].ErrorCode != 0 || second.ThrottleMillis != 0 {
		t.Fatalf("the refused creation was not applied and both rules fired once: error %d, throttle %d", second.Topics[0].ErrorCode, second.ThrottleMillis)
	}
	f.waitFault(t, id, "quota", waitFired, 20000)
	f.waitFault(t, id, "throttle", waitFired, 20000)
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	for _, rule := range []string{"quota", "throttle"} {
		life := lifeOf(eventsOf(t, finished), rule)
		if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
			t.Fatalf("%s: armed, matched and applied once: %+v", rule, life)
		}
	}
}

// C205 (#56): the broker predicate of a selector over the remote protocol, against the real sidecar.
func TestC205_aSelectorMayNameTheBrokerThatReceivedARequestARuleOnTheLeaderActsOnTheLeadersFetchAndTheFollowersAnswerIsUntouchedAndNeverMatched(t *testing.T) {
	f := newFixture(t)
	opened := f.createBrokers(t, "k1", 3)
	id := opened.GetSessionId()
	api, code := int32(1), int32(29)
	mk := func(rule string, broker *int32) *remotev1.FaultRuleSpec {
		return &remotev1.FaultRuleSpec{
			RuleId:   rule,
			Selector: &remotev1.FaultSelector{ApiKey: &api, BrokerId: broker, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
			Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
			Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
		}
	}
	negative := int32(-1)
	_, err := f.armRaw(id, "a1", mk("n1", &negative))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a1")
	meta := api3 // Metadata has no broker cell
	_, err = f.armRaw(id, "a2", &remotev1.FaultRuleSpec{RuleId: "n2", Phase: remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
		Selector: &remotev1.FaultSelector{ApiKey: &meta, BrokerId: int32Ptr(1), Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_PatchResponse{PatchResponse: &remotev1.PatchResponseAction{Patches: []*remotev1.ResponsePatchSpec{throttlePatch(int32Ptr(1))}}}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.match.api-3.broker") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a2")

	leader := f.leaderOf(t, id)
	follower := (leader + 1) % 3
	f.mutate(t, id, "m1", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetFollowers{SetFollowers: &remotev1.SetFollowersMutation{
		Partition: &remotev1.TopicPartitionRef{Topic: "t", Partition: 0}, FollowerIds: []int32{follower}}}})
	f.arm(t, id, "b1", mk("leader-only", &leader))

	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	fetch := func(node int32) int16 {
		req := kmsg.NewPtrFetchRequest()
		req.SetVersion(11)
		req.ReplicaID, req.SessionEpoch, req.MaxBytes = -1, -1, 1<<20
		topic := kmsg.NewFetchRequestTopic()
		topic.Topic = "t"
		part := kmsg.NewFetchRequestTopicPartition()
		part.PartitionMaxBytes, part.CurrentLeaderEpoch, part.LastFetchedEpoch = 1<<20, -1, -1
		topic.Partitions = append(topic.Partitions, part)
		req.Topics = append(req.Topics, topic)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resp, err := cl.Broker(int(node)).RetriableRequest(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp.(*kmsg.FetchResponse).Topics[0].Partitions[0].ErrorCode
	}
	if got := fetch(follower); got != 0 {
		t.Fatalf("the follower's answer is untouched: %d", got)
	}
	if got := fetch(leader); got != 29 {
		t.Fatalf("the leader's answer is the error: %d", got)
	}
	f.waitFault(t, id, "leader-only", waitFired, 20000)
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	life := lifeOf(eventsOf(t, finished), "leader-only")
	if len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("only the leader's Fetch was matched, and applied: %+v", life)
	}
}

var api3 = int32(3)
