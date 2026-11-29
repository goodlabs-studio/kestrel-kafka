// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The targeted coordinator moves (G09, ADR-0015 amendment "coordinator moves"): the coordinator of ONE group or transactional id
// changes, natively (kfake patch 4), standalone or when the Nth matching request is handled, and no other key moves.

func moveGroupAction(group string, broker *uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_ApplyMutation_{ApplyMutation: &wire.RuleAction_ApplyMutation{
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveGroupCoordinator_{
			MoveGroupCoordinator: &wire.ClusterMutation_MoveGroupCoordinator{Group: group, BrokerId: broker}}}}}}
}

func moveTxnAction(txn string, broker *uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_ApplyMutation_{ApplyMutation: &wire.RuleAction_ApplyMutation{
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveTransactionCoordinator_{
			MoveTransactionCoordinator: &wire.ClusterMutation_MoveTransactionCoordinator{TransactionalId: txn, BrokerId: broker}}}}}}
}

// keyClient does not retry and is limited to versions the raw requests below encode.
func keyClient(t *testing.T, addrs []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// coordinatorOf asks FindCoordinator (the type is 0 for a group, 1 for a transactional id) and returns the node it names.
func coordinatorOf(t *testing.T, cl *kgo.Client, keyType int8, key string) int32 {
	t.Helper()
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorKey, req.CoordinatorType = key, keyType
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	r := resp.(*kmsg.FindCoordinatorResponse)
	if r.ErrorCode != 0 {
		t.Fatalf("FindCoordinator %q: error %d", key, r.ErrorCode)
	}
	return r.NodeID
}

// heartbeatTo sends one Heartbeat of group to the broker node and returns the error code it answered.
func heartbeatTo(t *testing.T, cl *kgo.Client, node int32, group string) int16 {
	t.Helper()
	req := kmsg.NewPtrHeartbeatRequest()
	req.Group, req.Generation, req.MemberID = group, 1, "m"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Broker(int(node)).RetriableRequest(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.(*kmsg.HeartbeatResponse).ErrorCode
}

const notCoordinator = 16

// commitTo sends one OffsetCommit of group to the broker node and returns the error code it answered for the partition: kfake checks the
// coordinator of a group that has no state yet on a commit, as it does not on a heartbeat.
func commitTo(t *testing.T, cl *kgo.Client, node int32, group string) int16 {
	t.Helper()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation = group, -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Offset = 1
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Broker(int(node)).RetriableRequest(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode
}

func heartbeatRule(id, group string, nth uint32, action *wire.RuleAction) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.Heartbeat), Group: &group, OccurrenceNth: nth, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: action,
	}
}

// Given two groups and a rule that moves the coordinator of g1 when its 2nd Heartbeat is handled, when g1 heartbeats three times, then
// the 1st and the 2nd are served by the coordinator they were sent to, the move is recorded once and before the response of the request that
// claimed it, g1's coordinator is another broker afterwards while g2's and the ids of the other kind are where they were, and a request that
// still goes to the old broker is answered NOT_COORDINATOR while the new one serves it.
func TestTheNthHeartbeatMovesOnlyThatGroupsCoordinatorNatively(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := keyClient(t, started.BootstrapAddresses)
	oldG1, oldG2, oldTxn := coordinatorOf(t, cl, 0, "g1"), coordinatorOf(t, cl, 0, "g2"), coordinatorOf(t, cl, 1, "txn-1")

	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: heartbeatRule("move-g1", "g1", 2, moveGroupAction("g1", nil))}); err != nil {
		t.Fatal(err)
	}
	if code := heartbeatTo(t, cl, oldG1, "g1"); code == notCoordinator {
		t.Fatalf("the 1st heartbeat reaches the coordinator it was sent to: %d", code)
	}
	if got := coordinatorOf(t, cl, 0, "g1"); got != oldG1 {
		t.Fatalf("nothing moved before the 2nd heartbeat: %d, was %d", got, oldG1)
	}
	if code := heartbeatTo(t, cl, oldG1, "g1"); code == notCoordinator {
		t.Fatalf("the 2nd heartbeat is handled natively by the coordinator it was sent to, the move follows it: %d", code)
	}

	var claimed string
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if fa := ev.GetFaultApplied(); fa != nil {
			claimed = fa.GetRequestId()
		}
		r := ev.GetResponseWritten()
		return claimed != "" && r != nil && r.GetRequestId() == claimed
	})
	applied := 0
	for _, ev := range events {
		if fa := ev.GetFaultApplied(); fa != nil {
			applied++
			if fa.GetActionKind() != "apply-mutation" || fa.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
				t.Fatalf("the completion is the rule's FaultApplied: %v", fa)
			}
		}
	}
	if applied != 1 {
		t.Fatalf("the trigger is claimed once: %d", applied)
	}

	newG1 := coordinatorOf(t, cl, 0, "g1")
	if want := (oldG1 + 1) % 3; newG1 != want {
		t.Fatalf("g1 moves to the next broker after %d, which is %d: %d", oldG1, want, newG1)
	}
	if got := coordinatorOf(t, cl, 0, "g2"); got != oldG2 {
		t.Fatalf("another group's coordinator is untouched: %d, was %d", got, oldG2)
	}
	if got := coordinatorOf(t, cl, 1, "txn-1"); got != oldTxn {
		t.Fatalf("a transactional id's coordinator is untouched: %d, was %d", got, oldTxn)
	}
	if code := commitTo(t, cl, oldG1, "g1"); code != notCoordinator {
		t.Fatalf("a request that still goes to the old coordinator is answered NOT_COORDINATOR, got %d", code)
	}
	if code := commitTo(t, cl, newG1, "g1"); code == notCoordinator {
		t.Fatalf("the new coordinator serves the group: %d", code)
	}
}

// Given a rule that names the destination, the coordinator is exactly that broker, and a destination that already coordinates the group, or that is not
// a member, fails the run at the trigger (never a silent success).
func TestAStandaloneCoordinatorMoveChoosesTheDestinationAndRefusesWhatWouldMoveNothing(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := keyClient(t, started.BootstrapAddresses)
	old := coordinatorOf(t, cl, 0, "g1")
	dest := uint32((old + 2) % 3)

	exec := func(m *wire.ClusterMutation) error {
		_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1", Mutation: m})
		return err
	}
	group := func(g string, b *uint32) *wire.ClusterMutation {
		return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveGroupCoordinator_{MoveGroupCoordinator: &wire.ClusterMutation_MoveGroupCoordinator{Group: g, BrokerId: b}}}
	}
	if err := exec(group("g1", &dest)); err != nil {
		t.Fatal(err)
	}
	if got := coordinatorOf(t, cl, 0, "g1"); got != int32(dest) {
		t.Fatalf("the destination is the broker named: %d, want %d", got, dest)
	}
	if err := exec(group("g1", &dest)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a destination that already coordinates the group moves nothing: %v, want InvalidArgument", err)
	}
	nobody := uint32(9)
	if err := exec(group("g1", &nobody)); status.Code(err) != codes.NotFound {
		t.Fatalf("a broker that is not a member: %v, want NotFound", err)
	}
	if err := exec(group("", nil)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a move that names no group: %v, want InvalidArgument", err)
	}
	if got := coordinatorOf(t, cl, 0, "g1"); got != int32(dest) {
		t.Fatalf("a refused move changes nothing: %d", got)
	}
	// The global rehash re-keys every group and forgets a chosen coordinator: it is never the targeted move's substitute, and the
	// targeted move is not a rehash.
	if _, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_RehashCoordinators_{RehashCoordinators: &wire.ClusterMutation_RehashCoordinators{}}}}); err != nil {
		t.Fatal(err)
	}
	txn := &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveTransactionCoordinator_{
		MoveTransactionCoordinator: &wire.ClusterMutation_MoveTransactionCoordinator{TransactionalId: "txn-1"}}}
	oldTxn := coordinatorOf(t, cl, 1, "txn-1")
	if err := exec(txn); err != nil {
		t.Fatal(err)
	}
	if got := coordinatorOf(t, cl, 1, "txn-1"); got == oldTxn {
		t.Fatalf("a transactional id's coordinator moved to another broker: still %d", got)
	}
}

// A cluster of one broker has no other coordinator, so a move is invalid and is never a no-op.
func TestACoordinatorMoveInAClusterOfOneBrokerIsRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveGroupCoordinator_{
			MoveGroupCoordinator: &wire.ClusterMutation_MoveGroupCoordinator{Group: "g1"}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a cluster of one broker: %v, want InvalidArgument", err)
	}
}

// Given the transaction coordinator trigger on the Nth AddPartitionsToTxn and the group trigger on the Nth TxnOffsetCommit of a group, when they are
// handled, then the coordinators of exactly the transactional id and the group named move.
func TestTheNthAddPartitionsToTxnAndTxnOffsetCommitMoveTheNamedCoordinators(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := keyClient(t, started.BootstrapAddresses)
	oldTxn, oldGroup := coordinatorOf(t, cl, 1, "txn-1"), coordinatorOf(t, cl, 0, "g1")

	add := &wire.FaultRule{RuleId: "move-txn", Selector: &wire.RequestSelector{ApiKey: int32(kmsg.AddPartitionsToTxn), OccurrenceNth: 1,
		OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}, Phase: wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, Action: moveTxnAction("txn-1", nil)}
	group := "g1"
	commit := &wire.FaultRule{RuleId: "move-group", Selector: &wire.RequestSelector{ApiKey: int32(kmsg.TxnOffsetCommit), Group: &group, OccurrenceNth: 1,
		OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}, Phase: wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, Action: moveGroupAction("g1", nil)}
	for _, r := range []*wire.FaultRule{add, commit} {
		if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: r}); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	addReq := kmsg.NewPtrAddPartitionsToTxnRequest()
	addReq.SetVersion(3)
	addReq.TransactionalID, addReq.ProducerID, addReq.ProducerEpoch = "txn-1", 1, 0
	at := kmsg.NewAddPartitionsToTxnRequestTopic()
	at.Topic, at.Partitions = "t", []int32{0}
	addReq.Topics = append(addReq.Topics, at)
	if _, err := cl.Broker(int(oldTxn)).RetriableRequest(ctx, addReq); err != nil {
		t.Fatal(err)
	}
	commitReq := kmsg.NewPtrTxnOffsetCommitRequest()
	commitReq.SetVersion(3)
	commitReq.TransactionalID, commitReq.Group, commitReq.ProducerID, commitReq.ProducerEpoch, commitReq.Generation = "txn-1", "g1", 1, 0, -1
	ct := kmsg.NewTxnOffsetCommitRequestTopic()
	ct.Topic = "t"
	cp := kmsg.NewTxnOffsetCommitRequestTopicPartition()
	cp.Partition, cp.Offset = 0, 1
	ct.Partitions = append(ct.Partitions, cp)
	commitReq.Topics = append(commitReq.Topics, ct)
	if _, err := cl.Broker(int(oldGroup)).RetriableRequest(ctx, commitReq); err != nil {
		t.Fatal(err)
	}

	applied := map[string]bool{}
	h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if fa := ev.GetFaultApplied(); fa != nil {
			applied[fa.GetRuleId()] = true
		}
		return applied["move-txn"] && applied["move-group"]
	})
	if got := coordinatorOf(t, cl, 1, "txn-1"); got == oldTxn {
		t.Fatalf("the transaction coordinator moved off %d", oldTxn)
	}
	if got := coordinatorOf(t, cl, 0, "g1"); got == oldGroup {
		t.Fatalf("the group coordinator moved off %d", oldGroup)
	}
}

// A coordinator move is offered only where it is proven: on the requests of the group or the transaction, naming the exact id otherwise.
func TestACoordinatorMoveTriggerTheBackendDoesNotOfferIsRefusedNamingTheExactId(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(3, nil))
	for name, tc := range map[string]struct {
		rule *wire.FaultRule
		want string
	}{
		"a group move on a Produce":         {produceRule("a", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveGroupAction("g1", nil)), "fault.before-apply.mutation.api-0.move-group-coordinator"},
		"a transaction move on a Heartbeat": {heartbeatRule("b", "g1", 1, moveTxnAction("txn-1", nil)), "fault.before-apply.mutation.api-12.move-transaction-coordinator"},
		"a group move after the apply phase": {func() *wire.FaultRule {
			r := heartbeatRule("c", "g1", 1, moveGroupAction("g1", nil))
			r.Phase = wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE
			return r
		}(), "fault.after-apply-before-response.mutation.api-12.move-group-coordinator"},
	} {
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: tc.rule}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: expected the rule to be refused, got %v", name, err)
		}
		detail := typed(t, err, trailer)
		if len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != tc.want {
			t.Fatalf("%s: expected exactly %s, got %v", name, tc.want, detail)
		}
	}
}
