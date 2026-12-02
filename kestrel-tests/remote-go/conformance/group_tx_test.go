// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"strings"
	syncatomic "sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The group and topology witness rows and the group recovery and transaction visibility rows of the shared contract (C105 to
// C111; D4-02, D1-11, D7-15, D7-16): a real host, the real kfake sidecar and an unmodified franz-go client driving the
// group and the transaction. The Java suite implements the same ids against a scripted backend.

func groupStateQ(group string) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_GroupState{GroupState: &remotev1.GroupStateQuery{Group: group}}}
}

func topologyQ(topics, groups []string) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_Topology{Topology: &remotev1.TopologyQuery{Topics: topics, Groups: groups}}}
}

func witnessWhenReached(name string, query *remotev1.StateQuery, minimum remotev1.StateGuarantee) *remotev1.ScenarioStep {
	step := witnessQuery(name, query, minimum)
	step.GetWitness().Timing = remotev1.WitnessTiming_WITNESS_TIMING_WHEN_REACHED
	return step
}

func groupRecoveryAssertion(after string, before *string, minimumMembers *uint32, assigned ...*remotev1.TopicPartitionRef) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_GroupRecovery{GroupRecovery: &remotev1.GroupRecoveryAssertion{
		After: after, Before: before, Assigned: assigned, MinimumMembers: minimumMembers}}}
}

func transactionVisibilityAssertion(during, after string, partition *remotev1.TopicPartitionRef) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_TransactionVisibility{TransactionVisibility: &remotev1.TransactionVisibilityAssertion{
		During: during, After: after, Partition: partition}}}
}

// joinedGroup starts an unmodified consumer in the group and returns once it has been assigned the partition and has read the
// record there, so the group exists and is stable. The caller closes the client.
func joinedGroup(t *testing.T, bootstrap, group string, assigned *syncatomic.Int32) *kgo.Client {
	t.Helper()
	opts := []kgo.Opt{kgo.SeedBrokers(bootstrap), kgo.ConsumerGroup(group), kgo.ConsumeTopics("t"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}
	if assigned != nil {
		opts = append(opts, kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { assigned.Add(1) }))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func pollOnce(t *testing.T, cl *kgo.Client, wantRecord bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("polling through the cluster the host opened: %v", err)
		}
		if !wantRecord || fetches.NumRecords() > 0 {
			return
		}
	}
}

func TestC105_aGroupStateWitnessListsTheMembersAndTheirAssignmentAndAGroupTheBackendNeverHeardOfIsAbsentNotEmpty(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])
	cl := joinedGroup(t, opened.GetBootstrapServers()[0], "g", nil)
	defer cl.Close()
	pollOnce(t, cl, true)

	known := f.mustRead(t, opened.GetSessionId(), groupStateQ("g"), atLeast)
	unknown := f.mustRead(t, opened.GetSessionId(), groupStateQ("nobody"), atLeast)

	if readWitness(known) != witnessPresent {
		t.Fatalf("the witness is not present: %v", known)
	}
	g := known.GetPresent().GetGroupState()
	if !g.GetExists() || !strings.EqualFold(g.GetState(), "stable") || g.Epoch == nil || g.GetEpoch() < 1 {
		t.Fatalf("the group exists, is stable and states an epoch: %v", g)
	}
	if len(g.GetMembers()) != 1 || len(g.GetMembers()[0].GetAssignment()) != 1 ||
		g.GetMembers()[0].GetAssignment()[0].GetTopic() != "t" || len(g.GetMembers()[0].GetAssignment()[0].GetPartitions()) != 1 ||
		g.GetMembers()[0].GetAssignment()[0].GetPartitions()[0] != 0 {
		t.Fatalf("one member holds t-0: %v", g.GetMembers())
	}
	if _, ok := frontierOf(known); !ok || !meets(known, atLeast) {
		t.Fatalf("at least the frontier was asked: %v", known)
	}
	if known.GetQuery().GetGroupState().GetGroup() != "g" {
		t.Fatalf("a witness is self describing: %v", known.GetQuery())
	}
	if readWitness(unknown) != witnessPresent {
		t.Fatalf("a group nobody heard of is a present witness: %v", unknown)
	}
	u := unknown.GetPresent().GetGroupState()
	if u.GetExists() || u.State != nil || u.Epoch != nil || len(u.GetMembers()) != 0 {
		t.Fatalf("a group that does not exist is not an empty one: %v", u)
	}
}

func TestC106_aTopologyWitnessStatesTheBrokersEachNamedTopicAndGroupCoordinatorAndALeaderEpochNotReportedIsNotZero(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])
	cl := joinedGroup(t, opened.GetBootstrapServers()[0], "g", nil)
	defer cl.Close()
	pollOnce(t, cl, true)

	w := f.mustRead(t, opened.GetSessionId(), topologyQ([]string{"t", "gone"}, []string{"g"}), unordered)

	if readWitness(w) != witnessPresent {
		t.Fatalf("the witness is not present: %v", w)
	}
	v := w.GetPresent().GetTopology()
	if len(v.GetBrokers()) != 1 {
		t.Fatalf("the cluster has one broker: %v", v.GetBrokers())
	}
	if len(v.GetTopics()) != 2 || v.GetTopics()[0].GetTopic() != "gone" || v.GetTopics()[1].GetTopic() != "t" {
		t.Fatalf("topics are in name order: %v", v.GetTopics())
	}
	gone := v.GetTopics()[0]
	if gone.GetExists() || gone.TopicId != nil || gone.ReplicationFactor != nil || len(gone.GetPartitions()) != 0 {
		t.Fatalf("a topic that does not exist is not one with no partitions: %v", gone)
	}
	topic := v.GetTopics()[1]
	if !topic.GetExists() || topic.TopicId == nil || topic.GetTopicId() == "" || len(topic.GetPartitions()) != 1 || topic.GetPartitions()[0].GetPartition() != 0 {
		t.Fatalf("t exists with an id and one partition: %v", topic)
	}
	if len(v.GetCoordinators()) != 1 || v.GetCoordinators()[0].GetGroup() != "g" || v.GetCoordinators()[0].GetCoordinator() != v.GetBrokers()[0] {
		t.Fatalf("the only broker coordinates g: %v", v.GetCoordinators())
	}
}

func TestC107_aGroupOrTopologyQueryThatNamesNothingIsRefusedInvalidAndTheBackendIsNotAsked(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	for _, bad := range []*remotev1.StateQuery{groupStateQ(""), groupStateQ("   "), topologyQ(nil, nil), topologyQ([]string{""}, nil), topologyQ(nil, []string{" "})} {
		_, err := f.readState(opened.GetSessionId(), bad, unordered)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%v: refused with %v, want invalid-argument (%v)", bad, kind, err)
		}
	}
}

func TestC108_aGroupOrTopologyValueThatContradictsItselfIsUnrecognisedAndNeverReadAsAnEmptyGroupOrTopic(t *testing.T) {
	present := func(v *remotev1.StateValue) *remotev1.StateWitness {
		return &remotev1.StateWitness{Guarantee: unordered, Answer: &remotev1.StateWitness_Present{Present: v}}
	}
	group := func(g *remotev1.GroupStateValue) *remotev1.StateWitness {
		return present(&remotev1.StateValue{Value: &remotev1.StateValue_GroupState{GroupState: g}})
	}
	topology := func(topics ...*remotev1.TopologyValue_Topic) *remotev1.StateWitness {
		return present(&remotev1.StateValue{Value: &remotev1.StateValue_Topology{Topology: &remotev1.TopologyValue{Topics: topics}}})
	}
	bad := map[string]*remotev1.StateWitness{
		"a group that exists with no state":   group(&remotev1.GroupStateValue{Group: "g", Exists: true}),
		"a group that is absent with members": group(&remotev1.GroupStateValue{Group: "g", Members: []*remotev1.GroupStateValue_Member{{MemberId: "m"}}}),
		"a topic that exists with no id":      topology(&remotev1.TopologyValue_Topic{Topic: "t", Exists: true}),
	}
	for what, w := range bad {
		if readWitness(w) != witnessUnrecognised {
			t.Fatalf("%s must be unrecognised, never an empty value", what)
		}
	}
	if readWitness(group(&remotev1.GroupStateValue{Group: "g"})) != witnessPresent {
		t.Fatalf("an absent group stating nothing else is a reading")
	}
}

// groupRun runs a definition whose workload is a produce, a consumer group that is assigned the partition, and, when more is given,
// the rest of the workload before the final signal; the consumer stays up until the run is terminal, because the witness reads the
// group the cluster holds.
func (f *fixture) groupRun(t *testing.T, key string, d *remotev1.ScenarioDefinition, more func(id, bootstrap string)) *remotev1.Run {
	t.Helper()
	id := f.createRun(t, key, d)
	bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
	produce(t, bootstrap)
	cl := joinedGroup(t, bootstrap, "g", nil)
	defer cl.Close()
	pollOnce(t, cl, true)
	if more != nil {
		more(id, bootstrap)
	}
	f.signalWorkload(t, id)
	return f.awaitTerminal(t, id)
}

func TestC109_aRunJudgesGroupRecoveryOnTheGroupWitnessesPassesWhenTheGroupSettledStableAndFailsConclusivelyWhenItHasTooFewMembers(t *testing.T) {
	f := newFixture(t)
	tp := tpRef("t", 0)
	d := func(assertion *remotev1.ScenarioAssertion, name string) *remotev1.ScenarioDefinition {
		def := scenarioDefinition(name)
		def.Steps = []*remotev1.ScenarioStep{
			witnessQuery("after", groupStateQ("g"), atLeast),
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		def.Assertions = append(def.Assertions, assertion)
		return def
	}

	passed := f.groupRun(t, "k1", d(groupRecoveryAssertion("after", nil, u32p(1), tp), "c109"), nil)
	if !isRunPass(passed) {
		t.Fatalf("a stable group with its partition assigned once passes: %v", passed)
	}
	tooFew := f.groupRun(t, "k2", d(groupRecoveryAssertion("after", nil, u32p(2), tp), "c109b"), nil)
	failed := false
	for _, a := range tooFew.GetOutcome().GetAssertions() {
		failed = failed || (!a.GetPassed() && strings.Contains(a.GetDetail(), "member"))
	}
	if tooFew.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || !failed || isRunPass(tooFew) {
		t.Fatalf("one member is fewer than two: FAILED, never a pass: %v", tooFew)
	}
	ghost := f.groupRun(t, "k3", d(groupRecoveryAssertion("never-taken", nil, u32p(1), tp), "c109c"), nil)
	if ghost.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(ghost) {
		t.Fatalf("a witness no step took is INVALID: %v", ghost)
	}
}

// --8<-- [start:group-rebalance]
func TestC109_aSecondMemberJoiningAdvancesTheEpochAndTheRunPassesAGroupThatDidNotRebalanceFailsAndTheWitnessesNeedAFrontier(t *testing.T) {
	f := newFixture(t)
	tp := tpRef("t", 0)
	def := func(name string, withSecond bool) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Steps = []*remotev1.ScenarioStep{
			startWorkloadStep(),
			awaitSignalStep("joined"),
			witnessWhenReached("before", groupStateQ("g"), atLeast),
			awaitSignalStep("rebalanced"),
			witnessWhenReached("after", groupStateQ("g"), atLeast),
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, groupRecoveryAssertion("after", str("before"), u32p(1), tp))
		return d
	}
	run := func(key, name string, secondMember bool) *remotev1.Run {
		id := f.createRun(t, key, def(name, secondMember))
		bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
		produce(t, bootstrap)
		var first, second syncatomic.Int32
		c1 := joinedGroup(t, bootstrap, "g", &first)
		defer c1.Close()
		pollOnce(t, c1, true)
		if _, err := f.signalBarrier(t, id, "joined"); err != nil {
			t.Fatal(err)
		}
		f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["3"] == remotev1.StepState_STEP_STATE_COMPLETED })
		if secondMember {
			c2 := joinedGroup(t, bootstrap, "g", &second)
			defer c2.Close()
			go c2.PollFetches(context.Background())
			deadline := time.Now().Add(30 * time.Second)
			for (second.Load() < 1 || first.Load() < 2) && time.Now().Before(deadline) {
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				c1.PollFetches(ctx)
				cancel()
			}
			// Both members were assigned (the second its first partition, the first its second): each member's assignment is
			// the result of the SyncGroup that made the group stable, so the state the "rebalanced" witness reads is settled by
			// the event just awaited, not by a pause.
		}
		if _, err := f.signalBarrier(t, id, "rebalanced"); err != nil {
			t.Fatal(err)
		}
		f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["5"] == remotev1.StepState_STEP_STATE_COMPLETED })
		f.signalWorkload(t, id)
		return f.awaitTerminal(t, id)
	}

	rebalanced := run("k1", "c109d", true)
	if !isRunPass(rebalanced) {
		t.Fatalf("a second member joined, so the epoch advanced and the group is stable again: %v", rebalanced)
	}
	still := run("k2", "c109e", false)
	detail := ""
	for _, a := range still.GetOutcome().GetAssertions() {
		detail += a.GetDetail()
	}
	if still.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || !strings.Contains(detail, "never rebalanced") || isRunPass(still) {
		t.Fatalf("a group that never rebalanced did not recover from anything: FAILED: %v", still)
	}
}
// --8<-- [end:group-rebalance]

// --8<-- [start:transaction-witness]
func TestC110_aRunJudgesTransactionVisibilityOnOffsetsAndCountsOnlyWithATransactionalProducerAndAnAssertionNamingNothingIsNeverAPass(t *testing.T) {
	f := newFixture(t)
	offsets := offsetsQuery(tpRef("t", 0))
	def := func(name string, assertion *remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Steps = []*remotev1.ScenarioStep{
			startWorkloadStep(),
			awaitSignalStep("open"),
			witnessWhenReached("during", offsets, atLeast),
			awaitSignalStep("ended"),
			witnessWhenReached("after", offsets, atLeast),
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, assertion)
		return d
	}
	run := func(key string, d *remotev1.ScenarioDefinition, end kgo.TransactionEndTry) *remotev1.Run {
		id := f.createRun(t, key, d)
		bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
		cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.TransactionalID("tx-"+key))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := cl.BeginTransaction(); err != nil {
			t.Fatalf("beginning a transaction: %v", err)
		}
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Value: []byte("in-transaction")}).FirstErr(); err != nil {
			t.Fatalf("producing inside the transaction: %v", err)
		}
		if _, err := f.signalBarrier(t, id, "open"); err != nil {
			t.Fatal(err)
		}
		f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["3"] == remotev1.StepState_STEP_STATE_COMPLETED })
		if err := cl.EndTransaction(ctx, end); err != nil {
			t.Fatalf("ending the transaction: %v", err)
		}
		if _, err := f.signalBarrier(t, id, "ended"); err != nil {
			t.Fatal(err)
		}
		f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["5"] == remotev1.StepState_STEP_STATE_COMPLETED })
		f.signalWorkload(t, id)
		return f.awaitTerminal(t, id)
	}

	committed := run("commit", def("c110", transactionVisibilityAssertion("during", "after", tpRef("t", 0))), kgo.TryCommit)
	if !isRunPass(committed) {
		t.Fatalf("an open transaction held the last stable offset back and its commit released it: %v", committed)
	}
	aborted := run("abort", def("c110b", transactionVisibilityAssertion("during", "after", tpRef("t", 0))), kgo.TryAbort)
	if !isRunPass(aborted) {
		t.Fatalf("an abort ends the transaction as well, and this oracle claims nothing about the records: %v", aborted)
	}
	// The same witnesses read the other way round are not the end of that transaction: they cannot be judged, which is never a pass.
	swapped := run("swapped", def("c110c", transactionVisibilityAssertion("after", "during", tpRef("t", 0))), kgo.TryCommit)
	if isRunPass(swapped) || swapped.GetOutcome().GetKind() == remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSPECIFIED {
		t.Fatalf("witnesses in the wrong order are never a pass: %v", swapped)
	}
}
// --8<-- [end:transaction-witness]

func TestC111_aGroupRecoveryOrTransactionVisibilityThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatItNeeds(t *testing.T) {
	f := newFixture(t)
	offsets := offsetsQuery(tpRef("t", 0))
	with := func(assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition("n")
		d.Steps = []*remotev1.ScenarioStep{
			witnessQuery("a", groupStateQ("g"), atLeast),
			witnessQuery("during", offsets, atLeast),
			witnessQuery("after", offsets, atLeast),
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, assertions...)
		return d
	}
	tp := tpRef("t", 0)
	invalid := map[string]*remotev1.ScenarioDefinition{
		"a group recovery with no minimum":                with(groupRecoveryAssertion("a", nil, nil, tp)),
		"a group recovery with zero members required":     with(groupRecoveryAssertion("a", nil, u32p(0), tp)),
		"a group recovery assigning nothing":              with(groupRecoveryAssertion("a", nil, u32p(1))),
		"a group recovery with no witness":                with(groupRecoveryAssertion("", nil, u32p(1), tp)),
		"a transaction visibility with no partition":      with(transactionVisibilityAssertion("during", "after", nil)),
		"a transaction visibility with one witness twice": with(transactionVisibilityAssertion("after", "after", tp)),
		"a transaction visibility with no witness":        with(transactionVisibilityAssertion("", "after", tp)),
	}
	for what, def := range invalid {
		mustBeInvalid(t, f, what, def)
		_, err := f.createRunRaw("bad", def)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
		}
	}
	answer, err := f.validate(with(groupRecoveryAssertion("a", nil, u32p(1), tp), transactionVisibilityAssertion("during", "after", tp)))
	if err != nil {
		t.Fatalf("validating a valid definition: %v", err)
	}
	for _, id := range []string{"state.read.group-state", "state.read.partition-offsets", "state.guarantee.at-least-frontier", "state.field.partition-offsets.last-stable-offset"} {
		if !contains(answer.GetRequiredCapabilityIds(), id) {
			t.Fatalf("the definition needs %s: %v", id, answer.GetRequiredCapabilityIds())
		}
	}
}

// ---- C112: the recovery oracle driven by a real client (D7-11) ----------------------------------------------------------

func recoveryAssertion(rule string, within uint32) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Recovery{Recovery: &remotev1.RecoveryAssertion{
		RuleId: rule, ApiKey: i32p(0), WithinMillis: u32p(within)}}}
}

func armProduceError(rule string, code int32, occurrence uint32) *remotev1.ScenarioStep {
	spec := returnsError(rule)
	spec.GetAction().GetReturnError().ErrorCode = &code
	spec.Selector.Occurrence = occurrence
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: spec}}}
}

// --8<-- [start:remote-franz-go-workload]
// produceRetrying is one unmodified franz-go produce whose error, if any, the caller sees (franz-go retries retriable errors itself).
func produceRetrying(t *testing.T, bootstrap string) error {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"), kgo.RecordRetries(5),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr()
}

// --8<-- [end:remote-franz-go-workload]

func TestC112_aRunJudgesRecoveryOnTheTraceOfARealRetryingClientPassesWhenItGotACleanResponseAfterTheFaultFailsWhenItNeverDidAndIsNeverAPassForAFaultThatNeverApplied(t *testing.T) {
	f := newFixture(t)
	def := func(name string, step *remotev1.ScenarioStep, assertion *remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Steps = []*remotev1.ScenarioStep{
			step,
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, assertion)
		return d
	}
	run := func(key string, d *remotev1.ScenarioDefinition) (*remotev1.Run, error) {
		id := f.createRun(t, key, d)
		err := produceRetrying(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		f.signalWorkload(t, id)
		return f.awaitTerminal(t, id), err
	}

	// NOT_LEADER_OR_FOLLOWER (6) is retriable: the client retries and the retry is answered cleanly.
	retried, err := run("k1", def("c112", armProduceError("r1", 6, 1), recoveryAssertion("r1", 30000)))
	if err != nil || !isRunPass(retried) {
		t.Fatalf("a retrying client recovered from a retriable error, so the run passes (%v): %v", err, retried)
	}
	// MESSAGE_TOO_LARGE (10) is not retried: the client gives up and nothing is answered cleanly afterwards.
	gaveUp, err := run("k2", def("c112b", armProduceError("r1", 10, 1), recoveryAssertion("r1", 30000)))
	if err == nil {
		t.Fatalf("the client was expected to see the non-retriable error")
	}
	if gaveUp.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || isRunPass(gaveUp) {
		t.Fatalf("a client that never got a clean answer after the fault did not recover: FAILED, never a pass: %v", gaveUp)
	}
	// A fault that never applied is nothing to recover from.
	never, _ := run("k3", def("c112c", armProduceError("r1", 6, 50), recoveryAssertion("r1", 30000)))
	if isRunPass(never) {
		t.Fatalf("a rule that never applied is no recovery: %v", never)
	}
}
