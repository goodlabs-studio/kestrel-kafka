// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Scenario composition (D8-05 to D8-14, S9): the shape of parallel, conditional, repeated and barrier steps, what they
 * require of a backend, the typed parameters of a fragment, and the conditions over a witness. The rules here are the
 * ones a definition is refused for before anything runs.
 */
class CompositionTest {

    private static RequestSelector produce(String topic, int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, topic, 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule errorOn(String id, String topic) {
        return new FaultRule(new RuleId(id), produce(topic, 1), RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(new KafkaErrorCode((short) 10)));
    }

    private static Step.Witness offsets(String name, String topic) {
        return new Step.Witness(name, StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(new TopicPartition(topic, 0)))),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static Step.Branch branch(String name, Step... steps) {
        return new Step.Branch(name, List.of(steps));
    }

    private static Step.Parallel parallel(String name, Step.JoinPolicy policy, Step.Branch... branches) {
        return new Step.Parallel(name, List.of(branches), policy);
    }

    private static Optional<String> problem(Step... steps) {
        return Steps.problem(List.of(steps));
    }

    // --- capabilities: composition adds nothing a backend must provide ---

    @Test
    void aCompositeRequiresExactlyWhatItsChildrenRequireAndAnEngineStepRequiresNothing() {
        Step.Inject inject = new Step.Inject(errorOn("r", "t"));
        Step.Witness witness = offsets("w", "t");

        Step.Parallel both = parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", inject), branch("b", witness));
        Step.Conditional choice = new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(inject), List.of());
        Step.Repeat again = new Step.Repeat("r", 3, List.of(witness), Optional.empty());

        Set<CapabilityId> expected = new java.util.HashSet<>(inject.requiredCapabilities());
        expected.addAll(witness.requiredCapabilities());
        assertThat(both.requiredCapabilities()).isEqualTo(expected);
        assertThat(choice.requiredCapabilities()).isEqualTo(inject.requiredCapabilities());
        assertThat(again.requiredCapabilities()).isEqualTo(witness.requiredCapabilities());
        assertThat(new Step.Barrier("go").requiredCapabilities()).as("a barrier is the engine's own").isEmpty();
        assertThat(new Step.AwaitSignal("ready").requiredCapabilities()).as("an external signal is the engine's own").isEmpty();
    }

    // --- shape ---

    @Test
    void aCompositeNeedsANameItsPartsAndBoundedSize() {
        assertThatThrownBy(() -> new Step.Parallel(" ", List.of(branch("a"), branch("b")), Step.JoinPolicy.WAIT_ALL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Step.Parallel("p", List.of(branch("a")), Step.JoinPolicy.WAIT_ALL))
                .as("one branch is not parallel").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Step.Branch("not a path segment", List.of(new Step.Barrier("b"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Step.Repeat("r", 0, List.of(offsets("w", "t")), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Step.Repeat("r", Step.Repeat.MAX_ITERATIONS + 1, List.of(offsets("w", "t")), Optional.empty()))
                .as("repetition is bounded").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Step.Repeat("r", 2, List.of(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        List<Step.Branch> tooMany = new java.util.ArrayList<>();
        for (int i = 0; i <= Step.Parallel.MAX_BRANCHES; i++) {
            tooMany.add(branch("b" + i, new Step.Barrier("x")));
        }
        assertThatThrownBy(() -> new Step.Parallel("p", tooMany, Step.JoinPolicy.WAIT_ALL))
                .as("parallelism is bounded").isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nestingAndTotalSizeAreBounded() {
        Step deep = offsets("w", "t");
        for (int i = 0; i < Steps.MAX_DEPTH + 1; i++) {
            deep = new Step.Conditional("c" + i, new Condition.WitnessAnswered("w"), List.of(deep), List.of());
        }
        assertThat(problem(offsets("w", "t"), deep)).hasValueSatisfying(text -> assertThat(text).contains("nested deeper"));
    }

    // --- rules over a whole definition ---

    @Test
    void aBarrierBelongsAtTheTopOfEveryBranchThatNamesItAndOnlyInsideAParallel() {
        assertThat(problem(new Step.Barrier("go"))).hasValueSatisfying(t -> assertThat(t).contains("barrier go").contains("parallel"));
        Step.Parallel inConditional = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", offsets("w", "t"),
                        new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(new Step.Barrier("go")), List.of())),
                branch("b", new Step.Barrier("go")));
        assertThat(problem(inConditional)).hasValueSatisfying(t -> assertThat(t).contains("barrier go").contains("top level"));
        Step.Parallel twice = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.Barrier("go"), new Step.Barrier("go")), branch("b", new Step.Barrier("go")));
        assertThat(problem(twice)).hasValueSatisfying(t -> assertThat(t).contains("barrier go").contains("once"));
        Step.Parallel alone = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.Barrier("go")), branch("b", offsets("w", "t")));
        assertThat(problem(alone)).as("a barrier one branch waits at alone is never released by a sibling")
                .hasValueSatisfying(t -> assertThat(t).contains("barrier go").contains("two branches"));
        Step.Parallel fine = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.Barrier("go")), branch("b", new Step.Barrier("go")));
        assertThat(problem(fine)).isEmpty();
    }

    @Test
    void cyclicBarrierOrderingIsRefusedEvenWhenEachBarrierHasTwoParties() {
        Step.Barrier x = new Step.Barrier("x");
        Step.Barrier y = new Step.Barrier("y");
        Step.Barrier z = new Step.Barrier("z");
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x, y), branch("b", y, x))))
                .hasValueSatisfying(t -> assertThat(t).contains("cycle in barrier ordering"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", x, y), branch("b", y, z), branch("c", z, x))))
                .hasValueSatisfying(t -> assertThat(t).contains("cycle in barrier ordering"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", x, y), branch("b", x, z), branch("c", y, z)))).isEmpty();
    }

    @Test
    void aLateRuleCannotHideInsideOrAfterComposition() {
        Step.PrepareObservation prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1));
        Step.AwaitObservation await = new Step.AwaitObservation(prepare.id());
        Step.Inject late = new Step.Inject(errorOn("late", "t"));
        Step.Witness w = offsets("w", "t");
        Condition condition = new Condition.WitnessAnswered("w");
        Step start = new Step.StartWorkload();
        Step finish = new Step.AwaitWorkload();
        assertThat(problem(prepare, w, start, new Step.Conditional("c", condition, List.of(await, late), List.of()), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("late").contains("workload start"));
        assertThat(problem(prepare, w, start, new Step.Conditional("c", condition, List.of(await), List.of()), late, finish))
                .hasValueSatisfying(t -> assertThat(t).contains("late").contains("workload start"));
        assertThat(problem(prepare, start, new Step.Repeat("r", 2, List.of(await), Optional.empty()), late, finish))
                .hasValueSatisfying(t -> assertThat(t).contains("late").contains("workload start"));
        Step.Barrier ready = new Step.Barrier("ready");
        assertThat(problem(prepare, start, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", await, ready), branch("b", ready)), late, finish))
                .hasValueSatisfying(t -> assertThat(t).contains("late").contains("workload start"));
        assertThat(problem(prepare, start, await, w, new Step.Conditional("c", condition, List.of(late), List.of()), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("late").contains("workload start"));
        assertThat(problem(prepare, w, new Step.Conditional("c", condition, List.of(late), List.of()), start, await, finish)).isEmpty();
        assertThat(problem(prepare, start, await, new Step.Inject(errorOn("elsewhere", "u")), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("workload start"));
        assertThat(problem(late, prepare, start, await, finish)).isEmpty();
    }

    @Test
    void workloadStartAndSharedEffectsRequireCausalOrdering() {
        Step.Inject arm = new Step.Inject(errorOn("r", "u"));
        Step.PrepareObservation prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1));
        Step.AwaitObservation await = new Step.AwaitObservation(prepare.id());
        Step.Barrier barrier = new Step.Barrier("armed");
        Step start = new Step.StartWorkload();
        Step finish = new Step.AwaitWorkload();
        assertThat(problem(new Step.AwaitSignal("ready"), arm, start, finish)).isEmpty();
        assertThat(problem(prepare, start, await, await, finish)).isEmpty();
        assertThat(problem(prepare, start, await, new Step.PrepareObservation(new RuleId("late"), produce("t", 2)), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("workload start"));
        assertThat(problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", arm, barrier), branch("b", barrier, start, await)), finish)).isEmpty();
        assertThat(problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", start, await, barrier), branch("b", barrier, arm)), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("workload start"));
        assertThat(problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", arm), branch("b", start, await)), finish))
                .hasValueSatisfying(t -> assertThat(t).contains("conflicting effects"));
        assertThatThrownBy(() -> Step.JoinPolicy.valueOf("FAIL_FAST")).isInstanceOf(IllegalArgumentException.class);
        Step mutation = new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.DeleteTopic("t"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", mutation), branch("b", offsets("b", "t")))))
                .hasValueSatisfying(t -> assertThat(t).contains("conflicting effects"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", mutation, barrier), branch("b", barrier, offsets("b", "t"))))).isEmpty();
    }

    @Test
    void mutationTimingMustAgreeWithTheCausalWorkloadPhase() {
        var mutation = new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.DeleteTopic("t");
        var quiet = new Step.Mutate(mutation);
        var active = new Step.Mutate(mutation, Step.MutationTiming.DURING_WORKLOAD);
        var start = new Step.StartWorkload();
        var finish = new Step.AwaitWorkload();
        var pause = new Step.AwaitWorkloadCheckpoint("q");
        var resume = new Step.ResumeWorkload("q");
        assertThat(problem(quiet, start, finish, quiet)).isEmpty();
        assertThat(problem(start, new Step.AwaitSignal("go"), quiet, finish)).hasValueSatisfying(t -> assertThat(t).contains("no quiescent boundary"));
        assertThat(problem(start, active, finish)).isEmpty();
        assertThat(problem(active)).hasValueSatisfying(t -> assertThat(t).contains("requires the active workload lifecycle"));
        assertThat(problem(start, pause, quiet, resume, finish)).isEmpty();
        assertThat(problem(start, pause, active, resume, finish)).hasValueSatisfying(t -> assertThat(t).contains("requires the active workload lifecycle"));
    }

    @Test
    void nestedRepetitionMustFitTheExpandedInstanceBudget() {
        var inner = new Step.Repeat("inner", 100, List.of(new Step.AwaitSignal("go")), Optional.empty());
        var middle = new Step.Repeat("middle", 100, List.of(inner), Optional.empty());
        assertThat(problem(middle)).isEmpty();
        assertThat(problem(new Step.Repeat("outer", 100, List.of(middle), Optional.empty())))
                .hasValueSatisfying(t -> assertThat(t).contains("step instances"));
    }

    @Test
    void workloadLifecycleMustBeExplicitUniqueMandatoryAndCausallyOrdered() {
        Step start = new Step.StartWorkload();
        Step finish = new Step.AwaitWorkload();
        Step.PrepareObservation prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1));
        Step await = new Step.AwaitObservation(prepare.id());
        assertThat(problem(start, finish)).isEmpty();
        assertThat(problem()).isEmpty();
        assertThat(problem(start)).isPresent();
        assertThat(problem(finish)).isPresent();
        assertThat(problem(finish, start)).isPresent();
        assertThat(problem(start, start, finish)).isPresent();
        assertThat(problem(start, finish, finish)).isPresent();
        assertThat(problem(prepare, await, start, finish)).hasValueSatisfying(t -> assertThat(t).contains("StartWorkload"));
        assertThat(problem(prepare, start, finish, await)).isEmpty();
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", start), branch("b", finish)))).isPresent();
        assertThat(problem(offsets("w", "t"), new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(start), List.of()), finish)).isPresent();
        assertThat(problem(new Step.Repeat("r", 2, List.of(start), Optional.empty()), finish)).isPresent();
        assertThat(Steps.workloadProblem(List.of(), true)).isPresent();
        assertThat(Steps.workloadProblem(List.of(start, finish), false)).isPresent();
    }

    @Test
    void aNamedObservationMustBePreparedOnEveryPathBeforeItCanBeAwaited() {
        Step.PrepareObservation prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1));
        Step.AwaitObservation await = new Step.AwaitObservation(prepare.id());
        Step.Barrier ready = new Step.Barrier("ready");
        assertThat(problem(await, prepare)).hasValueSatisfying(t -> assertThat(t).contains("no causal predecessor"));
        assertThat(problem(prepare, prepare, await)).hasValueSatisfying(t -> assertThat(t).contains("twice"));
        assertThat(problem(new Step.Repeat("again", 2, List.of(prepare), Optional.empty())))
                .hasValueSatisfying(t -> assertThat(t).contains("repetition"));
        assertThat(problem(offsets("w", "t"), new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(prepare), List.of()), await))
                .hasValueSatisfying(t -> assertThat(t).contains("no causal predecessor"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", prepare), branch("b", await))))
                .hasValueSatisfying(t -> assertThat(t).contains("no causal predecessor"));
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", ready, new Step.StartWorkload(), await), branch("b", prepare, ready)), new Step.AwaitWorkload())).isEmpty();
    }

    @Test
    void aRuleIsArmedOnceAndNeverInsideARepetition() {
        assertThat(problem(new Step.Inject(errorOn("r", "t")), new Step.Inject(errorOn("r", "u"))))
                .hasValueSatisfying(t -> assertThat(t).contains("rule r").contains("twice"));
        Step.Repeat arms = new Step.Repeat("again", 2, List.of(new Step.Inject(errorOn("r", "t"))), Optional.empty());
        assertThat(problem(arms)).hasValueSatisfying(t -> assertThat(t).contains("again").contains("rule r").contains("repetition"));
        Step.Repeat releases = new Step.Repeat("again", 2, List.of(new Step.ReleaseHold(new RuleId("h"))), Optional.empty());
        assertThat(problem(releases)).hasValueSatisfying(t -> assertThat(t).contains("repetition"));
        Step.Repeat deferred = new Step.Repeat("again", 2,
                List.of(new Step.Witness("w", StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(new TopicPartition("t", 0)))),
                        Step.WitnessTiming.AFTER_WORKLOAD)), Optional.empty());
        assertThat(problem(deferred)).hasValueSatisfying(t -> assertThat(t).contains("repetition").contains("AFTER_WORKLOAD"));
    }

    @Test
    void aConditionReadsAWitnessAnEarlierStepOfTheSamePathCertainlyTook() {
        Step.Conditional reads = new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(offsets("x", "t")), List.of());
        assertThat(problem(reads)).hasValueSatisfying(t -> assertThat(t).contains("witness w").contains("no earlier step"));
        assertThat(problem(offsets("w", "t"), reads)).isEmpty();
        // Taken only in one arm of an earlier conditional is not certain.
        Step.Conditional takes = new Step.Conditional("first", new Condition.WitnessAnswered("w"), List.of(offsets("y", "t")), List.of());
        Step.Conditional readsY = new Step.Conditional("second", new Condition.WitnessAnswered("y"), List.of(), List.of());
        assertThat(problem(offsets("w", "t"), takes, readsY)).hasValueSatisfying(t -> assertThat(t).contains("witness y"));
        // Taken by a sibling branch is a race.
        Step.Parallel racing = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", offsets("w", "t")), branch("b", new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(), List.of())));
        assertThat(problem(racing)).hasValueSatisfying(t -> assertThat(t).contains("witness w"));
        // Deferred until the workload has finished is not available to a step in the run.
        Step.Witness late = new Step.Witness("w",
                StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(new TopicPartition("t", 0)))), Step.WitnessTiming.AFTER_WORKLOAD);
        assertThat(problem(late, reads)).hasValueSatisfying(t -> assertThat(t).contains("witness w"));
    }

    @Test
    void aRuleAndAnAwaitedRequestInSiblingBranchesAreARace() {
        Step.PrepareObservation prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1));
        Step.AwaitObservation await = new Step.AwaitObservation(prepare.id());
        Step.Parallel racing = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.StartWorkload(), await), branch("b", new Step.Inject(errorOn("r", "t"))));
        assertThat(problem(prepare, racing, new Step.AwaitWorkload())).hasValueSatisfying(t -> assertThat(t).contains("conflicting effects").contains("race"));
        Step.Parallel elsewhere = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.StartWorkload(), await), branch("b", new Step.Inject(errorOn("r", "u"))));
        assertThat(problem(prepare, elsewhere, new Step.AwaitWorkload())).as("traffic can include another topic").hasValueSatisfying(t -> assertThat(t).contains("conflicting effects"));
    }

    @Test
    void aHoldIsReleasedOnlyByAStepThatIsCertainlyAfterItsArming() {
        FaultRule hold = new FaultRule(new RuleId("h"), produce("t", 1), RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
        Step.Parallel siblings = parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.Inject(hold)), branch("b", new Step.ReleaseHold(new RuleId("h"))));
        assertThat(problem(siblings)).hasValueSatisfying(t -> assertThat(t).contains("rule h").contains("sibling"));
        assertThat(problem(new Step.Inject(hold), new Step.StartWorkload(), new Step.ReleaseHold(new RuleId("h")), new Step.AwaitWorkload())).isEmpty();
        Step.Conditional maybe = new Step.Conditional("c", new Condition.WitnessAnswered("w"), List.of(new Step.Inject(hold)), List.of());
        assertThat(problem(offsets("w", "t"), maybe, new Step.ReleaseHold(new RuleId("h"))))
                .as("armed on one path only").hasValueSatisfying(t -> assertThat(t).contains("rule h"));
    }

    @Test
    void barrierPredecessorsEstablishDefiniteWitnessAndHoldDependencies() {
        Step.Barrier ready = new Step.Barrier("ready");
        Step.Conditional read = new Step.Conditional("read", new Condition.WitnessAnswered("w"), List.of(), List.of());
        FaultRule hold = new FaultRule(new RuleId("h"), produce("t", 1), RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("reader", ready, read), branch("writer", offsets("w", "t"), ready)))).isEmpty();
        assertThat(problem(parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("release", ready, new Step.StartWorkload(), new Step.ReleaseHold(hold.id())), branch("arm", new Step.Inject(hold), ready)), new Step.AwaitWorkload())).isEmpty();
        Step.Conditional maybe = new Step.Conditional("maybe", new Condition.WitnessAnswered("initial"),
                List.of(new Step.Inject(hold)), List.of());
        assertThat(problem(offsets("initial", "t"), parallel("p", Step.JoinPolicy.WAIT_ALL,
                branch("release", ready, new Step.ReleaseHold(hold.id())), branch("arm", maybe, ready))))
                .hasValueSatisfying(t -> assertThat(t).contains("rule h").contains("certainly"));
    }

    @Test
    void nestedParallelOwnsItsBarriersAndIterationNamesCannotCollide() {
        Step.Barrier ready = new Step.Barrier("ready");
        Step.Parallel inner = parallel("inner", Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.Barrier("ready")), branch("b", new Step.Barrier("ready")));
        assertThat(problem(parallel("outer", Step.JoinPolicy.WAIT_ALL,
                branch("a", inner, ready), branch("b", ready)))).isEmpty();
        assertThat(problem(offsets("w#1", "t"))).hasValueSatisfying(t -> assertThat(t).contains("reserved"));
    }

    // --- conditions over a witness ---

    private static StateSnapshot snapshot(StateAnswer answer, String topic) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(new TopicPartition(topic, 0))), answer, OptionalLong.empty(),
                studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.UNORDERED, "test");
    }

    private static StateAnswer endsAt(String topic, long highWatermark) {
        return new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                Map.of(new TopicPartition(topic, 0), new StateValue.PartitionOffset(0, highWatermark, OptionalLong.empty()))));
    }

    @Test
    void aConditionOnAnOffsetIsDecidedFromAPresentWitnessAndNeverFromAnythingElse() {
        Condition atLeastFive = new Condition.PartitionEndAtLeast("w", new TopicPartition("t", 0), 5);
        assertThat(atLeastFive.test(Map.of("w", snapshot(endsAt("t", 5), "t")))).isTrue();
        assertThat(atLeastFive.test(Map.of("w", snapshot(endsAt("t", 4), "t")))).isFalse();

        assertThatThrownBy(() -> atLeastFive.test(Map.of()))
                .isInstanceOfSatisfying(Condition.Undecidable.class, e -> assertThat(e.infrastructure()).isFalse());
        assertThatThrownBy(() -> atLeastFive.test(Map.of("w", snapshot(new StateAnswer.Unavailable("moving"), "t"))))
                .isInstanceOfSatisfying(Condition.Undecidable.class, e -> assertThat(e.infrastructure()).as("unavailable is the backend's").isTrue());
        assertThatThrownBy(() -> atLeastFive.test(Map.of("w", snapshot(new StateAnswer.Unsupported("no"), "t"))))
                .isInstanceOfSatisfying(Condition.Undecidable.class, e -> assertThat(e.infrastructure()).isFalse());
        assertThatThrownBy(() -> atLeastFive.test(Map.of("w", snapshot(endsAt("u", 9), "u"))))
                .as("a witness that does not cover the partition says nothing about it").isInstanceOf(Condition.Undecidable.class);
    }

    // --- fragments and typed parameters (D8-03, D8-13) ---

    @Test
    void aFragmentExpandsToPlainStepsWithItsTypedArgumentsSubstituted() {
        Fragment fragment = new Fragment("fail-then-wait",
                List.of(Fragment.Parameter.string("topic", "[a-z]+", Optional.empty()),
                        Fragment.Parameter.integer("nth", 1, 10, Optional.of(2)),
                        Fragment.Parameter.string("tag", "[a-z0-9]+", Optional.of("x"))),
                List.of(new Step.Inject(new FaultRule(new RuleId("fail-${tag}"), produce("${topic}", 1), RequestPhase.BEFORE_APPLY,
                                new RuleAction.ReturnError(new KafkaErrorCode((short) 10)))),
                        new Step.PrepareObservation(new RuleId("observe-${tag}"), produce("${topic}", 3)),
                        new Step.AwaitObservation(new RuleId("observe-${tag}")),
                        offsets("seen-${tag}-${nth}", "${topic}")));

        List<Step> steps = fragment.expand(Map.of("topic", "orders"));

        assertThat(steps).hasSize(4);
        assertThat(((Step.Inject) steps.get(0)).rule().id().value()).isEqualTo("fail-x");
        assertThat(((Step.Inject) steps.get(0)).rule().selector().topic()).contains("orders");
        assertThat(((Step.PrepareObservation) steps.get(1)).id()).isEqualTo(new RuleId("observe-x"));
        assertThat(((Step.AwaitObservation) steps.get(2)).id()).isEqualTo(new RuleId("observe-x"));
        assertThat(((Step.Witness) steps.get(3)).name()).isEqualTo("seen-x-2");
        assertThat(((StateQuery.PartitionOffsets) ((Step.Witness) steps.get(3)).request().query()).partitions())
                .containsExactly(new TopicPartition("orders", 0));
        // Two invocations of one fragment stay apart by their own argument.
        List<Step> other = fragment.expand(Map.of("topic", "orders", "tag", "b", "nth", "7"));
        assertThat(((Step.Inject) other.get(0)).rule().id().value()).isEqualTo("fail-b");
        assertThat(problem(steps.get(0), other.get(0))).isEmpty();
    }

    @Test
    void anArgumentThatIsMissingUnknownOrOutOfItsConstraintRefusesTheExpansion() {
        Fragment fragment = new Fragment("f",
                List.of(Fragment.Parameter.string("topic", "[a-z]+", Optional.empty()), Fragment.Parameter.integer("nth", 1, 10, Optional.of(2))),
                List.of(offsets("w-${nth}", "${topic}")));

        assertThatThrownBy(() -> fragment.expand(Map.of())).hasMessageContaining("topic").hasMessageContaining("required");
        assertThatThrownBy(() -> fragment.expand(Map.of("topic", "t", "nope", "1"))).hasMessageContaining("nope").hasMessageContaining("not a parameter");
        assertThatThrownBy(() -> fragment.expand(Map.of("topic", "UPPER"))).hasMessageContaining("topic").hasMessageContaining("[a-z]+");
        assertThatThrownBy(() -> fragment.expand(Map.of("topic", "t", "nth", "11"))).hasMessageContaining("nth").hasMessageContaining("10");
        assertThatThrownBy(() -> fragment.expand(Map.of("topic", "t", "nth", "two"))).hasMessageContaining("nth").hasMessageContaining("integer");
    }

    @Test
    void aFragmentThatNamesAnUndeclaredParameterIsRefusedWhenItIsBuilt() {
        assertThatThrownBy(() -> new Fragment("f", List.of(), List.of(offsets("w-${ghost}", "t"))))
                .hasMessageContaining("ghost").hasMessageContaining("not declared");
        assertThatThrownBy(() -> new Fragment("f",
                List.of(Fragment.Parameter.integer("n", 1, 2, Optional.of(3))), List.of(offsets("w", "t"))))
                .as("a default outside its own constraint").isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aMutationsTopicsAreParameterisedLikeAnyOtherTextSlot() {
        Fragment fragment = new Fragment("grow",
                List.of(Fragment.Parameter.string("topic", "[a-z]+", Optional.empty())),
                List.of(new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CreateTopic(
                                new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("${topic}", 2))),
                        new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ExpandPartitions("${topic}", 4)),
                        new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(
                                new TopicPartition("${topic}", 1), new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(2))),
                        new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AdvanceLogStart(new TopicPartition("${topic}", 0), 5)),
                        new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.DeleteTopic("${topic}"))));

        List<Step> steps = fragment.expand(Map.of("topic", "orders"));

        assertThat(steps).extracting(step -> ((Step.Mutate) step).mutation().toString()).allMatch(text -> text.contains("orders") && !text.contains("${"));
    }
}
