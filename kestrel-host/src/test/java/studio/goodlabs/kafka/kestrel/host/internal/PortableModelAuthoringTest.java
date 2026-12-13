// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochHistoryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActorRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;

/**
 * Before and after of authoring (#525, S5): a real custom experiment, written through the public model, to show what symbolic action
 * identities change for the person writing it and not just for the wire.
 *
 * <p>The experiment is the leader-epoch history of the catalogue ({@code metadata.leader-epoch-history}) authored from scratch:
 * capture the leader epoch, move the leader, capture it again and ask the broker what it says about both epochs. Its judgement
 * ({@link LeaderEpochHistoryOracle}) names the two captures. The tests state four things an author gains and the property that makes
 * them one definition for Java and for the remote API.
 */
class PortableModelAuthoringTest {
    private static final String TOPIC = "orders";
    private static final TopicPartition P = new TopicPartition(TOPIC, 0);

    /** A reusable behavioural sequence with parameters: capture the actor's view of the partition's leader epoch, optionally after a prior one. */
    private static ActionRef epochProbe(PlanBuilder.Scope scope, String actor, Optional<ActionRef> prior, int increment) {
        return scope.add("capture", new CaptureLeaderEpoch(actor, 0, prior, increment, 20_000));
    }

    private static Produce write(String value) {
        return new Produce("writer", List.of(new ActorWorkload.Record(new Fixed(0), value)), 30_000);
    }

    /** What an author writes. {@code warmUp} inserts a read in front of everything else, which is the edit that used to break references. */
    private record Authored(PortableScenario definition, ActionRef captureOld, ActionRef captureNew, LeaderEpochHistoryOracle history) {}

    private static Authored experiment(boolean warmUp) {
        var plan = new PlanBuilder();
        plan.add("open-writer", new Open("writer"));
        if (warmUp) plan.add("warm-up-metadata", new Metadata("writer"));
        plan.add("metadata", new Metadata("writer"));
        plan.add("write-a", write("a"));
        plan.add("write-b", write("b"));
        plan.add("write-c", write("c"));
        plan.add("open-probe", new Open("probe"));
        var captureOld = epochProbe(plan.scoped("old"), "probe", Optional.empty(), 0);
        plan.add("pause-old", new Checkpoint("old-epoch"));
        var captureNew = epochProbe(plan.scoped("new"), "probe", Optional.of(captureOld), 1);
        plan.add("write-d", write("d"));
        plan.add("write-e", write("e"));
        plan.add("pause-new", new Checkpoint("new-epoch"));
        plan.add("connect-probe", new WireConnect("probe", 0, 20_000));
        var endCurrent = plan.add("end-offset-current", new EpochEndOffset("probe",0,captureNew,captureNew,20_000));
        var endPrevious = plan.add("end-offset-previous", new EpochEndOffset("probe",0,captureNew,captureOld,20_000));
        plan.add("close-probe", new Close("probe"));
        plan.add("close-writer", new Close("writer"));
        var workload = plan.build(TOPIC, List.of(Actor.producer("writer", 1), Actor.wire("probe")));

        var move = new ClusterMutation.MoveLeader(P, new BrokerId(0));
        var topology = (java.util.function.BiFunction<String, Step.WitnessTiming, Step.Witness>) (name, timing) -> Step.Witness.of(
                name, new StateQuery.Topology(Set.of(TOPIC), Set.of()), timing).step();
        var steps = List.<Step>of(new Step.Mutate(move), new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("old-epoch"),
                topology.apply("old", Step.WitnessTiming.WHEN_REACHED), offsets("old-end"), new Step.Mutate(move),
                new Step.ResumeWorkload("old-epoch"), new Step.AwaitWorkloadCheckpoint("new-epoch"),
                topology.apply("new", Step.WitnessTiming.WHEN_REACHED), offsets("new-end"), new Step.ResumeWorkload("new-epoch"),
                new Step.AwaitWorkload(), topology.apply("final", Step.WitnessTiming.AFTER_WORKLOAD),
                new Step.Witness("log", StateRequest.unordered(new StateQuery.LogRead(P, 16, ReadIsolation.READ_UNCOMMITTED)),
                        Step.WitnessTiming.AFTER_WORKLOAD));
        var history = new LeaderEpochHistoryOracle("probe", P, captureOld, captureNew, "old", "new", "final", 0, 4);
        var assertions = List.<Assertion>of(history,
                new StateInvariantOracle("end offsets across epoch advance", List.of(
                        new StateInvariant.EndOffset("old-end", P, Comparison.EXACTLY, 3), new StateInvariant.EndOffset("new-end", P, Comparison.EXACTLY, 5))),
                new LogValuesOracle("log", P, List.of("a", "b", "c", "d", "e"), Set.of()),
                // what each epoch lookup must answer (on the retained route and on the direct one) is stated here, never in the request
                new studio.goodlabs.kafka.kestrel.domain.scenario.ActionAnswers().epochEndOffset(endCurrent, 5).epochEndOffset(endPrevious, 3).oracle().orElseThrow(),
                // every send is required to be acknowledged: the definition states it, the contract refuses a definition that does not
                studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission.oracle(workload).orElseThrow());
        var scenario = new Scenario("authored.leader-epoch-history", new ClusterSpecification(2, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)),
                Set.of(), steps, assertions, Duration.ofMinutes(5));
        return new Authored(new PortableScenario(scenario, new WorkloadContract.ActorPlan(workload)), captureOld, captureNew, history);
    }

    private static Step.Witness offsets(String name) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(P)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.WHEN_REACHED);
    }

    // ---- 1. inserting an action does not retarget the assertions that name actions --------------------------------------------

    @Test void insertingAnActionDoesNotRetargetTheAssertionsThatNameActions() {
        var plain = experiment(false);
        var inserted = experiment(true);

        // After: the judgement is the same value, and it still names the same two captures, wherever they now stand.
        assertThat(inserted.history()).isEqualTo(plain.history());
        var planPlain = plain.definition().actorPlan().orElseThrow();
        var planInserted = inserted.definition().actorPlan().orElseThrow();
        assertThat(planInserted.actions()).hasSize(planPlain.actions().size() + 1);
        assertThat(planInserted.resolve(inserted.history().beforeCapture())).isEqualTo(planPlain.resolve(plain.history().beforeCapture()))
                .isInstanceOf(CaptureLeaderEpoch.class);
        assertThat(planInserted.ordinal(inserted.captureNew().id())).as("the capture moved one place").isEqualTo(planPlain.ordinal(plain.captureNew().id()) + 1);
        assertThat(ScenarioValidation.validate(inserted.definition())).isEmpty();

        // Before: a reference was a position. The same edit in the positional form (the frozen legacy ids a catalogue revision keeps)
        // leaves every reference where it was and every action after the insertion one place later, so the oracle names another action.
        var positional = positionalPlan(false);
        var edited = positionalPlan(true);
        var staleCapture = ActionRef.legacy(5);
        assertThat(positional.resolve(staleCapture)).as("before the edit, position 5 is the capture the oracle was written for").isInstanceOf(CaptureLeaderEpoch.class);
        assertThat(edited.resolve(staleCapture)).as("after the edit the same position is another action: the reference was silently retargeted")
                .isNotInstanceOf(CaptureLeaderEpoch.class).isInstanceOf(Open.class);
    }

    /** A small plan in positional ids, as the old model could express it; {@code warmUp} inserts the same read in front as the named plan does. */
    private static ActorWorkload positionalPlan(boolean warmUp) {
        var actions = new ArrayList<ActorWorkload.Action>();
        actions.add(new Open("writer"));
        if (warmUp) actions.add(new Metadata("writer"));
        actions.add(new Metadata("writer"));
        actions.add(write("a"));
        actions.add(new Open("probe"));
        actions.add(new CaptureLeaderEpoch("probe", 0, Optional.empty(), 0, 20_000));
        actions.add(new Close("probe"));
        actions.add(new Close("writer"));
        return PlanBuilder.legacy(TOPIC, List.of(Actor.producer("writer", 1), Actor.wire("probe")), actions);
    }

    // ---- 2. a reference of the wrong kind is refused ---------------------------------------------------------------------------

    @Test void aReferenceOfTheWrongKindIsRefusedWhereverItIsMade() {
        var plain = experiment(false);
        var plan = plain.definition().actorPlan().orElseThrow();
        var writeA = ActionRef.of("write-a");

        // an action reference of the wrong action kind: an epoch query names a Produce
        var actions = new ArrayList<>(plan.actions());
        var at = actions.indexOf(actions.stream().filter(a -> a.id().value().equals("end-offset-current")).findFirst().orElseThrow());
        actions.set(at, new PlannedAction(ActionId.named("end-offset-current"), new EpochEndOffset("probe",0,writeA,plain.captureOld(),20_000)));
        assertThatThrownBy(() -> new ActorWorkload(plan.topic(), plan.actors(), actions, plan.interventionCheckpoints(), 0))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("references 'write-a'").hasMessageContaining("Produce")
                .hasMessageContaining("CaptureLeaderEpoch");

        // an action reference to an action the plan does not have, and a reference that is not an earlier action
        assertThatThrownBy(() -> new LeaderEpochHistoryOracleHolder(ActionRef.of("no-such-action"), plain.captureNew(), plain.definition()).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("references action 'no-such-action'");
        assertThatThrownBy(() -> new LeaderEpochHistoryOracleHolder(plain.captureNew(), plain.captureOld(), plain.definition()).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("after the actions it is ordered after");

        // a witness reference of the wrong kind: the oracle reads "old" as a log, the step takes it as topology
        var scenario = plain.definition().scenario();
        var asLog = new ArrayList<>(scenario.assertions());
        asLog.add(new ExactLogOracle(WitnessRef.log("old"), P, 0, 3, List.of()));
        var wrong = new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), asLog, scenario.deadline()),
                plain.definition().workload());
        assertThat(ScenarioValidation.validate(wrong)).isPresent();
        assertThat(ScenarioValidation.validate(wrong).orElseThrow().toString()).contains("witness 'old'").contains("log");

        // a checkpoint reference that no pause of the definition has, and identities that are not names at all
        var unknownPause = new ScenarioExtension("extended", List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("no-such-pause"), List.of(), false)), List.of(), List.of());
        assertThatThrownBy(() -> studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition.extend(plain.definition(), unknownPause, "sha-256:" + "a".repeat(64))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ActionRef.of("#3")).hasMessageContaining("reserved");
        assertThatThrownBy(() -> ActionRef.of("Write A")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ActorRef.of("1actor")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CheckpointRef.of("")).isInstanceOf(IllegalArgumentException.class);
    }

    /** The definition with one oracle replaced, to exercise the definition's own resolution of the references. */
    private record LeaderEpochHistoryOracleHolder(ActionRef before, ActionRef after, PortableScenario base) {
        PortableScenario build() {
            var scenario = base.scenario();
            var assertions = new ArrayList<Assertion>();
            for (var assertion : scenario.assertions()) {
                assertions.add(assertion instanceof LeaderEpochHistoryOracle old
                        ? new LeaderEpochHistoryOracle(old.actor(), old.partition(), before, after, old.before(), old.after(), old.through(), old.broker(), old.requests())
                        : assertion);
            }
            return new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline()), base.workload());
        }
    }

    // ---- 3. a parameterised behavioural sequence is reused with different parameters -------------------------------------------

    @Test void aParameterisedSequenceIsReusedWithDifferentParametersWithoutIdsColliding() {
        var plan = new PlanBuilder();
        plan.add("open-writer", new Open("writer"));
        plan.add("open-probe", new Open("probe"));
        // the same sequence three times: first epoch, the epoch after a move, and the epoch after another move; each states its own parameters
        var first = epochProbe(plan.scoped("first"), "probe", Optional.empty(), 0);
        var second = epochProbe(plan.scoped("second"), "probe", Optional.of(first), 1);
        var third = epochProbe(plan.scoped("third"), "probe", Optional.of(second), 2);
        plan.add("close-probe", new Close("probe"));
        plan.add("close-writer", new Close("writer"));
        var built = plan.build(TOPIC, List.of(Actor.producer("writer", 1), Actor.wire("probe")));

        assertThat(List.of(first, second, third)).extracting(ref -> ref.id().value()).containsExactly("first-capture", "second-capture", "third-capture");
        assertThat(((CaptureLeaderEpoch) built.resolve(third)).prior()).contains(second);
        assertThat(((CaptureLeaderEpoch) built.resolve(third)).increment()).isEqualTo(2);
        assertThat(((CaptureLeaderEpoch) built.resolve(second)).increment()).isEqualTo(1);
        // the same scope twice is the one mistake the identities catch: an id is the action's name and names exactly one
        assertThatThrownBy(() -> epochProbe(plan.scoped("first"), "probe", Optional.empty(), 0)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("duplicate action id");
        assertThatThrownBy(() -> plan.scoped("first").ref("missing")).isInstanceOf(IllegalArgumentException.class);
    }

    // ---- 4. one definition for Java and for the remote API ---------------------------------------------------------------------

    @Test void theAuthoredDefinitionIsTheSameDefinitionThroughTheRemoteModelWithTheSameDigest() {
        for (boolean warmUp : List.of(false, true)) {
            var authored = experiment(warmUp).definition();
            var wire = DefinitionEncoder.authored(authored);

            // named actions: the id form, every action has its id, every reference is an id
            var plan = wire.getWorkload().getActorPlan();
            assertThat(plan.getActionsList()).allSatisfy(action -> assertThat(action.getId()).isNotEmpty());
            assertThat(plan.getActionsList()).extracting(RemoteProto.ActorAction::getId).contains("old-capture", "new-capture");
            assertThat(plan.getActions(0).getId()).isEqualTo("open-writer");
            var epochQuery = plan.getActionsList().stream().filter(a -> a.getId().equals("end-offset-previous")).findFirst().orElseThrow().getEpochEndOffset();
            assertThat(epochQuery.getCurrent().getId()).isEqualTo("new-capture");
            assertThat(epochQuery.getRequested().getId()).isEqualTo("old-capture");

            var decoded = RemoteScenarios.toPlan(wire, true).definition();
            assertThat(decoded).as("Java to remote and back is the same definition").isEqualTo(authored);
            assertThat(Fingerprint.ofDefinition(DefinitionEncoder.authored(decoded))).as("and the same digest").isEqualTo(Fingerprint.ofDefinition(wire));
        }
        // the edit that does not change what is judged changes the definition (it has one more action), so it is a different digest
        assertThat(Fingerprint.ofDefinition(DefinitionEncoder.authored(experiment(true).definition())))
                .isNotEqualTo(Fingerprint.ofDefinition(DefinitionEncoder.authored(experiment(false).definition())));
    }

    // ---- the two wire forms: one canonical encoding per definition ------------------------------------------------------------

    private static PortableScenario openClose(List<PlannedAction> actions) {
        var plan = new ActorWorkload("t", List.of(Actor.producer("w", 1)), actions, List.of(), 0);
        var scenario = new Scenario("tiny", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)), Set.of(),
                List.of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1)), Duration.ofSeconds(30));
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }

    @Test void aPlanHasExactlyOneWireFormAndAnyOtherEncodingIsRefused() {
        var open = new Open("w");
        var close = new Close("w");

        // ids that are exactly #1..#N and no name: the legacy-ordinal form, with no id on any action
        var legacy = DefinitionEncoder.authored(openClose(List.of(new PlannedAction(ActionId.legacy(1), open), new PlannedAction(ActionId.legacy(2), close))));
        assertThat(legacy.getWorkload().getActorPlan().getActionsList()).allSatisfy(a -> assertThat(a.getId()).isEmpty());
        assertThat(RemoteScenarios.toPlan(legacy, true).definition().actorPlan().orElseThrow().ids()).containsExactly(ActionId.legacy(1), ActionId.legacy(2));

        // a frozen composite (legacy ids beside a name) is the id form, with the literal "#n" ids
        var frozen = DefinitionEncoder.authored(openClose(List.of(new PlannedAction(ActionId.parse("#1"), open),
                new PlannedAction(ActionId.named("note"), new Metadata("w")), new PlannedAction(ActionId.parse("#2"), close))));
        assertThat(frozen.getWorkload().getActorPlan().getActionsList()).extracting(RemoteProto.ActorAction::getId).containsExactly("#1", "note", "#2");
        assertThat(RemoteScenarios.toPlan(frozen, true).definition().actorPlan().orElseThrow().ids())
                .containsExactly(ActionId.parse("#1"), ActionId.named("note"), ActionId.parse("#2"));

        // mixed forms: some actions with an id and some without
        assertInvalid(withActions(frozen, plan -> plan.getActionsBuilder(0).clearId()), "mixed");
        assertInvalid(withActions(legacy, plan -> plan.getActionsBuilder(0).setId("first")), "mixed");

        // non-canonical: an id form whose ids are exactly #1..#N with no name has a second digest, so it is refused
        assertInvalid(withActions(legacy, plan -> { plan.getActionsBuilder(0).setId("#1"); plan.getActionsBuilder(1).setId("#2"); }), "legacy-ordinal form");
        // an id-form plan may not state a legacy id as a name, and a name is a name
        assertInvalid(withActions(frozen, plan -> plan.getActionsBuilder(1).setId("Not A Name")), "invalid action id");

        // an unset union is never "no workload"
        assertThatThrownBy(() -> RemoteScenarios.toPlan(legacy.toBuilder().clearWorkload().build(), true)).hasMessageContaining("no workload");
    }

    private static RemoteProto.ScenarioDefinition withActions(RemoteProto.ScenarioDefinition base,
            java.util.function.Consumer<RemoteProto.ActorWorkload.Builder> change) {
        var definition = base.toBuilder();
        var plan = definition.getWorkloadBuilder().getActorPlanBuilder();
        change.accept(plan);
        return definition.build();
    }

    private static void assertInvalid(RemoteProto.ScenarioDefinition definition, String reason) {
        assertThatThrownBy(() -> RemoteScenarios.toPlan(definition, true)).hasMessageContaining(reason);
    }
}
