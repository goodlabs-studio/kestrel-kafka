// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import java.time.Duration;

/**
 * Multi-topic addressing over the wire (#525, S17, feature {@code scenario.topic-addressing.v1}): each data-addressing action carries its topic as
 * an optional field, the empty string is the primary topic and is never written (so the digest of every definition that addresses only its primary
 * topic is the one it always had), and a definition that names another topic derives the feature so a host that lacks it refuses the definition
 * before any change.
 */
class TopicAddressingWireTest {
    private static final TopicRef AUDIT = TopicRef.named("audit");

    /** One action of each addressing kind, addressed to the given topic. */
    private static List<Action> addressed(TopicRef topic) {
        var record = new ActorWorkload.Record(new ActorWorkload.Fixed(1), "v");
        return List.of(
                new ActorWorkload.Produce("p", List.of(record), 30_000, topic),
                new ActorWorkload.QueueProduce("p", List.of(record), topic),
                new ActorWorkload.WireProduce("w", 1, 7, "v", 20_000, topic),
                new ActorWorkload.WireAcksProduce("w", 1, 7, 1, "v", false, 20_000, topic),
                new ActorWorkload.WireListOffset("w", 1, 7, -1, 20_000, topic),
                new ActorWorkload.WirePartitionRead("w", 1, ActorWorkload.PartitionReadOperation.LIST_OFFSETS, 7, -1, 20_000, Optional.empty(), 0, topic),
                new ActorWorkload.NoCommittedRecords(1, 1_000, topic),
                new ActorWorkload.NativeListOffset("r", 1, -1, 20_000, topic),
                new ActorWorkload.CaptureLeaderEpoch("w", 1, Optional.empty(), 0, 20_000, topic),
                new ActorWorkload.ProduceKeyed("p", List.of(new ActorWorkload.KeyedRecord("k", "v")), 1, 2, List.of(), 30_000, topic));
    }

    /** A plan whose only addressing action is the one given, performed by a direct consumer. */
    private static ActorWorkload planWith(Action action) {
        var plan = new PlanBuilder();
        plan.operation("open", new ActorWorkload.OpenDirectConsumer("r", List.of(new ActorWorkload.DirectPartition(0, 0)), ActorWorkload.ResetPolicy.EARLIEST, 0));
        plan.operation("addressed", action);
        plan.operation("close", new ActorWorkload.Close("r"));
        return plan.build("orders", List.of(ActorWorkload.Actor.directConsumer("r")));
    }

    @Test void aNativeOffsetLookupThatNamesATopicIsCheckedAgainstTheClusterAndDerivesTheFeature() {
        var named = planWith(new ActorWorkload.NativeListOffset("r", 0, -1, 20_000, AUDIT));
        assertThat(named.addressesNamedTopics()).isTrue();
        assertThat(planWith(new ActorWorkload.NativeListOffset("r", 0, -1, 20_000)).addressesNamedTopics()).isFalse();
        var cluster = List.of(new TopicSpec("orders", 2), new TopicSpec("audit", 1));
        named.validateTopics(cluster);
        assertThatThrownBy(() -> planWith(new ActorWorkload.NativeListOffset("r", 1, -1, 20_000, AUDIT)).validateTopics(cluster)).as("a partition the second topic does not have").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> planWith(new ActorWorkload.NativeListOffset("r", 0, -1, 20_000, TopicRef.named("missing"))).validateTopics(cluster)).as("a topic the cluster does not declare").isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aKeyedProduceThatNamesATopicIsCheckedAgainstTheClusterAndDerivesTheFeature() {
        java.util.function.Function<ActorWorkload.ProduceKeyed, ActorWorkload> plan = keyed -> {
            var builder = new PlanBuilder();
            builder.operation("open", new ActorWorkload.OpenKeyedProducer("p", 0, 0));
            builder.operation("send", keyed);
            builder.operation("close", new ActorWorkload.Close("p"));
            return builder.build("orders", List.of(ActorWorkload.Actor.producer("p", 1)));
        };
        var records = List.of(new ActorWorkload.KeyedRecord("k", "v"));
        var cluster = List.of(new TopicSpec("orders", 2), new TopicSpec("audit", 3));
        var named = plan.apply(new ActorWorkload.ProduceKeyed("p", records, 1, 3, List.of(), 30_000, AUDIT));
        assertThat(named.addressesNamedTopics()).isTrue();
        assertThat(plan.apply(new ActorWorkload.ProduceKeyed("p", records, 1, 2, List.of(), 30_000)).addressesNamedTopics()).isFalse();
        named.validateTopics(cluster);
        assertThatThrownBy(() -> plan.apply(new ActorWorkload.ProduceKeyed("p", records, 1, 2, List.of(), 30_000, AUDIT)).validateTopics(cluster)).as("a partition limit that is not the second topic's layout").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> plan.apply(new ActorWorkload.ProduceKeyed("p", records, 1, 3, List.of(), 30_000, TopicRef.named("missing"))).validateTopics(cluster)).as("a topic the cluster does not declare").isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aLeaderEpochCaptureThatNamesATopicIsCheckedAgainstTheClusterAndDerivesTheFeature() {
        java.util.function.Function<ActorWorkload.CaptureLeaderEpoch, ActorWorkload> plan = capture -> {
            var builder = new PlanBuilder();
            builder.operation("open", new ActorWorkload.Open("w"));
            builder.operation("capture", capture);
            builder.operation("close", new ActorWorkload.Close("w"));
            return builder.build("orders", List.of(ActorWorkload.Actor.wire("w")));
        };
        var cluster = List.of(new TopicSpec("orders", 2), new TopicSpec("audit", 1));
        var named = plan.apply(new ActorWorkload.CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 20_000, AUDIT));
        assertThat(named.addressesNamedTopics()).isTrue();
        assertThat(plan.apply(new ActorWorkload.CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 20_000)).addressesNamedTopics()).isFalse();
        named.validateTopics(cluster);
        assertThatThrownBy(() -> plan.apply(new ActorWorkload.CaptureLeaderEpoch("w", 1, Optional.empty(), 0, 20_000, AUDIT)).validateTopics(cluster)).as("a partition the second topic does not have").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> plan.apply(new ActorWorkload.CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 20_000, TopicRef.named("missing"))).validateTopics(cluster)).as("a topic the cluster does not declare").isInstanceOf(IllegalArgumentException.class);
    }

    @Test void everyAddressingActionCarriesItsNamedTopicAcrossTheWireAndBack() {
        for (var action : addressed(AUDIT)) {
            var wire = ActorWorkloadCodec.action(new PlannedAction(ActionId.named("a"), action));
            assertThat(wire.toString()).as(action.getClass().getSimpleName()).contains("topic: \"audit\"");
            assertThat(ActorWorkloadCodec.action(wire)).as(action.getClass().getSimpleName()).isEqualTo(action);
        }
    }

    @Test void thePrimaryTopicIsNeverWrittenSoItsDefinitionKeepsItsBytes() {
        for (var action : addressed(TopicRef.primary())) {
            var wire = ActorWorkloadCodec.action(new PlannedAction(ActionId.named("a"), action));
            assertThat(wire.toString()).as(action.getClass().getSimpleName()).doesNotContain("topic");
            assertThat(ActorWorkloadCodec.action(wire)).isEqualTo(action);
        }
    }

    @Test void aNamedTopicIsPartOfTheDefinitionsIdentity() {
        for (int i = 0; i < addressed(AUDIT).size(); i++) {
            var named = ActorWorkloadCodec.action(new PlannedAction(ActionId.named("a"), addressed(AUDIT).get(i)));
            var primary = ActorWorkloadCodec.action(new PlannedAction(ActionId.named("a"), addressed(TopicRef.primary()).get(i)));
            assertThat(named.toByteArray()).as("action %d", i).isNotEqualTo(primary.toByteArray());
        }
    }

    @Test void aQueuedProduceNamesATopicLikeAProduceAndKeepsItsTimeoutWithTheAwait() {
        var queued = RemoteProto.ActorAction.newBuilder().setId("q").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("p")
                .addRecords(RemoteProto.ActorRecordInput.newBuilder().setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)).setValue("v")).setTopic("audit")).build();
        assertThat(((ActorWorkload.QueueProduce) ActorWorkloadCodec.action(queued)).topic()).isEqualTo(AUDIT);
        var timed = queued.toBuilder().setQueueProduce(queued.getQueueProduce().toBuilder().setTimeoutMillis(5)).build();
        assertThatThrownBy(() -> ActorWorkloadCodec.action(timed)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("AwaitAcks");
    }

    private static PortableScenario definition(TopicRef second) {
        var plan = new PlanBuilder();
        plan.operation("open-p", new ActorWorkload.Open("p"));
        plan.operation("send-orders", new ActorWorkload.Produce("p", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "o-1")), 30_000, TopicRef.primary()));
        plan.operation("send-second", new ActorWorkload.Produce("p", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a-1")), 30_000, second));
        plan.operation("close-p", new ActorWorkload.Close("p"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("p", 1)));
        var scenario = new Scenario("authored.features", new ClusterSpecification(1, List.of(new TopicSpec("orders", 1), new TopicSpec("audit", 1)), KafkaTarget.of(3, 7)),
                java.util.Set.of(), List.<studio.goodlabs.kafka.kestrel.domain.scenario.Step>of(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload(), new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload()),
                List.<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>of(studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission.oracle(workload).orElseThrow()), Duration.ofMinutes(1));
        return new PortableScenario(scenario, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.ActorPlan(workload));
    }

    @Test void aDefinitionThatNamesAnotherTopicRequiresTheFeatureAndOneThatDoesNotDoesNot() {
        assertThat(ScenarioFeatureRequirements.of(definition(AUDIT))).contains(ScenarioFeatureRequirements.TOPIC_ADDRESSING);
        assertThat(ScenarioFeatureRequirements.of(definition(TopicRef.primary()))).doesNotContain(ScenarioFeatureRequirements.TOPIC_ADDRESSING);
        assertThat(ScenarioFeatureRequirements.TOPIC_ADDRESSING).isEqualTo("scenario.topic-addressing.v1");
    }

    @Test void theRemoteFormOfADefinitionWithANamedTopicDecodesToTheSameDefinition() {
        var portable = definition(AUDIT);
        var wire = DefinitionEncoder.authored(portable);
        var plan = RemoteScenarios.toPlan(wire, true);
        assertThat(plan.definition().actorPlan().orElseThrow()).isEqualTo(portable.actorPlan().orElseThrow());
        // the digest of the definition names the topic: the primary form of the same experiment is another definition
        assertThat(Fingerprint.ofDefinition(wire)).isNotEqualTo(Fingerprint.ofDefinition(DefinitionEncoder.authored(definition(TopicRef.primary()))));
    }
}
