// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.Footprint;
import studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.host.HostLimits;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import org.junit.jupiter.api.Tag;

/**
 * Remote composition is a representation of the one shared transformation: same refusals, same output, no second semantics. A composed
 * definition has the same canonical definition and digest whether Java or the remote host composed it (#525 S6).
 */
@Tag("slice:S6")
class ComposeScenarioTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);
    private static final Footprint READER = Footprint.requests(1, 2, 3).onTopics("orders").openingConnection();
    private static final String REFUSED = "cannot be established as experiment-neutral for this definition; use a derived definition";

    private final HostCore core = new HostCore(BackendRegistry.of(List.of()), Verifier.parse("sha-256:" + "0".repeat(64)),
            HostLimits.defaults(), true, true, true, true, RunLimits.defaults());

    private static RemoteProto.ErrorKind kind(StatusRuntimeException refused) {
        var status = io.grpc.protobuf.StatusProto.fromThrowable(refused);
        for (var any : status.getDetailsList()) {
            if (any.is(RemoteProto.ErrorDetail.class)) {
                try { return any.unpack(RemoteProto.ErrorDetail.class).getKind(); }
                catch (com.google.protobuf.InvalidProtocolBufferException bad) { throw new IllegalStateException(bad); }
            }
        }
        throw new AssertionError("no typed detail: " + refused.getStatus());
    }

    private static String message(StatusRuntimeException refused) {
        var status = io.grpc.protobuf.StatusProto.fromThrowable(refused);
        return status.getMessage() + " " + status.getDetailsList();
    }

    /** The catalogue's lost-response experiment as the host instantiates it: its definition carries the revision and arguments. */
    private RemoteProto.ScenarioDefinition baseWire() {
        return RemoteCatalogue.instantiate(core, "produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"), core.features()).getDefinition();
    }

    /** The registered recipe with the slots its revision declares removed, so the cases below declare exactly the slots they exercise. */
    private static PortableScenario catalogue() {
        var registered = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders")).definition();
        return new PortableScenario(registered.scenario(), registered.workload(), List.of(), Optional.empty());
    }

    // ---- named catalogue extension points, and a derivation's extra topics: Java and remote are one transformation ----------------------------

    @Test void theCatalogueRevisionDeclaresNamedSlotsInItsDescriptorAndItsInstantiatedDefinitionAndAnExtensionAtOneComposesIdenticallyInJavaAndRemote() {
        var descriptor = RemoteCatalogue.describeDescriptor("produce.before-apply-disconnect-idempotent", "5");
        assertThat(descriptor.getSlotsList()).extracting(RemoteProto.CatalogueSlotDescriptor::getId).containsExactly("after-retry", "before-close");
        assertThat(descriptor.getSlotsList()).allSatisfy(slot -> assertThat(slot.getFixture()).startsWith("neutrality/"));
        var wireBase = baseWire();
        assertThat(wireBase.getInsertionSlotsList()).extracting(RemoteProto.InsertionSlot::getId).containsExactly("after-retry", "before-close");

        var wire = RemoteProto.ScenarioExtension.newBuilder().setName("with-diagnostic-read").addSlotInsertions(slotInsertion("after-retry", readback("diagnostic-read")))
                .addAssertions(wireReadStatement("diagnostic-read"));
        var response = core.composeScenario(request(wireBase, wire).build());
        var entry = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        var javaComposed = ScenarioComposition.extend(entry.definition(), ScenarioExtension.named("with-diagnostic-read").at("after-retry", readback("diagnostic-read"))
                .assertThat(readStatement("diagnostic-read")).build(), DefinitionDigest.of(entry).orElseThrow());
        assertThat(response.getDefinition()).as("one canonical definition, whoever composed it").isEqualTo(DefinitionEncoder.authored(javaComposed));
        assertThat(response.getInspection().getDefinitionDigest()).isEqualTo(DefinitionDigest.of(javaComposed).orElseThrow());
        assertThat(response.getDefinition().getWorkload().getActorPlan().getActionsList().stream().map(RemoteProto.ActorAction::getId))
                .containsExactly("#1", "#2", "#3", "#4", "diagnostic-read", "#5", "#6", "#7");
    }

    @Test void aSlotTheDefinitionDoesNotDeclareIsRefusedRemotelyAsNotNeutralNamingTheDeclaredOnes() {
        var wire = RemoteProto.ScenarioExtension.newBuilder().setName("with-diagnostic-read").addSlotInsertions(slotInsertion("before-retry", readback("diagnostic-read")));
        assertThatThrownBy(() -> core.composeScenario(request(baseWire(), wire).build())).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
            assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(message(e)).contains("slot 'before-retry' " + REFUSED).contains("after-retry").contains("before-close");
        });
        var write = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000));
        var interfering = RemoteProto.ScenarioExtension.newBuilder().setName("with-write").addSlotInsertions(slotInsertion("after-retry", write));
        assertThatThrownBy(() -> core.composeScenario(request(baseWire(), interfering).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(message(e)).contains(REFUSED).contains("WRITES_LOG"));
    }

    @Test void aDerivationDeclaresExtraTopicsIdenticallyInJavaAndRemoteAndNeedsItsFeature() {
        var base = slotted();
        var wire = RemoteProto.DeriveScenario.newBuilder().setName("lost-response-with-audit").setRestateAllAssertions(true)
                .addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(3).putConfigs("retention.ms", "60000"));
        var baseWire = DefinitionEncoder.authored(base);
        var response = core.composeScenario(derive(baseWire, wire).build());
        var javaDerived = ScenarioComposition.derive(Derivation.from(base).renamed("lost-response-with-audit").restateAll()
                .withTopic(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("audit", 3, Map.of("retention.ms", "60000"))).build(), DefinitionDigest.of(base).orElseThrow());
        assertThat(response.getDefinition()).isEqualTo(DefinitionEncoder.authored(javaDerived));
        assertThat(response.getInspection().getDefinitionDigest()).isEqualTo(DefinitionDigest.of(javaDerived).orElseThrow());
        assertThat(response.getDefinition().getCluster().getTopicsList()).extracting(RemoteProto.TopicSpec::getName).containsExactly("orders", "audit");
        assertThat(response.getDefinition().getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_DERIVATION);
        assertThat(response.getInspection().getDefinitionDigest()).as("the topology is part of identity").isNotEqualTo(response.getBaseDefinitionDigest());

        var withoutFeature = derive(baseWire, wire).clearRequiredFeatures()
                .addAllRequiredFeatures(core.features().stream().filter(f -> !f.equals("scenario.derivation-topics.v1")).toList()).build();
        assertThatThrownBy(() -> core.composeScenario(withoutFeature)).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
        for (var clash : List.of("orders", "audit")) {
            var twice = RemoteProto.DeriveScenario.newBuilder().setName("clash").setRestateAllAssertions(true)
                    .addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(1))
                    .addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName(clash).setPartitions(1));
            assertThatThrownBy(() -> core.composeScenario(derive(baseWire, twice).build())).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
                assertThat(message(e)).contains("never redefines");
            });
        }
    }

    /** The same experiment revised by its author to declare where an independent witness and an independent read may be added. */
    private static PortableScenario slotted() {
        var base = catalogue();
        return new PortableScenario(base.scenario(), base.workload(), List.of(
                InsertionSlot.atCheckpoint("at-baseline", CheckpointRef.of("baseline"), READER, "neutrality/lost-response-witness"),
                InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, "neutrality/lost-response-reader")), Optional.empty());
    }

    private static Step.Witness witness(String name) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static StateInvariantOracle obligation() {
        return new StateInvariantOracle("consumer expects end offset 1", List.of(new StateInvariant.EndOffset("consumer-check", PARTITION, Comparison.EXACTLY, 1)));
    }

    private static RemoteProto.ScenarioExtension.Builder extension(String checkpoint, boolean intervention) {
        return RemoteProto.ScenarioExtension.newBuilder().setName("extended-lost-response")
                .addCheckpoints(RemoteProto.CheckpointExtension.newBuilder().setCheckpoint(checkpoint)
                        .addBeforeResume(DefinitionEncoder.step(witness("consumer-check"))).setDeclareIntervention(intervention))
                .addAssertions(DefinitionEncoder.assertion(obligation()));
    }

    private RemoteProto.ComposeScenarioRequest.Builder request(RemoteProto.ScenarioDefinition base, RemoteProto.ScenarioExtension.Builder extension) {
        return RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).setExtension(extension).addAllRequiredFeatures(core.features());
    }

    private RemoteProto.ComposeScenarioRequest.Builder derive(RemoteProto.ScenarioDefinition base, RemoteProto.DeriveScenario.Builder derive) {
        return RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).setDerive(derive).addAllRequiredFeatures(core.features());
    }

    private static RemoteProto.ActionInsertion.Builder actionInsertion(ActionRef anchor, ScenarioExtension.Position position, PlannedAction... actions) {
        var wire = RemoteProto.ActionInsertion.newBuilder().setAnchor(ActionRefs.encode(anchor)).setPosition(DefinitionEncoder.position(position));
        for (var action : actions) wire.addActions(ActorWorkloadCodec.action(action));
        return wire;
    }

    private static RemoteProto.SlotInsertion.Builder slotInsertion(String slot, PlannedAction... actions) {
        var wire = RemoteProto.SlotInsertion.newBuilder().setSlot(slot);
        for (var action : actions) wire.addActions(ActorWorkloadCodec.action(action));
        return wire;
    }

    private static PlannedAction readback(String id) {
        return new PlannedAction(ActionId.named(id), new ActorWorkload.Readback(List.of(new ActorWorkload.ReadExtent(0, 2))));
    }

    /** What the inserted read must return: the extension states it (the request holds none of it, and the composition never derives it). */
    private static studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle readStatement(String id) {
        var expected = List.of(new Catalogue.ExpectedRecord(0, 0, null, "before"), new Catalogue.ExpectedRecord(0, 1, null, "retried"));
        var plan = new studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder();
        plan.operation(id, new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(expected)))
                .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, expected));
        return plan.assertions("orders").reads().orElseThrow();
    }

    private static RemoteProto.ScenarioAssertion wireReadStatement(String id) {
        return RemoteProto.ScenarioAssertion.newBuilder().setActorRead(studio.goodlabs.kafka.kestrel.definition.internal.AssertionWireCodec.actorReadAssertion(readStatement(id))).build();
    }

    private String digestOf(RemoteProto.ScenarioDefinition definition) {
        return core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addAllRequiredFeatures(core.features()).build())
                .getDefinitionDigest();
    }

    // ---- additive extension: one transformation, two representations ----------------------------------------------------------------

    @Test void theRemoteOutputIsTheJavaCompositionEncodedWithANewIdentity() {
        var javaBase = slotted();
        var base = DefinitionEncoder.authored(javaBase);
        var response = core.composeScenario(request(base, extension("baseline", false)).build());
        var out = response.getDefinition();
        assertThat(out.getName()).isEqualTo("extended-lost-response");
        assertThat(out.getRevision()).as("no inherited catalogue revision").isEmpty();
        assertThat(out.getParametersCount()).as("no inherited recipe identity").isZero();
        assertThat(out.getArgumentsCount()).isZero();
        assertThat(response.getBaseDefinitionDigest()).isEqualTo(digestOf(base));
        assertThat(response.getInspection().getDefinitionDigest()).as("the digest identifies the concrete output").isNotEqualTo(response.getBaseDefinitionDigest());
        assertThat(out.getStepsCount()).isEqualTo(base.getStepsCount() + 1);
        assertThat(out.getAssertionsCount()).isEqualTo(base.getAssertionsCount() + 1);
        assertThat(out.getInsertionSlotsCount()).as("the base's declared contract is carried").isEqualTo(2);

        // The Java composition of the same inputs is the same canonical definition and the same digest.
        var javaComposed = ScenarioComposition.extend(javaBase, new ScenarioExtension("extended-lost-response",
                List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(witness("consumer-check")), false)), List.of(), List.of(obligation())),
                DefinitionDigest.of(javaBase).orElseThrow());
        assertThat(out).isEqualTo(DefinitionEncoder.authored(javaComposed));
        assertThat(response.getInspection().getDefinitionDigest()).isEqualTo(DefinitionDigest.of(javaComposed).orElseThrow());
        assertThat(out.getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_EXTENSION);
        assertThat(out.getLineage().getBaseDigest()).isEqualTo(response.getBaseDefinitionDigest());
        assertThat(response.getInspection().getRequiredCapabilityIdsList()).isEqualTo(ScenarioValidation.inspect(javaComposed).union().stream()
                .map(r -> r.id().value()).sorted().toList());
        assertThat(response.getInspection().getRequiredFeatureIdsList()).contains("scenario.insertion-slots.v2", "scenario.derivation.v1");
        // The returned concrete definition is an ordinary definition: it validates and runs through the same decoder.
        assertThat(digestOf(out)).isEqualTo(response.getInspection().getDefinitionDigest());
    }

    @Test void anInsertionAtADeclaredSlotGivesTheSameFrozenCompositeInJavaAndRemoteAndItRoundTripsInIdForm() {
        var javaBase = slotted();
        var insertion = slotInsertion("before-slot-7", readback("visible-read"));
        var wire = RemoteProto.ScenarioExtension.newBuilder().setName("with-visible-check").addSlotInsertions(insertion).addAssertions(wireReadStatement("visible-read"));
        var response = core.composeScenario(request(DefinitionEncoder.authored(javaBase), wire).build());
        var out = response.getDefinition();

        var javaComposed = ScenarioComposition.extend(javaBase, new ScenarioExtension("with-visible-check", List.of(),
                List.of(new ScenarioExtension.SlotInsertion("before-slot-7", List.of(readback("visible-read")))), List.of(readStatement("visible-read"))),
                DefinitionDigest.of(javaBase).orElseThrow());
        assertThat(out).as("one canonical definition, whoever composed it").isEqualTo(DefinitionEncoder.authored(javaComposed));
        assertThat(response.getInspection().getDefinitionDigest()).isEqualTo(DefinitionDigest.of(javaComposed).orElseThrow());

        // A legacy base with an inserted named action is encoded in the id form: every action has an id, the base's keep their literal #n.
        var ids = out.getWorkload().getActorPlan().getActionsList().stream().map(RemoteProto.ActorAction::getId).toList();
        assertThat(ids).containsExactly("#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7");
        // The slots follow the plan into the id form, still anchored at the literal id.
        assertThat(out.getInsertionSlotsList()).allSatisfy(slot -> assertThat(slot.getAnchorCase() != RemoteProto.InsertionSlot.AnchorCase.ACTION
                || !slot.getAction().getAction().getId().isEmpty()).isTrue());
        // It decodes to the identical plan and encodes again to exactly itself, with a stable digest.
        var decoded = RemoteScenarios.toPlan(out, true);
        assertThat(DefinitionEncoder.authored(decoded.definition())).isEqualTo(out);
        assertThat(decoded.digest()).isEqualTo(response.getInspection().getDefinitionDigest().substring("sha-256:".length()));
        assertThat(decoded.definition().actorPlan().orElseThrow().ids()).extracting(ActionId::value)
                .containsExactly("#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7");
        var again = core.composeScenario(request(DefinitionEncoder.authored(javaBase), wire).build());
        assertThat(again.getInspection().getDefinitionDigest()).as("composing again gives the same digest").isEqualTo(response.getInspection().getDefinitionDigest());
        // The provenance of what is created from it records the lineage, never the base's identity.
        assertThat(decoded.provenance().getDerivedFromDigest()).isEqualTo(response.getBaseDefinitionDigest());
        assertThat(decoded.provenance().getLineageKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_EXTENSION);
        assertThat(decoded.provenance().getDigest()).isNotEqualTo(response.getBaseDefinitionDigest());
    }

    @Test void aReadInsertionWithoutASlotIsRefusedRemotelyEvenThoughItIsReadOnly() {
        var wire = RemoteProto.ScenarioExtension.newBuilder().setName("with-visible-check")
                .addSlotInsertions(slotInsertion("before-slot-7", readback("visible-read")));
        assertThatThrownBy(() -> core.composeScenario(request(baseWire(), wire).build())).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
            assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(message(e)).contains("slot 'before-slot-7' " + REFUSED);
        });
        // the same read under a slot that states another topic is refused too
        var other = new PortableScenario(catalogue().scenario(), catalogue().workload(),
                List.of(InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(1, 2, 3).onTopics("payments").openingConnection(), "neutrality/x")), Optional.empty());
        assertThatThrownBy(() -> core.composeScenario(request(DefinitionEncoder.authored(other), wire).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(message(e)).contains(REFUSED));
    }

    @Test void aStepWithoutASlotIsRefusedRemotelyAndAProductInterventionIsAlwaysADerivedDefinition() {
        assertThatThrownBy(() -> core.composeScenario(request(baseWire(), extension("baseline", false)).build())).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
            assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(message(e)).contains("step Witness at checkpoint 'baseline' " + REFUSED);
        });
        assertThatThrownBy(() -> core.composeScenario(request(DefinitionEncoder.authored(slotted()), extension("baseline", true)).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(message(e)).contains("product intervention"));
    }

    // ---- derivation ------------------------------------------------------------------------------------------------------------------

    @Test void aDerivedDefinitionIsTheSameInJavaAndRemoteAndRecordsItsLineageWithoutInheritingAnything() {
        var javaBase = slotted();
        var extra = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000));
        var wire = RemoteProto.DeriveScenario.newBuilder().setName("lost-response-with-extra-write")
                .addActions(actionInsertion(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extra))
                .addAssertions(DefinitionEncoder.assertion(new StateInvariantOracle("two records at least", List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2)))))
                .addRestatedAssertions("idempotent retry identity for retry-fault").addRestatedAssertions("required actor reads");
        var baseWire = DefinitionEncoder.authored(javaBase);
        var response = core.composeScenario(derive(baseWire, wire).build());
        var out = response.getDefinition();

        var javaDerived = ScenarioComposition.derive(Derivation.from(javaBase).renamed("lost-response-with-extra-write")
                .insertActions(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extra)
                .assertThat(new StateInvariantOracle("two records at least", List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2))))
                .restate("idempotent retry identity for retry-fault").restate("required actor reads").build(), DefinitionDigest.of(javaBase).orElseThrow());
        assertThat(out).isEqualTo(DefinitionEncoder.authored(javaDerived));
        assertThat(response.getInspection().getDefinitionDigest()).isEqualTo(DefinitionDigest.of(javaDerived).orElseThrow());
        assertThat(out.getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_DERIVATION);
        assertThat(out.getLineage().getBaseDigest()).isEqualTo(response.getBaseDefinitionDigest());
        assertThat(out.getInsertionSlotsCount()).as("a slot is a contract about the experiment it was declared for").isZero();
        assertThat(out.getAssertionsCount()).as("base assertions are not inherited unless restated").isLessThan(baseWire.getAssertionsCount() + 2);
        assertThat(out.getRevision()).isEmpty();
        assertThat(response.getInspection().getRequiredFeatureIdsList()).contains("scenario.derivation.v1");
        assertThat(response.getInspection().getDefinitionDigest()).isNotEqualTo(response.getBaseDefinitionDigest());
    }

    @Test void aRequestStatesExactlyOneKindOfCompositionAndListsTheFeaturesItNeeds() {
        var base = DefinitionEncoder.authored(slotted());
        var neither = RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(core.features()).build();
        var both = request(base, extension("baseline", false)).setDerive(RemoteProto.DeriveScenario.newBuilder().setName("x")).build();
        for (var bad : List.of(neither, both)) {
            assertThatThrownBy(() -> core.composeScenario(bad)).isInstanceOfSatisfying(StatusRuntimeException.class,
                    e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
        }
        // a host never reads a request for less than it states: the features of an insertion and of a derivation must be listed
        var insertion = RemoteProto.ScenarioExtension.newBuilder().setName("with-visible-check")
                .addSlotInsertions(slotInsertion("before-slot-7", readback("visible-read")));
        var withoutSlots = request(base, insertion).clearRequiredFeatures()
                .addAllRequiredFeatures(core.features().stream().filter(f -> !f.equals("scenario.insertion-slots.v2")).toList()).build();
        assertThatThrownBy(() -> core.composeScenario(withoutSlots)).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
        var withoutDerivation = derive(base, RemoteProto.DeriveScenario.newBuilder().setName("x").setRestateAllAssertions(true)).clearRequiredFeatures()
                .addAllRequiredFeatures(core.features().stream().filter(f -> !f.equals("scenario.derivation.v1")).toList()).build();
        assertThatThrownBy(() -> core.composeScenario(withoutDerivation)).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
    }

    @Test void anInterventionIsDeclaredOnTheExistingActorCheckpointOnlyByADerivation() {
        var base = DefinitionEncoder.authored(slotted());
        var derive = RemoteProto.DeriveScenario.newBuilder().setName("with-intervention").setRestateAllAssertions(true)
                .addCheckpoints(RemoteProto.CheckpointExtension.newBuilder().setCheckpoint("baseline").setDeclareIntervention(true));
        var response = core.composeScenario(derive(base, derive).build());
        assertThat(response.getDefinition().getWorkload().getActorPlan().getInterventionCheckpointsList()).containsExactly("baseline");
        assertThat(base.getWorkload().getActorPlan().getInterventionCheckpointsList()).isEmpty();
    }

    @Test void refusalsAreTypedAndAtomic() {
        var base = DefinitionEncoder.authored(slotted());
        assertThatThrownBy(() -> core.composeScenario(request(base, extension("no-such-checkpoint", false)).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
        // A step that would consume the workload's own synchronization is not an extension.
        var bad = RemoteProto.ScenarioExtension.newBuilder().setName("bad").addCheckpoints(RemoteProto.CheckpointExtension.newBuilder()
                .setCheckpoint("baseline").addBeforeResume(DefinitionEncoder.step(new Step.ResumeWorkload("baseline"))));
        assertThatThrownBy(() -> core.composeScenario(request(base, bad).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
        // A base that needs a feature the caller did not declare is refused before anything is composed.
        assertThatThrownBy(() -> core.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addRequiredFeatures("scenario.workload-contract.v1")
                .setExtension(extension("baseline", false)).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
    }

    @Test void aSlotAnchoredAtAnActionThePlanDoesNotHaveIsRefused() {
        var base = DefinitionEncoder.authored(slotted()).toBuilder();
        // the plan has seven actions, #1 to #7: an anchor names the id of one of them
        for (int i = 0; i < base.getInsertionSlotsCount(); i++) {
            var slot = base.getInsertionSlots(i);
            if (slot.hasAction()) base.setInsertionSlots(i, slot.toBuilder().setAction(slot.getAction().toBuilder().setAction(
                    RemoteProto.ActionRef.newBuilder().setId("#99"))));
        }
        var other = base.build();
        assertThatThrownBy(() -> core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(other).addAllRequiredFeatures(core.features()).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
    }

    @Test void aDefinitionThatDeclaresSlotsOrALineageNeedsTheFeaturesAndItsDigestChangesWithThem() {
        var withSlots = DefinitionEncoder.authored(slotted());
        var plain = DefinitionEncoder.authored(catalogue());
        assertThat(Fingerprint.ofDefinition(withSlots)).isNotEqualTo(Fingerprint.ofDefinition(plain));
        assertThat(Fingerprint.ofDefinition(plain)).as("a definition with neither keeps the digest it had")
                .isEqualTo(Fingerprint.ofDefinition(plain.toBuilder().clearInsertionSlots().clearLineage().build()));
        var withoutFeature = core.features().stream().filter(f -> !f.equals("scenario.insertion-slots.v2")).toList();
        assertThatThrownBy(() -> core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(withSlots).addAllRequiredFeatures(withoutFeature).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
        var lineaged = plain.toBuilder().setLineage(RemoteProto.DefinitionLineage.newBuilder().setKind(RemoteProto.LineageKind.LINEAGE_KIND_DERIVATION)
                .setBaseDigest("sha-256:" + "c".repeat(64))).build();
        assertThat(Fingerprint.ofDefinition(lineaged)).as("lineage is part of identity").isNotEqualTo(Fingerprint.ofDefinition(plain));
        var unspecified = plain.toBuilder().setLineage(RemoteProto.DefinitionLineage.newBuilder().setBaseDigest("sha-256:" + "c".repeat(64))).build();
        assertThatThrownBy(() -> core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(unspecified).addAllRequiredFeatures(core.features()).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
    }

    @Test void aBaseWithVariantsAndADeclaredClientIsComposedAndEncodedLosslessly() {
        java.util.List<Step> paused = java.util.List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("pause"),
                new Step.ResumeWorkload("pause"), new Step.AwaitWorkload());
        var client = studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.declared("my-client", Set.of());
        var scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("variants", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(
                1, List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)),
                Set.of(), List.of(), List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1)),
                java.time.Duration.ofSeconds(30), new studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility(
                        studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.none(), client),
                List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant("a", studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.of(
                                studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.Feature.enabledAtLevel(
                                        new studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId("transaction.version"), 2)), paused,
                                List.of(new studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise.ApiVersionObserved(
                                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(0),
                                        new studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange((short) 3, (short) 9)))),
                        new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant("b", studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.none(), paused)));
        var base = DefinitionEncoder.authored(new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(scenario,
                new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped(),
                List.of(InsertionSlot.atCheckpoint("at-pause", CheckpointRef.of("pause"), READER, "neutrality/variants")), Optional.empty()));
        var ext = RemoteProto.ScenarioExtension.newBuilder().setName("extended").addCheckpoints(RemoteProto.CheckpointExtension.newBuilder()
                .setCheckpoint("pause").addBeforeResume(DefinitionEncoder.step(witness("check")))).build();
        var out = core.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).setExtension(ext).addAllRequiredFeatures(core.features()).build());
        assertThat(out.getDefinition().getVariantsCount()).isEqualTo(2);
        assertThat(out.getDefinition().getVariants(1).getStepsCount()).isEqualTo(5);
        assertThat(out.getDefinition().getClient().getLibrary()).isEqualTo("my-client");
        assertThat(out.getDefinition().getVariants(0).getApplicabilityCount()).as("applicability survives").isEqualTo(1);
        assertThat(out.getDefinition().getVariants(0).getPremisesCount()).as("premises survive").isEqualTo(1);
    }

    @Test void statedCapabilityRequirementsSurviveCompositionAndRoundTripThroughTheWire() {
        var scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("stated", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(
                1, List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)),
                Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("z.extra"), studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("a.extra")),
                List.of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1)), java.time.Duration.ofSeconds(30));
        var wire = DefinitionEncoder.authored(new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(scenario, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped()));
        assertThat(wire.getStatedCapabilityIdsList()).containsExactly("a.extra", "z.extra");

        var decoded = RemoteScenarios.toPlan(wire, true);
        assertThat(decoded.definition().scenario().requirements()).isEqualTo(scenario.requirements());
        assertThat(studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.inspect(decoded.definition()).union())
                .containsAll(scenario.requirements());
        // Identity covers the set, not its order or repetition, and a definition that states none keeps its digest.
        var reordered = wire.toBuilder().clearStatedCapabilityIds().addStatedCapabilityIds("z.extra").addStatedCapabilityIds("a.extra").addStatedCapabilityIds("a.extra").build();
        assertThat(Fingerprint.ofDefinition(reordered)).isEqualTo(Fingerprint.ofDefinition(wire));
        assertThat(Fingerprint.ofDefinition(wire.toBuilder().clearStatedCapabilityIds().build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
    }
}
