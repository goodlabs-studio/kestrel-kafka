// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ManagedActorExecution;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * What a remote consumer declares it can perform (a {@code BindingDeclaration}): decoded and validated once, turned into the one
 * {@link OperationBinding} contract that declares it, so the host's admission is the Java admission of an in-process binding with no second
 * judgement of its own. A declaration is a claim about the consumer, never proof of it: an operation it names and cannot perform is its own
 * failure, found when it is invoked.
 */
final class BindingDeclarations {
    private BindingDeclarations() {}

    static final String FEATURE = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.BINDING_SESSION;

    /** The operation kinds a binding can be handed as inputs only, by the name of the {@code ActorAction.kind} field. */
    private static final Map<String, Class<? extends ActorWorkload.Action>> BINDABLE = Map.of(
            "open", ActorWorkload.Open.class, "close", ActorWorkload.Close.class, "metadata", ActorWorkload.Metadata.class,
            "produce", ActorWorkload.Produce.class, "queue_produce", ActorWorkload.QueueProduce.class,
            "await_acks", ActorWorkload.AwaitAcks.class, "no_acks", ActorWorkload.NoAcks.class, "readback", ActorWorkload.Readback.class);

    /** The kinds of action a consumer can be handed, by the name of the {@code ActorAction.kind} field. */
    static java.util.Set<String> bindableKinds() { return BINDABLE.keySet(); }

    /** Every name of the closed vocabulary: the kinds of {@code ActorAction}, whether or not a binding can yet be handed them. */
    private static final Set<String> VOCABULARY = vocabulary();

    private static Set<String> vocabulary() {
        var names = new HashSet<String>();
        for (var kind : RemoteProto.ActorAction.KindCase.values()) if (kind != RemoteProto.ActorAction.KindCase.KIND_NOT_SET) names.add(kind.name().toLowerCase(Locale.ROOT));
        return Set.copyOf(names);
    }

    /** A decoded declaration. */
    record Decoded(RemoteProto.BindingDeclaration wire, String digest, Set<String> operations, List<ActorBinding.Intervention> interventions, ClientProfile client) {

        RemoteProto.BindingProvenance provenance() {
            return RemoteProto.BindingProvenance.newBuilder().setKind(RemoteProto.BindingKind.BINDING_KIND_REMOTE_SESSION).setDigest(digest)
                    .setImplementationName(wire.getImplementationName()).setImplementationVersion(wire.getImplementationVersion()).build();
        }

        /** The consumer's registered operations as the one binding contract; it opens nothing (the session does). */
        OperationBinding declared() {
            return new Declared(this);
        }
    }

    /** @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for a declaration that cannot mean one thing */
    static Decoded decode(RemoteProto.BindingDeclaration wire) {
        if (wire.getSerializedSize() > 16 * 1024) throw invalid("the binding declaration is over 16384 bytes");
        if (!wire.getUnknownFields().asMap().isEmpty()) throw invalid("the binding declaration carries fields this host does not know");
        var operations = new TreeSet<String>();
        for (var name : wire.getOperationsList()) {
            if (!VOCABULARY.contains(name)) throw invalid("'" + name + "' is not a kind of action: the operations a consumer registers are named by the ActorAction kinds " + new TreeSet<>(VOCABULARY));
            operations.add(name);
        }
        var interventions = new ArrayList<ActorBinding.Intervention>();
        try {
            for (var choice : wire.getInterventionsList()) interventions.add(ActorReports.intervention(choice));
        } catch (IllegalArgumentException malformed) {
            throw invalid("an intervention choice is not valid: " + malformed.getMessage());
        }
        ClientProfile client = wire.hasClientProfile()
                ? ClientProfile.declared(wire.getClientProfile().getLibrary(),
                        wire.getClientProfile().getModesList().stream().map(ClientProtocolMode::new).collect(java.util.stream.Collectors.toSet()))
                : ClientProfile.undeclared();
        return new Decoded(wire, Fingerprint.ofBindingDeclaration(wire), Set.copyOf(operations), List.copyOf(interventions), client);
    }

    /**
     * The admission of a declaration against a definition and a target, before anything is provisioned: the same pure judgement the Java API makes of an
     * {@code operations(binding, interventions...)} request. A definition with no typed actor plan (a legacy phase recipe or an untyped external
     * workload) has no remote binding at all and is {@code Unsupported} at {@code PREFLIGHT}: a second invocation vocabulary beside the closed
     * {@code ActorAction} is not designed (consolidation design 8.4, C2); such a recipe runs on the external lane until it has a typed successor revision.
     */
    static Optional<ScenarioOutcome> admit(PortableScenario definition, ExecutionTarget target, Decoded declaration) {
        var legacy = legacyRefusal(definition);
        if (legacy.isPresent()) return legacy;
        return ManagedActorExecution.validateConsumer(definition, target, declaration.declared(), declaration.interventions());
    }

    /** The refusal of a definition that has no typed actor plan: there is no remote binding for it. */
    static Optional<ScenarioOutcome> legacyRefusal(PortableScenario definition) {
        if (definition.actorPlan().isPresent()) return Optional.empty();
        return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, LEGACY_DETAIL));
    }

    static final String LEGACY_DETAIL = "legacy phase recipe: no remote operation binding; a definition with no typed actor plan is run on the external lane "
            + "(CreateRun with an actor binding) until a typed successor revision exists";

    /** The consumer's registered operations as the contract an engine drives; its session is the host's, never its own. */
    private record Declared(Decoded declaration) implements OperationBinding {
        @Override public ClientProfile clientProfile() { return declaration.client(); }

        @Override public Capabilities capabilities() {
            var kinds = new HashSet<Class<? extends ActorWorkload.Action>>();
            for (var name : declaration.operations()) { var kind = BINDABLE.get(name); if (kind != null) kinds.add(kind); }
            var interventions = new HashSet<String>();
            for (var choice : declaration.interventions()) if (!choice.actionId().isEmpty()) interventions.add(choice.actionId());
            return new Capabilities(kinds, interventions);
        }

        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
            throw new UnsupportedOperationException("a declaration performs nothing: its session opens through the binding session");
        }
    }

    static io.grpc.StatusRuntimeException invalid(String why) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, why);
    }
}
