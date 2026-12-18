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

    /**
     * The feature of a binding that uses the controller endpoint the host hands it ({@code BindingDeclaration.controller_endpoint}, {@code BindingOpen.controller_bootstrap_servers}). A
     * consumer that declares it must list the feature in {@code required_features}: a host that does not know the field would otherwise read the declaration as one that does not use it.
     */
    static final String CONTROLLER_FEATURE = "binding.controller-endpoint.v1";

    /** The features a creation or a preflight with this declaration requires: the session's, and the controller endpoint's when the consumer declared that it uses it, which it must have listed. */
    static java.util.List<String> featuresOf(java.util.List<String> required, RemoteProto.BindingDeclaration declaration) {
        var all = new ArrayList<>(required);
        if (declaration.getControllerEndpoint() && !all.contains(CONTROLLER_FEATURE)) throw RemoteErrors.unsupportedFeatures(List.of(CONTROLLER_FEATURE));
        if (!all.contains(FEATURE)) all.add(FEATURE);
        return all;
    }

    /**
     * The operation kinds a binding can be handed, by the name of the {@code ActorAction.kind} field: every kind of the closed vocabulary that a binding
     * performs (a checkpoint and a bare wait are the engine's). No request holds an expectation of what its operation must observe, so no kind is withheld
     * for that reason; whether the receipt of a kind can be admitted as it is reported is the plan's admission, which refuses a plan that needs one that cannot.
     */
    private static final Map<String, Class<? extends ActorWorkload.Action>> BINDABLE = bindable();

    @SuppressWarnings("unchecked")
    private static Map<String, Class<? extends ActorWorkload.Action>> bindable() {
        var kinds = new java.util.TreeMap<String, Class<? extends ActorWorkload.Action>>();
        for (var kind : RemoteProto.ActorAction.KindCase.values()) {
            if (kind == RemoteProto.ActorAction.KindCase.KIND_NOT_SET) continue;
            var name = kind.name().toLowerCase(Locale.ROOT);
            var camel = new StringBuilder();
            for (var part : name.split("_")) camel.append(Character.toUpperCase(part.charAt(0))).append(part.substring(1));
            for (var nested : ActorWorkload.class.getDeclaredClasses())
                if (nested.getSimpleName().equals(camel.toString()) && ActorWorkload.Action.class.isAssignableFrom(nested)) kinds.put(name, (Class<? extends ActorWorkload.Action>) nested);
        }
        kinds.remove("checkpoint");
        kinds.remove("wait_interval");
        return java.util.Collections.unmodifiableMap(kinds);
    }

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
     * {@code operations(binding, interventions...)} request. A definition with no typed actor plan (an untyped external
     * workload) has no remote binding at all and is {@code Unsupported} at {@code PREFLIGHT}: a second invocation vocabulary beside the closed
     * {@code ActorAction} is not designed (consolidation design 8.4, C2); such a definition runs on the external lane.
     */
    static Optional<ScenarioOutcome> admit(PortableScenario definition, ExecutionTarget target, Decoded declaration) {
        var legacy = untypedRefusal(definition);
        if (legacy.isPresent()) return legacy;
        return ManagedActorExecution.validateConsumer(definition, target, declaration.declared(), declaration.interventions());
    }

    /** The refusal of a definition that has no typed actor plan: there is no remote binding for it. */
    static Optional<ScenarioOutcome> untypedRefusal(PortableScenario definition) {
        if (definition.actorPlan().isPresent()) return Optional.empty();
        return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, UNTYPED_DETAIL));
    }

    static final String UNTYPED_DETAIL = "no typed actor plan: a definition without one has no remote operation binding; run it on the external lane (CreateRun with an actor binding)";

    /** The consumer's registered operations as the contract an engine drives; its session is the host's, never its own. */
    private record Declared(Decoded declaration) implements OperationBinding {
        @Override public ClientProfile clientProfile() { return declaration.client(); }

        @Override public Capabilities capabilities() {
            var kinds = new HashSet<Class<? extends ActorWorkload.Action>>();
            for (var name : declaration.operations()) { var kind = BINDABLE.get(name); if (kind != null) kinds.add(kind); }
            var interventions = new HashSet<String>();
            for (var choice : declaration.interventions()) if (!choice.actionId().isEmpty()) interventions.add(choice.actionId());
            return new Capabilities(kinds, interventions, declaration.wire().getControllerEndpoint());
        }

        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
            throw new UnsupportedOperationException("a declaration performs nothing: its session opens through the binding session");
        }
    }

    static io.grpc.StatusRuntimeException invalid(String why) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, why);
    }
}
