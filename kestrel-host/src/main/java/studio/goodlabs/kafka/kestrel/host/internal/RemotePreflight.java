// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The wire form of the one structured {@link Preflight} (rpc PreflightRun). The host asks the same Java admission the Java facade
 * asks, so a Java caller and a remote caller get the same parts, codes, refusal and required features for the same request; this
 * class only says it in the wire's words. It adds no judgement of its own.
 */
final class RemotePreflight {
    private RemotePreflight() {}

    static RemoteProto.PreflightRunResponse toWire(Preflight preflight, RemoteProto.ValidateScenarioResponse inspection) {
        return toWire(preflight, inspection, null);
    }

    /** As {@link #toWire(Preflight, RemoteProto.ValidateScenarioResponse)}, naming one more feature the request's lane needs (null: none). */
    static RemoteProto.PreflightRunResponse toWire(Preflight preflight, RemoteProto.ValidateScenarioResponse inspection, String laneFeature) {
        var response = RemoteProto.PreflightRunResponse.newBuilder()
                .setStatus(status(preflight.status()))
                .setDepth(preflight.depth() == Preflight.Depth.TARGET ? RemoteProto.PreflightDepth.PREFLIGHT_DEPTH_TARGET
                        : RemoteProto.PreflightDepth.PREFLIGHT_DEPTH_STRUCTURAL)
                .setInspection(inspection)
                .addAllRequiredFeatureIds(preflight.requiredRemoteFeatures());
        if (laneFeature != null && !preflight.requiredRemoteFeatures().contains(laneFeature)) response.addRequiredFeatureIds(laneFeature);
        for (var check : preflight.checks()) {
            var wire = RemoteProto.PreflightCheck.newBuilder().setPart(part(check.part())).setStatus(status(check.status()));
            for (var diagnostic : check.diagnostics()) {
                var item = RemoteProto.PreflightDiagnostic.newBuilder()
                        .setSeverity(diagnostic.severity() == Preflight.Severity.ERROR ? RemoteProto.PreflightSeverity.PREFLIGHT_SEVERITY_ERROR
                                : RemoteProto.PreflightSeverity.PREFLIGHT_SEVERITY_NOTICE)
                        .setCode(diagnostic.code()).setMessage(diagnostic.message());
                diagnostic.missing().stream().map(c -> c.value()).sorted().forEach(item::addMissingCapabilityIds);
                wire.addDiagnostics(item);
            }
            response.addChecks(wire);
        }
        preflight.refusal().ifPresent(outcome -> {
            if (outcome instanceof ScenarioOutcome.Unsupported unsupported) {
                var refusal = RemoteProto.Unsupported.newBuilder().setDetail(unsupported.detail())
                        .setStage(RemoteProto.UnsupportedStage.valueOf("UNSUPPORTED_STAGE_" + unsupported.stage().name()));
                unsupported.missing().stream().map(c -> c.value()).sorted().forEach(refusal::addMissingCapabilityIds);
                response.setRefusal(refusal).setRefusalKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
            } else if (outcome instanceof ScenarioOutcome.Invalid) {
                response.setRefusalKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
            } else if (outcome instanceof ScenarioOutcome.Inapplicable) {
                response.setRefusalKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE);
            } else {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "preflight produced an outcome that is not a refusal");
            }
        });
        return response.build();
    }

    /**
     * A plan the canonical contract admits and this host cannot export: the executor part is refused, and the target is not asked.
     * The one judgement the host adds to the Java admission, because it is a limit of this host and not of the plan.
     */
    static Preflight refuseExecutor(Preflight admitted, ScenarioOutcome.Unsupported refusal, Preflight.Depth depth) {
        var notEvaluated = new Preflight.Diagnostic(Preflight.Severity.NOTICE, "not-evaluated", "an earlier part of the request is refused", java.util.Set.of());
        return new Preflight(depth, Preflight.Status.REFUSED, admitted.definition(), admitted.binding(),
                new Preflight.Check(Preflight.Part.EXECUTOR, Preflight.Status.REFUSED, java.util.List.of(
                        new Preflight.Diagnostic(Preflight.Severity.ERROR, "executor.host-export", refusal.detail(), refusal.missing()))),
                new Preflight.Check(Preflight.Part.TARGET, Preflight.Status.UNDETERMINABLE, java.util.List.of(notEvaluated)),
                admitted.requirements(), admitted.requiredRemoteFeatures(), admitted.definitionDigest(), java.util.Optional.of(refusal));
    }

    /**
     * A recipe with no typed actor plan (a legacy phase recipe or an untyped external workload) judged for a remote binding: its definition and the
     * declaration are well formed, and there is no remote binding for it, so the executor part is refused Unsupported at PREFLIGHT and the target is not asked.
     */
    static Preflight legacyBinding(Preflight.Depth depth, String digest, ScenarioOutcome.Unsupported refusal) {
        var notEvaluated = new Preflight.Diagnostic(Preflight.Severity.NOTICE, "not-evaluated", "an earlier part of the request is refused", java.util.Set.of());
        return new Preflight(depth, Preflight.Status.REFUSED,
                new Preflight.Check(Preflight.Part.DEFINITION, Preflight.Status.ESTABLISHED, java.util.List.of()),
                new Preflight.Check(Preflight.Part.BINDING, Preflight.Status.ESTABLISHED, java.util.List.of()),
                new Preflight.Check(Preflight.Part.EXECUTOR, Preflight.Status.REFUSED, java.util.List.of(
                        new Preflight.Diagnostic(Preflight.Severity.ERROR, "executor.legacy-phase-recipe", refusal.detail(), refusal.missing()))),
                new Preflight.Check(Preflight.Part.TARGET, Preflight.Status.UNDETERMINABLE, java.util.List.of(notEvaluated)),
                java.util.Optional.empty(), java.util.Set.of(), java.util.Optional.of(digest), java.util.Optional.of(refusal));
    }

    private static RemoteProto.PreflightStatus status(Preflight.Status status) {
        return switch (status) {
            case ESTABLISHED -> RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED;
            case REFUSED -> RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED;
            case UNDETERMINABLE -> RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE;
        };
    }

    private static RemoteProto.PreflightPart part(Preflight.Part part) {
        return switch (part) {
            case DEFINITION -> RemoteProto.PreflightPart.PREFLIGHT_PART_DEFINITION;
            case BINDING -> RemoteProto.PreflightPart.PREFLIGHT_PART_BINDING;
            case EXECUTOR -> RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR;
            case TARGET -> RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET;
        };
    }
}
