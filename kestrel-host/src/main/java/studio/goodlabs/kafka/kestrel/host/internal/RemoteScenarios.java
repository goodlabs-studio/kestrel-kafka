package studio.goodlabs.kafka.kestrel.host.internal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the portable scenario definition of the remote API and the domain's {@link Scenario} and
 * {@link ScenarioOutcome} (D9, Proposed). No semantics live here beyond the representation rules of the schema: nothing is
 * defaulted (an unset step, assertion, count or version is refused {@code INVALID_ARGUMENT} before anything exists), a
 * schema version this host does not know is refused {@code UNSUPPORTED}, and every kind of outcome of the domain maps to one
 * kind of the wire, which a test enforces so that a new outcome kind fails the build instead of being mapped by accident.
 */
final class RemoteScenarios {

    /** The one schema version of the definition this host knows. */
    static final int SCHEMA_VERSION = 1;

    private RemoteScenarios() {}

    /** A definition decoded and checked: what to run, where, and its identity for idempotency. */
    record Plan(String backend, Map<String, String> options, Scenario scenario, boolean externalWorkload, String fingerprint) {}

    /**
     * Decodes a definition completely, or refuses it. Nothing here calls a backend: the backend's options are the backend's to
     * accept when the run starts, and a run whose options it refuses ends {@code INVALID}.
     *
     * @param backends the names the host's registry knows
     * @param holds whether this host serves the hold actions (a hold rule in an arm step is refused otherwise)
     */
    static Plan toPlan(RemoteProto.ScenarioDefinition definition, Set<String> backends, boolean holds) {
        if (definition.getSchemaVersion() == 0) {
            throw invalid("schema_version is required; this host knows version " + SCHEMA_VERSION);
        }
        if (definition.getSchemaVersion() != SCHEMA_VERSION) {
            throw RemoteErrors.unsupportedFeatures(List.of("scenario.schema.v" + Integer.toUnsignedString(definition.getSchemaVersion())));
        }
        if (definition.getName().isBlank()) {
            throw invalid("the scenario needs a name");
        }
        if (!backends.contains(definition.getBackend())) {
            throw invalid("no backend named '" + definition.getBackend() + "'; available: " + backends);
        }
        if (definition.getDeadlineMillis() == 0) {
            throw invalid("deadline_millis is required and must be positive");
        }
        if (definition.getAssertionsCount() == 0) {
            throw invalid("a scenario with no assertions proves nothing: state at least one");
        }
        ClusterSpecification cluster;
        try {
            if (!definition.hasCluster()) {
                throw new IllegalArgumentException("the cluster specification names no Kafka release");
            }
            cluster = HostCore.specification(definition.getCluster());
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the cluster is not valid: " + bad.getMessage());
        }
        List<Step> steps = new ArrayList<>();
        for (int i = 0; i < definition.getStepsCount(); i++) {
            steps.add(step(i + 1, definition.getSteps(i), definition.getExternalWorkload(), holds));
        }
        List<Assertion> assertions = new ArrayList<>();
        for (int i = 0; i < definition.getAssertionsCount(); i++) {
            assertions.add(assertion(i + 1, definition.getAssertions(i)));
        }
        Scenario scenario;
        try {
            scenario = new Scenario(
                    definition.getName(), cluster, Set.of(), steps, assertions,
                    Duration.ofMillis(Integer.toUnsignedLong(definition.getDeadlineMillis())));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the scenario is not valid: " + bad.getMessage());
        }
        return new Plan(
                definition.getBackend(), new TreeMap<>(definition.getBackendOptionsMap()), scenario, definition.getExternalWorkload(),
                Fingerprint.ofRun(definition));
    }

    private static Step step(int number, RemoteProto.ScenarioStep wire, boolean externalWorkload, boolean holds) {
        switch (wire.getKindCase()) {
            case WAIT_FOR:
                if (!externalWorkload) {
                    throw invalid("step " + number + " waits for traffic and the run has no external workload to produce it");
                }
                if (!wire.getWaitFor().hasSelector()) {
                    throw invalid("step " + number + " must state its selector");
                }
                return new Step.WaitFor(RemoteFaults.selectorToDomain(wire.getWaitFor().getSelector()));
            case ARM:
                if (!wire.getArm().hasRule()) {
                    throw invalid("step " + number + " must state its rule");
                }
                return new Step.Inject(RemoteFaults.toDomain(wire.getArm().getRule(), holds));
            case RELEASE_HOLD:
                if (wire.getReleaseHold().getRuleId().isBlank()) {
                    throw invalid("step " + number + " must name the rule whose hold it releases");
                }
                return new Step.ReleaseHold(new RuleId(wire.getReleaseHold().getRuleId()));
            default:
                throw invalid("step " + number + " states no step kind");
        }
    }

    private static Assertion assertion(int number, RemoteProto.ScenarioAssertion wire) {
        try {
            switch (wire.getKindCase()) {
                case FAULT_APPLIED:
                    RemoteProto.FaultAppliedAssertion applied = wire.getFaultApplied();
                    if (applied.getRuleId().isBlank()) {
                        throw new IllegalArgumentException("it must name the rule");
                    }
                    if (!applied.hasExactly()) {
                        throw new IllegalArgumentException("exactly must be stated (0 is a real claim, so not set is not 0)");
                    }
                    return new FaultAppliedAssertion(new RuleId(applied.getRuleId()), applied.getExactly());
                case REQUEST_OBSERVED:
                    RemoteProto.RequestObservedAssertion observed = wire.getRequestObserved();
                    if (!observed.hasAtLeast()) {
                        throw new IllegalArgumentException("at_least must be stated");
                    }
                    return new RequestObservedAssertion(
                            observed.hasApiKey() ? Optional.of(KafkaApiKey.of(observed.getApiKey())) : Optional.empty(), observed.getAtLeast());
                default:
                    throw new IllegalArgumentException("it states no assertion kind");
            }
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("assertion " + number + ": " + bad.getMessage());
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    // ---- outcomes -----------------------------------------------------------------------------------------------------

    /** The wire kind of every outcome of the domain. A test enumerates the sealed hierarchy against this map. */
    static final Map<Class<? extends ScenarioOutcome>, RemoteProto.RunOutcomeKind> KINDS = Map.of(
            ScenarioOutcome.Passed.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED,
            ScenarioOutcome.Failed.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED,
            ScenarioOutcome.Unsupported.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED,
            ScenarioOutcome.Inapplicable.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE,
            ScenarioOutcome.Invalid.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID,
            ScenarioOutcome.Cancelled.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED,
            ScenarioOutcome.InfrastructureError.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);

    /**
     * The wire outcome. An outcome of a kind this mapping does not know is never mapped to anything but an infrastructure
     * error that says so: it is not a pass and not silently another kind.
     */
    static RemoteProto.RunOutcome toWire(ScenarioOutcome outcome) {
        RemoteProto.RunOutcomeKind kind = KINDS.get(outcome.getClass());
        if (kind == null) {
            return RemoteProto.RunOutcome.newBuilder()
                    .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
                    .setDetail("the run ended in " + outcome.getClass().getSimpleName() + ", an outcome this host does not map")
                    .build();
        }
        RemoteProto.RunOutcome.Builder wire = RemoteProto.RunOutcome.newBuilder().setKind(kind);
        if (outcome instanceof ScenarioOutcome.Passed passed) {
            passed.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.Failed failed) {
            wire.setDetail(failed.reason() + (failed.detail().isEmpty() ? "" : ": " + failed.detail()));
            failed.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.Unsupported unsupported) {
            wire.setDetail(unsupported.stage() + (unsupported.detail().isEmpty() ? "" : ": " + unsupported.detail()));
            unsupported.missing().stream().map(CapabilityId::value).sorted().forEach(wire::addMissingCapabilityIds);
        } else if (outcome instanceof ScenarioOutcome.Inapplicable inapplicable) {
            wire.setDetail(inapplicable.detail());
        } else if (outcome instanceof ScenarioOutcome.Invalid invalid) {
            wire.setDetail(invalid.detail());
        } else if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
            wire.setDetail(cancelled.detail());
            cancelled.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            wire.setDetail(error.detail());
            error.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        }
        return wire.build();
    }

    private static RemoteProto.AssertionOutcome assertion(AssertionResult result) {
        return RemoteProto.AssertionOutcome.newBuilder()
                .setName(result.assertion()).setPassed(result.passed()).setDetail(result.detail()).build();
    }

    static RemoteProto.RunOutcome infrastructure(String detail) {
        return RemoteProto.RunOutcome.newBuilder()
                .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR).setDetail(detail).build();
    }
}
