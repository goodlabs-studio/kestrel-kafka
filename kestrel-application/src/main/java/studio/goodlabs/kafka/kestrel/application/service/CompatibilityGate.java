package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityEvaluator;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RequirementVerdict;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The Kafka-compatibility part of negotiation (ADR-0007), kept apart from capability
 * negotiation: it runs first, needs no variant and no capability, and the two never share a
 * vocabulary.
 *
 * <p>Before provisioning ({@link #negotiate}): evaluate the requirements against the declared
 * profile (broker requirements) and the workload's declared client profile (client
 * requirements). A requirement the Kafka target cannot meet is {@code Inapplicable}. What the
 * registry could not settle is put to the backend, which either promises a profile or says it
 * cannot present the target; whatever is still unresolved after that is {@code Unsupported},
 * because compatibility is never discovered by provisioning a cluster to find out.
 *
 * <p>After start ({@link #verify}): the session's effective profile must match the promise and
 * still satisfy the requirements. A deviation is an {@code InfrastructureError}, never
 * {@code Unsupported}, so a suite that skips unsupported scenarios cannot hide it.
 */
final class CompatibilityGate {

    /** Either the outcome that ends the run, or the promise to verify after start (absent when nothing was required). */
    record Negotiation(Optional<ScenarioOutcome> outcome, Optional<ClusterCompatibility> promised) {
        static Negotiation stop(ScenarioOutcome outcome) {
            return new Negotiation(Optional.of(outcome), Optional.empty());
        }

        static Negotiation proceed(ClusterCompatibility promised) {
            return new Negotiation(Optional.empty(), Optional.ofNullable(promised));
        }
    }

    private final CompatibilityRegistry registry;

    CompatibilityGate(CompatibilityRegistry registry) {
        this.registry = registry;
    }

    Negotiation negotiate(ClusterBackend backend, Scenario scenario) {
        ScenarioCompatibility compatibility = scenario.compatibility();
        if (compatibility.isEmpty()) {
            return Negotiation.proceed(null);
        }
        int brokers = scenario.cluster().brokers();
        ClusterCompatibility declared =
                ClusterCompatibility.uniform(brokers, registry.declaredProfile(scenario.cluster().target()));

        List<RequirementVerdict> statics = new ArrayList<>();
        for (CompatibilityRequirement requirement : compatibility.requirements().all()) {
            statics.add(CompatibilityEvaluator.evaluate(requirement, declared, compatibility.client()));
        }

        List<RequirementVerdict> unsatisfied = with(statics, Verdict.UNSATISFIED);
        if (!unsatisfied.isEmpty()) {
            return Negotiation.stop(new ScenarioOutcome.Inapplicable(
                    "this Kafka target cannot satisfy the scenario's compatibility requirements: " + unsatisfied,
                    unsatisfied));
        }

        // Only the workload can say what its client selects; the backend cannot settle that.
        List<RequirementVerdict> unresolvedClient = new ArrayList<>();
        for (RequirementVerdict verdict : with(statics, Verdict.INDETERMINATE)) {
            if (!verdict.requirement().isBrokerRequirement()) {
                unresolvedClient.add(verdict);
            }
        }
        if (!unresolvedClient.isEmpty()) {
            return Negotiation.stop(unresolved("client compatibility could not be established", unresolvedClient));
        }

        CompatibilityResolution resolution =
                backend.resolveCompatibility(scenario.cluster(), compatibility.requirements().brokerSet());
        if (resolution instanceof CompatibilityResolution.Unsupported unsupported) {
            return Negotiation.stop(new ScenarioOutcome.Unsupported(
                    Set.of(), UnsupportedStage.PREFLIGHT, "backend cannot present the Kafka target: " + unsupported.reason()));
        }
        ClusterCompatibility promised = ((CompatibilityResolution.Presents) resolution).promised();

        // The promise must be about the cluster that was asked for, whatever the requirements say.
        List<String> mismatches = targetMismatches(scenario, promised);
        if (!mismatches.isEmpty()) {
            return Negotiation.stop(new ScenarioOutcome.Unsupported(
                    Set.of(), UnsupportedStage.PREFLIGHT,
                    "backend promised a cluster other than the requested Kafka target: " + mismatches));
        }

        // A statically settled fact stays settled; an unresolved one takes the backend's promise. A
        // promise that contradicts a requirement is a backend that cannot present what is needed.
        List<RequirementVerdict> unmet = new ArrayList<>();
        for (RequirementVerdict settled : statics) {
            if (!settled.requirement().isBrokerRequirement()) {
                continue;
            }
            RequirementVerdict promisedVerdict =
                    CompatibilityEvaluator.evaluate(settled.requirement(), promised, compatibility.client());
            Verdict combined = settled.verdict() == Verdict.INDETERMINATE
                    ? promisedVerdict.verdict()
                    : (promisedVerdict.verdict() == Verdict.UNSATISFIED ? Verdict.UNSATISFIED : settled.verdict());
            if (combined != Verdict.SATISFIED) {
                unmet.add(new RequirementVerdict(settled.requirement(), combined, promisedVerdict.reason()));
            }
        }
        if (!unmet.isEmpty()) {
            return Negotiation.stop(unresolved("backend's promised profile does not meet the requirements", unmet));
        }
        return Negotiation.proceed(promised);
    }

    private static List<String> targetMismatches(Scenario scenario, ClusterCompatibility promised) {
        List<String> mismatches = new ArrayList<>();
        int expected = scenario.cluster().brokers();
        if (promised.brokers().size() != expected) {
            mismatches.add("requested " + expected + " brokers but promised " + promised.brokers().size());
        }
        for (int i = 0; i < expected; i++) {
            BrokerId id = new BrokerId(i);
            CompatibilityProfile profile = promised.brokers().get(id);
            if (profile == null) {
                mismatches.add(id + " was requested but is not promised");
            } else if (!profile.release().equals(scenario.cluster().target().release())) {
                mismatches.add(id + " is promised at release " + profile.release() + " but "
                        + scenario.cluster().target().release() + " was requested");
            }
        }
        return mismatches;
    }

    /** After start: the effective profile must match the promise and still satisfy the requirements. */
    Optional<ScenarioOutcome> verify(Scenario scenario, ClusterSession session, ClusterCompatibility promised) {
        Optional<ClusterCompatibility> effective = session.effectiveCompatibility();
        if (effective.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the backend promised a compatibility profile but the session reports none"));
        }
        List<String> deviations = effective.get().deviationsFrom(promised);
        if (!deviations.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the session deviates from the compatibility the backend promised: " + deviations));
        }
        List<RequirementVerdict> unmet = new ArrayList<>();
        for (CompatibilityRequirement requirement : scenario.compatibility().requirements().broker()) {
            RequirementVerdict verdict =
                    CompatibilityEvaluator.evaluate(requirement, effective.get(), scenario.compatibility().client());
            if (verdict.verdict() != Verdict.SATISFIED) {
                unmet.add(verdict);
            }
        }
        if (!unmet.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the session's effective compatibility does not satisfy the requirements that were negotiated: " + unmet));
        }
        return Optional.empty();
    }

    private static List<RequirementVerdict> with(List<RequirementVerdict> verdicts, Verdict wanted) {
        return verdicts.stream().filter(v -> v.verdict() == wanted).toList();
    }

    private static ScenarioOutcome unresolved(String what, List<RequirementVerdict> verdicts) {
        return new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, what + ": " + verdicts);
    }
}
