package studio.goodlabs.kafka.kestrel.conformance;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The verdict function of ADR-0009: a valid reference run and a subject run are compared on the invariants the scenario
 * names, and everything that is not a comparable pair is recorded as such and is never a pass. It is pure.
 *
 * <p>Equivalence does not require identical traces, counts or timings, only the named observables. A reference that
 * failed, could not induce the fault or produced a void run gives no verdict about the simulator.
 */
public final class Comparison {

    private Comparison() {}

    public enum Cause {
        NONE,
        NOT_APPLICABLE,
        VOID_RUN,
        REFERENCE_FAILED,
        REFERENCE_UNSUPPORTED,
        MISSING_PROVENANCE,
        NOT_COMPARABLE_CONFIGURATION,
        FAULT_NOT_ESTABLISHED_ON_REFERENCE,
        FAULT_NOT_ESTABLISHED_ON_SUBJECT,
        FAULT_REQUIREMENT_DISAGREES,
        SUBJECT_UNSUPPORTED,
        SUBJECT_FAILED_WHERE_REFERENCE_PASSED,
        INVARIANT_NOT_OBSERVED,
        INVARIANT_DIFFERS
    }

    public record Result(FidelityClass fidelity, Cause cause, List<String> details) {
        public Result {
            details = List.copyOf(details);
        }

        /** Only a comparison that found the two agreeing is a conformance; a divergence is a failed verification. */
        public boolean conforms() {
            return fidelity == FidelityClass.REPRODUCED || fidelity == FidelityClass.SEMANTICALLY_EQUIVALENT;
        }
    }

    public static Result compare(RunRecord reference, RunRecord subject, Set<String> requiredInvariants) {
        if (reference.role() != RunRecord.Role.REFERENCE || subject.role() != RunRecord.Role.SUBJECT) {
            throw new IllegalArgumentException("a comparison takes a reference run and a subject run, in that order");
        }
        if (requiredInvariants.isEmpty()) {
            throw new IllegalArgumentException("a comparison with no invariants compares nothing");
        }
        if (reference.outcome() == RunRecord.Outcome.INAPPLICABLE || subject.outcome() == RunRecord.Outcome.INAPPLICABLE) {
            return result(FidelityClass.INAPPLICABLE, Cause.NOT_APPLICABLE, "the target cannot run the scenario");
        }
        for (RunRecord run : List.of(reference, subject)) {
            if (!run.traceComplete() || run.outcome() == RunRecord.Outcome.INVALID
                    || run.outcome() == RunRecord.Outcome.INFRASTRUCTURE_ERROR || run.outcome() == RunRecord.Outcome.CANCELLED) {
                return result(FidelityClass.INCONCLUSIVE, Cause.VOID_RUN,
                        run.role() + " run is void (" + run.outcome() + ", trace complete: " + run.traceComplete() + ")");
            }
        }
        if (reference.outcome() == RunRecord.Outcome.FAILED) {
            return result(FidelityClass.INCONCLUSIVE, Cause.REFERENCE_FAILED,
                    "the reference failed, so the scenario or its assumptions are wrong for real Kafka: no verdict about the simulator");
        }
        if (reference.outcome() == RunRecord.Outcome.UNSUPPORTED) {
            return result(FidelityClass.INCONCLUSIVE, Cause.REFERENCE_UNSUPPORTED,
                    "the reference could not establish a valid comparison (for example it cannot induce the fault): not a simulator gap");
        }
        if (!reference.provenance().complete() || !subject.provenance().complete()) {
            return result(FidelityClass.INCONCLUSIVE, Cause.MISSING_PROVENANCE,
                    "a record without its version and configuration provenance cannot be reproduced");
        }
        List<String> mismatched = new ArrayList<>();
        if (!reference.scenarioId().equals(subject.scenarioId()) || !reference.variant().equals(subject.variant())) {
            mismatched.add("scenario or variant");
        }
        RunRecord.Provenance a = reference.provenance();
        RunRecord.Provenance b = subject.provenance();
        if (!a.kafkaRelease().equals(b.kafkaRelease())) {
            mismatched.add("Kafka release " + a.kafkaRelease() + " / " + b.kafkaRelease());
        }
        if (!a.clientLibrary().equals(b.clientLibrary()) || !a.clientVersion().equals(b.clientVersion())
                || !a.clientConfig().equals(b.clientConfig())) {
            mismatched.add("client library, version or configuration");
        }
        if (!mismatched.isEmpty()) {
            return result(FidelityClass.INCONCLUSIVE, Cause.NOT_COMPARABLE_CONFIGURATION,
                    "the two runs did not share: " + String.join(", ", mismatched));
        }
        boolean referenceFault = reference.faultEvidence() != RunRecord.FaultEvidence.NOT_REQUIRED;
        boolean subjectFault = subject.faultEvidence() != RunRecord.FaultEvidence.NOT_REQUIRED;
        if (referenceFault != subjectFault) {
            return result(FidelityClass.INCONCLUSIVE, Cause.FAULT_REQUIREMENT_DISAGREES,
                    "one side induced a fault and the other did not");
        }
        if (reference.faultEvidence() == RunRecord.FaultEvidence.NOT_ESTABLISHED) {
            return result(FidelityClass.INCONCLUSIVE, Cause.FAULT_NOT_ESTABLISHED_ON_REFERENCE,
                    "clients that merely completed do not show the fault happened at the required stage on real Kafka");
        }
        if (subject.outcome() == RunRecord.Outcome.UNSUPPORTED) {
            return result(FidelityClass.INCONCLUSIVE, Cause.SUBJECT_UNSUPPORTED,
                    "the subject lacks the capability: an unsupported combination and a simulator gap, not a deviation");
        }
        if (subject.outcome() == RunRecord.Outcome.FAILED) {
            return result(FidelityClass.DIVERGENT, Cause.SUBJECT_FAILED_WHERE_REFERENCE_PASSED,
                    "a valid reference passed and the subject did not");
        }
        if (subject.faultEvidence() == RunRecord.FaultEvidence.NOT_ESTABLISHED) {
            return result(FidelityClass.INCONCLUSIVE, Cause.FAULT_NOT_ESTABLISHED_ON_SUBJECT,
                    "the subject passed, but nothing shows its fault happened");
        }
        List<String> unobserved = new ArrayList<>();
        List<String> differing = new ArrayList<>();
        for (String invariant : new TreeSet<>(requiredInvariants)) {
            String expected = reference.observables().get(invariant);
            String actual = subject.observables().get(invariant);
            if (expected == null || actual == null) {
                unobserved.add(invariant + " (" + (expected == null ? "reference" : "subject") + ")");
            } else if (!expected.equals(actual)) {
                differing.add(invariant + ": reference " + expected + ", subject " + actual);
            }
        }
        if (!differing.isEmpty()) {
            return new Result(FidelityClass.DIVERGENT, Cause.INVARIANT_DIFFERS, differing);
        }
        if (!unobserved.isEmpty()) {
            return new Result(FidelityClass.INCONCLUSIVE, Cause.INVARIANT_NOT_OBSERVED, unobserved);
        }
        FidelityClass agreed = reference.mechanism().equals(subject.mechanism())
                ? FidelityClass.REPRODUCED
                : FidelityClass.SEMANTICALLY_EQUIVALENT;
        return result(agreed, Cause.NONE, "every named invariant agrees");
    }

    private static Result result(FidelityClass fidelity, Cause cause, String detail) {
        return new Result(fidelity, cause, List.of(detail));
    }
}
