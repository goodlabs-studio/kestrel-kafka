package studio.goodlabs.kafka.kestrel.domain.outcome;

import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The result of executing a scenario. Only {@link Passed} is a pass: a scenario whose
 * required fault could not be injected is {@link Unsupported}, and a backend that could not
 * run or observe it reliably is an {@link InfrastructureError}. Neither converts to a pass.
 */
public sealed interface ScenarioOutcome {

    ReportStatus status();

    /** Required faults ran and every assertion held. */
    record Passed(List<AssertionResult> assertions) implements ScenarioOutcome {
        public Passed {
            assertions = List.copyOf(assertions);
            for (AssertionResult result : assertions) {
                if (!result.passed()) {
                    throw new IllegalArgumentException("a passed outcome cannot contain a failed assertion: " + result);
                }
            }
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.PASSED;
        }
    }

    /** The scenario ran but did not meet its contract. */
    record Failed(FailureReason reason, List<AssertionResult> assertions, String detail) implements ScenarioOutcome {
        public Failed {
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(detail, "detail");
            assertions = List.copyOf(assertions);
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.FAILED;
        }
    }

    /** The backend lacks capabilities the scenario requires. */
    record Unsupported(Set<CapabilityId> missing, UnsupportedStage stage, String detail) implements ScenarioOutcome {
        public Unsupported {
            missing = Set.copyOf(missing);
            Objects.requireNonNull(stage, "stage");
            Objects.requireNonNull(detail, "detail");
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.UNSUPPORTED;
        }
    }

    /** The caller cancelled execution. Distinct from a deadline, which is a failure. */
    record Cancelled(String detail) implements ScenarioOutcome {
        public Cancelled {
            Objects.requireNonNull(detail, "detail");
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.CANCELLED;
        }
    }

    /** The backend could not start, run, or reliably observe the scenario. */
    record InfrastructureError(String detail) implements ScenarioOutcome {
        public InfrastructureError {
            Objects.requireNonNull(detail, "detail");
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.ERROR;
        }
    }
}
