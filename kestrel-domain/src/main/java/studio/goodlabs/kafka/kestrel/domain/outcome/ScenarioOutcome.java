// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RequirementVerdict;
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

    /**
     * The scenario cannot meaningfully run on this Kafka target: a fact about Kafka, not about
     * the simulator (ADR-0007). For example a KIP-848 requirement against a release that lacks
     * the feature. The evidence is the verdicts that established it. Never a pass.
     */
    record Inapplicable(String detail, List<RequirementVerdict> evidence) implements ScenarioOutcome {
        public Inapplicable {
            Objects.requireNonNull(detail, "detail");
            evidence = List.copyOf(evidence);
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.INAPPLICABLE;
        }
    }

    /**
     * The scenario or its configuration is wrong; neither the backend nor the property under
     * test is at fault. Never skippable and never a pass.
     */
    record Invalid(String detail) implements ScenarioOutcome {
        public Invalid {
            Objects.requireNonNull(detail, "detail");
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.INVALID;
        }
    }

    /**
     * The caller cancelled execution. Distinct from a deadline, which is a failure. {@code assertions} is a
     * diagnostic and never a verdict: the assertions that had been decided when the cancellation took effect (a
     * conclusive failure followed by cancellation is reported cancelled, never passed, and the failure is kept
     * here). Empty when nothing had been decided.
     */
    record Cancelled(String detail, List<AssertionResult> assertions) implements ScenarioOutcome {
        public Cancelled {
            Objects.requireNonNull(detail, "detail");
            assertions = List.copyOf(assertions);
        }

        public Cancelled(String detail) {
            this(detail, List.of());
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.CANCELLED;
        }
    }

    /**
     * The backend could not start, run, or reliably observe the scenario. {@code assertions} is a diagnostic and
     * never a verdict: what had been decided when the infrastructure failed (every assertion held, then the cleanup
     * of the run failed, is an infrastructure error that keeps the facts it asserted). Empty when nothing had been decided.
     */
    record InfrastructureError(String detail, List<AssertionResult> assertions) implements ScenarioOutcome {
        public InfrastructureError {
            Objects.requireNonNull(detail, "detail");
            assertions = List.copyOf(assertions);
        }

        public InfrastructureError(String detail) {
            this(detail, List.of());
        }

        @Override
        public ReportStatus status() {
            return ReportStatus.ERROR;
        }
    }
}
