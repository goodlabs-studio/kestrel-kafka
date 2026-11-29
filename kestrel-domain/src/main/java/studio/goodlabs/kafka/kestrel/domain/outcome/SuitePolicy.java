// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

/**
 * Decides whether a result fails the build. It changes only that decision: an unsupported
 * scenario keeps its {@link ReportStatus#UNSUPPORTED} status under either policy, so it stays
 * visible in reports and is never presented as a pass.
 */
public enum SuitePolicy {
    /** Unsupported scenarios are reported but do not fail the build. */
    UNSUPPORTED_IS_SKIP,
    /** Unsupported scenarios fail the build, for suites where every scenario must be runnable. */
    UNSUPPORTED_IS_FAILURE;

    /** Inapplicable results are skipped (see {@link #failsBuild(ScenarioOutcome, InapplicablePolicy)}). */
    public boolean failsBuild(ScenarioOutcome outcome) {
        return failsBuild(outcome, InapplicablePolicy.INAPPLICABLE_IS_SKIP);
    }

    /**
     * Passed never fails the build. Unsupported follows this policy and inapplicable follows
     * {@code inapplicable}. Everything else fails, notably {@code Invalid}: it means a definition
     * needs fixing, so it is never skippable.
     */
    public boolean failsBuild(ScenarioOutcome outcome, InapplicablePolicy inapplicable) {
        ReportStatus status = outcome.status();
        if (status == ReportStatus.PASSED) {
            return false;
        }
        if (status == ReportStatus.UNSUPPORTED) {
            return this == UNSUPPORTED_IS_FAILURE;
        }
        if (status == ReportStatus.INAPPLICABLE) {
            return inapplicable == InapplicablePolicy.INAPPLICABLE_IS_FAILURE;
        }
        return true;
    }
}
