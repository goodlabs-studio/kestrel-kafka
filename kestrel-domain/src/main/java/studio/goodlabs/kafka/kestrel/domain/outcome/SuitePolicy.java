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

    public boolean failsBuild(ScenarioOutcome outcome) {
        ReportStatus status = outcome.status();
        if (status == ReportStatus.PASSED) {
            return false;
        }
        if (status == ReportStatus.UNSUPPORTED) {
            return this == UNSUPPORTED_IS_FAILURE;
        }
        return true;
    }
}
