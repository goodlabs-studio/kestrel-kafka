package studio.goodlabs.kafka.kestrel.domain.outcome;

public enum FailureReason {
    /** The scenario ran and an assertion did not hold. */
    ASSERTION_FAILED,
    /** The scenario's own deadline elapsed. Not a backend timeout, which is an infrastructure error. */
    DEADLINE_EXCEEDED
}
