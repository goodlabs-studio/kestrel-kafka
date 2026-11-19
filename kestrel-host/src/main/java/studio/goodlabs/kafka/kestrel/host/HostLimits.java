package studio.goodlabs.kafka.kestrel.host;

/**
 * The bounds a host enforces and advertises through {@code GetCapabilities}, so clients adapt. The numbers are
 * <em>provisional</em>, never normative (ADR-0017 section 6): a smaller configured limit lets an acceptance suite run
 * with caps of one or two.
 *
 * @param maxOperationRecordsPerSession records kept per session; at the cap a new key is refused, never an old one evicted
 * @param maxSessionsCreatedPerPrincipal the lifetime creation cap (per host lifetime), refused and never recycled
 * @param maxSubscriptionsPerSession concurrent observation streams per session
 * @param maxAwaitMillis the longest an await may wait
 * @param maxFinishEvents the most events a finish result carries; a larger trace is reported incomplete, never truncated
 */
public record HostLimits(
        int maxOperationRecordsPerSession,
        int maxSessionsCreatedPerPrincipal,
        int maxSubscriptionsPerSession,
        int maxAwaitMillis,
        int maxFinishEvents) {

    public HostLimits {
        if (maxOperationRecordsPerSession < 1
                || maxSessionsCreatedPerPrincipal < 1
                || maxSubscriptionsPerSession < 1
                || maxAwaitMillis < 1
                || maxFinishEvents < 1) {
            throw new IllegalArgumentException("every limit must be at least 1");
        }
    }

    public static HostLimits defaults() {
        return new HostLimits(4096, 10_000, 8, 120_000, 50_000);
    }

    public HostLimits withMaxSessionsCreatedPerPrincipal(int value) {
        return new HostLimits(maxOperationRecordsPerSession, value, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents);
    }

    public HostLimits withMaxOperationRecordsPerSession(int value) {
        return new HostLimits(value, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents);
    }

    public HostLimits withMaxFinishEvents(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, value);
    }

    public HostLimits withMaxSubscriptionsPerSession(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, value, maxAwaitMillis, maxFinishEvents);
    }
}
