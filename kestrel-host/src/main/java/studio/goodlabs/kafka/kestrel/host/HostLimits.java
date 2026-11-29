// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
 * @param maxFinishBytes the most serialized bytes a finish result may occupy, so a recorded operation is always retrievable
 * @param maxWitnessBytes the most serialized bytes a state witness may occupy; a larger one is refused, never shortened (B4b)
 */
public record HostLimits(
        int maxOperationRecordsPerSession,
        int maxSessionsCreatedPerPrincipal,
        int maxSubscriptionsPerSession,
        int maxAwaitMillis,
        int maxFinishEvents,
        int maxFinishBytes,
        int maxWitnessBytes) {

    public HostLimits {
        if (maxOperationRecordsPerSession < 1
                || maxSessionsCreatedPerPrincipal < 1
                || maxSubscriptionsPerSession < 1
                || maxAwaitMillis < 1
                || maxFinishEvents < 1
                || maxFinishBytes < 1
                || maxWitnessBytes < 1) {
            throw new IllegalArgumentException("every limit must be at least 1");
        }
    }

    public static HostLimits defaults() {
        return new HostLimits(4096, 10_000, 8, 120_000, 50_000, 3 * 1024 * 1024, 3 * 1024 * 1024);
    }

    public HostLimits withMaxSessionsCreatedPerPrincipal(int value) {
        return new HostLimits(maxOperationRecordsPerSession, value, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents, maxFinishBytes, maxWitnessBytes);
    }

    public HostLimits withMaxOperationRecordsPerSession(int value) {
        return new HostLimits(value, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents, maxFinishBytes, maxWitnessBytes);
    }

    public HostLimits withMaxFinishEvents(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, value, maxFinishBytes, maxWitnessBytes);
    }

    public HostLimits withMaxFinishBytes(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents, value, maxWitnessBytes);
    }

    public HostLimits withMaxSubscriptionsPerSession(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, value, maxAwaitMillis, maxFinishEvents, maxFinishBytes, maxWitnessBytes);
    }

    public HostLimits withMaxWitnessBytes(int value) {
        return new HostLimits(maxOperationRecordsPerSession, maxSessionsCreatedPerPrincipal, maxSubscriptionsPerSession, maxAwaitMillis, maxFinishEvents, maxFinishBytes, value);
    }
}
