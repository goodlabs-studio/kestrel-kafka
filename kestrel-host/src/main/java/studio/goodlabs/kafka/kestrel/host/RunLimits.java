// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

/**
 * The bounds of the scenario-run surface (D9), kept apart from {@link HostLimits} so the earlier surface's limits
 * keep their shape. Provisional, never normative, advertised through {@code GetCapabilities} when the host serves runs.
 *
 * @param maxRunsPerPrincipal the lifetime cap of runs created (per host lifetime); runs are never evicted, so a new key at
 *     the cap is refused
 * @param maxConcurrentRuns runs that are not yet terminal at one time; a new run over it is refused (retryable)
 * @param maxDefinitionBytes the most serialized bytes a scenario definition may occupy; a larger one is refused, never truncated
 * @param maxRunEvents the most events one run keeps for replay (D9-10); an older one is dropped, and asking for it is observation-lost
 * @param maxStreamsPerRun the most event streams open on one run at a time (D9-18)
 */
public record RunLimits(int maxRunsPerPrincipal, int maxConcurrentRuns, int maxDefinitionBytes, int maxRunEvents, int maxStreamsPerRun) {

    /** The limits before the run event stream existed: its two bounds take their defaults. */
    public RunLimits(int maxRunsPerPrincipal, int maxConcurrentRuns, int maxDefinitionBytes) {
        this(maxRunsPerPrincipal, maxConcurrentRuns, maxDefinitionBytes, 4_096, 8);
    }

    public RunLimits {
        if (maxRunsPerPrincipal < 1 || maxConcurrentRuns < 1 || maxDefinitionBytes < 1 || maxRunEvents < 1 || maxStreamsPerRun < 1) {
            throw new IllegalArgumentException("every run limit must be at least 1");
        }
    }

    public static RunLimits defaults() {
        return new RunLimits(1_000, 8, 256 * 1024, 4_096, 8);
    }

    public RunLimits withMaxRunsPerPrincipal(int value) {
        return new RunLimits(value, maxConcurrentRuns, maxDefinitionBytes, maxRunEvents, maxStreamsPerRun);
    }

    public RunLimits withMaxConcurrentRuns(int value) {
        return new RunLimits(maxRunsPerPrincipal, value, maxDefinitionBytes, maxRunEvents, maxStreamsPerRun);
    }

    public RunLimits withMaxDefinitionBytes(int value) {
        return new RunLimits(maxRunsPerPrincipal, maxConcurrentRuns, value, maxRunEvents, maxStreamsPerRun);
    }

    /** The most events a run keeps for replay (D9-10); an older one is dropped and a stream asking for it is observation-lost. */
    public RunLimits withMaxRunEvents(int value) {
        return new RunLimits(maxRunsPerPrincipal, maxConcurrentRuns, maxDefinitionBytes, value, maxStreamsPerRun);
    }

    /** The most event streams open on one run at a time (D9-18). */
    public RunLimits withMaxStreamsPerRun(int value) {
        return new RunLimits(maxRunsPerPrincipal, maxConcurrentRuns, maxDefinitionBytes, maxRunEvents, value);
    }
}
