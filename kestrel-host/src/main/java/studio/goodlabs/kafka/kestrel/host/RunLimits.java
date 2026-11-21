package studio.goodlabs.kafka.kestrel.host;

/**
 * The bounds of the scenario-run surface (D9, Proposed), kept apart from {@link HostLimits} so the earlier surface's limits
 * keep their shape. Provisional, never normative, advertised through {@code GetCapabilities} when the host serves runs.
 *
 * @param maxRunsPerPrincipal the lifetime cap of runs created (per host lifetime); runs are never evicted, so a new key at
 *     the cap is refused
 * @param maxConcurrentRuns runs that are not yet terminal at one time; a new run over it is refused (retryable)
 * @param maxDefinitionBytes the most serialized bytes a scenario definition may occupy; a larger one is refused, never truncated
 */
public record RunLimits(int maxRunsPerPrincipal, int maxConcurrentRuns, int maxDefinitionBytes) {

    public RunLimits {
        if (maxRunsPerPrincipal < 1 || maxConcurrentRuns < 1 || maxDefinitionBytes < 1) {
            throw new IllegalArgumentException("every run limit must be at least 1");
        }
    }

    public static RunLimits defaults() {
        return new RunLimits(1_000, 8, 256 * 1024);
    }

    public RunLimits withMaxRunsPerPrincipal(int value) {
        return new RunLimits(value, maxConcurrentRuns, maxDefinitionBytes);
    }

    public RunLimits withMaxConcurrentRuns(int value) {
        return new RunLimits(maxRunsPerPrincipal, value, maxDefinitionBytes);
    }

    public RunLimits withMaxDefinitionBytes(int value) {
        return new RunLimits(maxRunsPerPrincipal, maxConcurrentRuns, value);
    }
}
