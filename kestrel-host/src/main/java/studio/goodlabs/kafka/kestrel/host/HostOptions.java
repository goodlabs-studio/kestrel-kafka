// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/**
 * What a host needs to start (ADR-0017 section 2). The host listens on loopback only: a non-loopback listener needs TLS
 * and provisioned principals, which this slice does not have, so there is no option to ask for one.
 *
 * @param registry the registry whose backends the host opens clusters on; whoever supplies it closes it
 * @param principalVerifier the launching principal's credential verifier, {@code sha-256:<64 hex digits>}; the secret
 *     itself is the bearer value of the principal's calls and is never given to the host
 * @param port the loopback port, or 0 to let the system pick
 * @param limits the advertised bounds
 * @param witnesses whether the host serves the state witness API (B4b); false is a host without it, which
 *     neither advertises nor implements the witness features
 * @param faults whether the host serves the fault API (B5); false is a host without it, which neither advertises
 *     nor serves the fault features and is exactly the surface before it
 * @param holds whether the host serves the hold surface of the fault API (C2b): the hold actions, the release of
 *     a hold and the wait for its resolution. False is a host with faults but no holds, which neither advertises nor serves
 *     them; it has no effect on a host without faults, which has no holds either
 * @param scenarios whether the host serves the scenario-run surface (D9): false is a host without it, which
 *     neither advertises nor serves {@code scenario.v1} and is exactly the surface before it
 * @param runLimits the bounds of the scenario-run surface; advertised only when it is served
 */
public record HostOptions(
        BackendRegistry registry, String principalVerifier, int port, HostLimits limits, boolean witnesses, boolean faults,
        boolean holds, boolean scenarios, RunLimits runLimits) {

    public HostOptions {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(principalVerifier, "principalVerifier");
        Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(runLimits, "runLimits");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
    }

    /**
     * The options as they were before the scenario-run surface (D9): seven components, and a host without
     * scenario runs, which is the surface a caller of this constructor was built against. A caller that wants the
     * runs asks for them ({@link #withScenarios}) or starts from {@link #of}.
     */
    public HostOptions(
            BackendRegistry registry, String principalVerifier, int port, HostLimits limits, boolean witnesses, boolean faults,
            boolean holds) {
        this(registry, principalVerifier, port, limits, witnesses, faults, holds, false, RunLimits.defaults());
    }

    public static HostOptions of(BackendRegistry registry, String principalVerifier) {
        return new HostOptions(registry, principalVerifier, 0, HostLimits.defaults(), true, true, true, true, RunLimits.defaults());
    }

    public HostOptions withLimits(HostLimits limits) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }

    /** A host with or without the state witness API; without it the host is the surface before B4b. */
    public HostOptions withWitnesses(boolean witnesses) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }

    /** A host with or without the fault API; without it the host is exactly the surface before B5. */
    public HostOptions withFaults(boolean faults) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }

    /** A host with or without the hold surface; without it the host is the fault surface before C2b. */
    public HostOptions withHolds(boolean holds) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }

    /** A host with or without the scenario-run surface; without it the host is exactly the surface before D9. */
    public HostOptions withScenarios(boolean scenarios) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }

    /** The bounds of the scenario-run surface. */
    public HostOptions withRunLimits(RunLimits runLimits) {
        return new HostOptions(registry, principalVerifier, port, limits, witnesses, faults, holds, scenarios, runLimits);
    }
}
