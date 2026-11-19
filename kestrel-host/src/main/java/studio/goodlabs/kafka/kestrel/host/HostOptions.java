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
 */
public record HostOptions(BackendRegistry registry, String principalVerifier, int port, HostLimits limits) {

    public HostOptions {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(principalVerifier, "principalVerifier");
        Objects.requireNonNull(limits, "limits");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
    }

    public static HostOptions of(BackendRegistry registry, String principalVerifier) {
        return new HostOptions(registry, principalVerifier, 0, HostLimits.defaults());
    }

    public HostOptions withLimits(HostLimits limits) {
        return new HostOptions(registry, principalVerifier, port, limits);
    }
}
