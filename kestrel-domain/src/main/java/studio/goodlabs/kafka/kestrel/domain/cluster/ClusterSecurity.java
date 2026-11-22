package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;
import java.util.Optional;

/**
 * What a cluster's data plane protects (S7, D6). {@link #NONE} is plaintext with no authentication and no
 * authorisation, which is what a cluster gets when nothing is asked for. Anything else derives capabilities
 * a backend must advertise ({@code ClusterSpecification.derivedRequirements()}), so a backend that cannot
 * honour a protection is refused at preflight and never serves the cluster without it.
 *
 * @param tls TLS on the data-plane endpoints, when asked for
 */
public record ClusterSecurity(Optional<TlsSettings> tls) {

    /** No protection: what a cluster has unless a scenario or caller asks. */
    public static final ClusterSecurity NONE = new ClusterSecurity(Optional.empty());

    public ClusterSecurity {
        Objects.requireNonNull(tls, "tls");
    }

    public static ClusterSecurity withTls(TlsSettings tls) {
        return new ClusterSecurity(Optional.of(Objects.requireNonNull(tls, "tls")));
    }

    public boolean isNone() {
        return tls.isEmpty();
    }
}
