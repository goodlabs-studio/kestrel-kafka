// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
 * @param sasl authentication, and optionally authorisation, when asked for
 */
public record ClusterSecurity(Optional<TlsSettings> tls, Optional<SaslSettings> sasl) {

    /** No protection: what a cluster has unless a scenario or caller asks. */
    public static final ClusterSecurity NONE = new ClusterSecurity(Optional.empty(), Optional.empty());

    public ClusterSecurity {
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(sasl, "sasl");
    }

    public ClusterSecurity(Optional<TlsSettings> tls) {
        this(tls, Optional.empty());
    }

    public static ClusterSecurity withTls(TlsSettings tls) {
        return new ClusterSecurity(Optional.of(Objects.requireNonNull(tls, "tls")), Optional.empty());
    }

    public static ClusterSecurity withSasl(SaslSettings sasl) {
        return new ClusterSecurity(Optional.empty(), Optional.of(Objects.requireNonNull(sasl, "sasl")));
    }

    public ClusterSecurity andTls(TlsSettings tls) {
        return new ClusterSecurity(Optional.of(tls), sasl);
    }

    public ClusterSecurity andSasl(SaslSettings sasl) {
        return new ClusterSecurity(this.tls, Optional.of(sasl));
    }

    public boolean isNone() {
        return tls.isEmpty() && sasl.isEmpty();
    }
}
