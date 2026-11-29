// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;

/**
 * TLS on the data-plane endpoints of a cluster (D6-07). The caller supplies the server certificate chain
 * and its private key, so the caller also controls a bad certificate (expired, issued for another host,
 * signed by an authority the client does not trust): the backend never mints or alters trust material,
 * and a failed handshake is the client's real failure, never a pass.
 *
 * <p>The private key is a secret. It is never part of {@link #toString()}, and it is the backend's to keep:
 * it appears in no event, no capability id and no outcome text (D6-12).
 *
 * @param certificateChainPem PEM-encoded certificate chain, leaf first
 * @param privateKeyPem PEM-encoded private key of the leaf
 */
public record TlsSettings(String certificateChainPem, String privateKeyPem) {

    public TlsSettings {
        Objects.requireNonNull(certificateChainPem, "certificateChainPem");
        Objects.requireNonNull(privateKeyPem, "privateKeyPem");
        if (!certificateChainPem.contains("-----BEGIN CERTIFICATE-----")) {
            throw new IllegalArgumentException("the certificate chain is not PEM");
        }
        if (!privateKeyPem.contains("PRIVATE KEY-----")) {
            throw new IllegalArgumentException("the private key is not PEM");
        }
    }

    /** Never includes the key, nor the certificate: nothing about the material is worth a log line. */
    @Override
    public String toString() {
        return "TlsSettings[redacted]";
    }
}
