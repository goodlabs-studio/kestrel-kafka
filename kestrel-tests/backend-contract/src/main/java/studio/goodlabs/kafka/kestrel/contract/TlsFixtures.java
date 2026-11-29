// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings;

/**
 * Certificates for the TLS contract. They are TEST FIXTURES with throwaway private keys, checked in on
 * purpose (resources {@code kestrel/contract/tls}); each is self-signed, so it is its own trust anchor. They
 * secure nothing and must never be used for anything else.
 *
 * <ul>
 *   <li>{@code good}: valid for {@code 127.0.0.1} and {@code localhost} until 2056;</li>
 *   <li>{@code other}: the same names, another key, so a client that trusts it does not trust {@code good};</li>
 *   <li>{@code wrong-host}: valid, but issued for another host name;</li>
 *   <li>{@code expired}: the right names, issued by a valid authority ({@code expired.ca.pem}), expired in 2020.</li>
 * </ul>
 */
public final class TlsFixtures {

    private TlsFixtures() {}

    /** The certificate (PEM), which is also the trust anchor a client uses for it. */
    public static String certificate(String name) {
        return read(name + ".crt.pem");
    }

    /**
     * What a client trusts to accept the fixture. A self-signed fixture is its own anchor; {@code expired} is
     * issued by a valid authority, because Java does not check the dates of a trust anchor itself, so only a
     * certificate below an anchor can be shown to expire.
     */
    public static String trustAnchor(String name) {
        return name.equals("expired") ? read("expired.ca.pem") : certificate(name);
    }

    /** The private key (PEM) of the fixture. */
    public static String privateKey(String name) {
        return read(name + ".key.pem");
    }

    public static TlsSettings settings(String name) {
        return new TlsSettings(certificate(name), privateKey(name));
    }

    private static String read(String file) {
        try (InputStream in = TlsFixtures.class.getResourceAsStream("/kestrel/contract/tls/" + file)) {
            if (in == null) {
                throw new IllegalStateException("missing TLS fixture " + file);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
