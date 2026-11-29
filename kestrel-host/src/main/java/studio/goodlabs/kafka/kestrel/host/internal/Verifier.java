// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * What the host stores of a client's secret (ADR-0017 section 5): the name of a hash and the digest of the secret. The
 * secret itself is never sent except as the {@code authorization} bearer value of later calls, and the verifier alone is
 * never sufficient to authenticate. Comparison is constant time.
 */
public record Verifier(String algorithm, byte[] digest) {

    /** The only algorithm of v1; an unknown one is refused, never defaulted. */
    public static final String SHA_256 = "sha-256";

    public Verifier {
        Objects.requireNonNull(algorithm, "algorithm");
        digest = digest.clone();
    }

    public static boolean knows(String algorithm) {
        return SHA_256.equals(algorithm);
    }

    public static Verifier sha256Of(byte[] secret) {
        return new Verifier(SHA_256, hash(secret));
    }

    /** {@code sha-256:<hex>}, the form a child host reads on standard input. */
    public static Verifier parse(String text) {
        int colon = text.indexOf(':');
        if (colon <= 0) {
            throw new IllegalArgumentException("a verifier is <algorithm>:<hex digest>");
        }
        String algorithm = text.substring(0, colon).trim();
        if (!knows(algorithm)) {
            throw new IllegalArgumentException("unknown verifier algorithm '" + algorithm + "'");
        }
        byte[] digest = HexFormat.of().parseHex(text.substring(colon + 1).trim());
        if (digest.length != 32) {
            throw new IllegalArgumentException("a sha-256 digest is 32 bytes, got " + digest.length);
        }
        return new Verifier(algorithm, digest);
    }

    /** Whether the two verifiers would accept the same secret (same algorithm and digest), compared in constant time. */
    public boolean sameAs(Verifier other) {
        return algorithm.equals(other.algorithm) && MessageDigest.isEqual(digest, other.digest);
    }

    /** Whether {@code secret} is the one this verifier was made from. */
    public boolean accepts(byte[] secret) {
        if (secret == null || !knows(algorithm)) {
            return false;
        }
        return MessageDigest.isEqual(digest, hash(secret));
    }

    private static byte[] hash(byte[] secret) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(secret);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every JVM", e);
        }
    }

    @Override
    public String toString() {
        return algorithm + ":" + HexFormat.of().formatHex(digest);
    }
}
