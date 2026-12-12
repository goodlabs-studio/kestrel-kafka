// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Where a composed definition came from (consolidation design 5.5, #525 S6): the digest of the base it was made from and how.
 *
 * <p>It is part of the definition and so of its digest. An {@link Kind#EXTENSION} preserved the base's obligations and execution
 * contract under a declared insertion slot; a {@link Kind#DERIVATION} promises nothing inherited. Neither is ever the base's own
 * identity: a composed definition has its own name and digest, and a derived one is never presented as the original.
 */
public record Lineage(Kind kind, String baseDigest) {
    private static final Pattern DIGEST = Pattern.compile("sha-256:[0-9a-f]{64}");

    public enum Kind { EXTENSION, DERIVATION }

    public Lineage {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(baseDigest, "baseDigest");
        if (!DIGEST.matcher(baseDigest).matches()) throw new IllegalArgumentException("a lineage names its base by a sha-256:<hex> definition digest");
    }

    public static Lineage extending(String baseDigest) { return new Lineage(Kind.EXTENSION, baseDigest); }

    public static Lineage derivedFrom(String baseDigest) { return new Lineage(Kind.DERIVATION, baseDigest); }
}
