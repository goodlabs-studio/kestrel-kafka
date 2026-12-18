// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionDigests;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * The canonical {@code definition/v1} digest of a portable definition (#525): the one algorithm the remote host and the Java engine
 * share, so a definition has the same digest wherever it is computed. The text is {@code sha-256:<hex>}, as a run's remote
 * provenance states it.
 *
 * <p>The digest is of the definition's meaning alone: never of the execution target, and never of a callback. A definition the
 * canonical vocabulary does not carry (a step or assertion the wire form has no message for) has no digest, and says so with an
 * empty result; it is never given an approximate one.
 */
public final class DefinitionDigest {

    /** The prefix of a digest's text: the algorithm, then the lowercase hexadecimal value. */
    public static final String PREFIX = "sha-256:";

    private DefinitionDigest() {}

    /**
     * The digest of a portable definition as it is composed or authored: its own name, no catalogue revision, no recipe parameters or
     * arguments (the form {@code ComposeScenario} returns remotely).
     *
     * @return empty when the definition uses something the canonical vocabulary does not carry
     */
    public static Optional<String> of(PortableScenario definition) {
        Objects.requireNonNull(definition, "definition");
        try {
            return Optional.of(PREFIX + DefinitionDigests.ofDefinition(DefinitionEncoder.authored(definition)));
        } catch (IllegalArgumentException | IllegalStateException | ArithmeticException notCarried) {
            return Optional.empty();
        }
    }

    /**
     * The digest of a catalogue entry: the definition the catalogue states for its exact revision, with the revision and the bound
     * arguments, the one a remote client reads from {@code InstantiateScenario} and the host reports for a run created from it.
     *
     * @return empty when the entry uses something the canonical vocabulary does not carry
     */
    public static Optional<String> of(Catalogue.Entry entry) {
        Objects.requireNonNull(entry, "entry");
        try {
            return Optional.of(PREFIX + DefinitionDigests.ofDefinition(DefinitionEncoder.definition(entry)));
        } catch (IllegalArgumentException | IllegalStateException | ArithmeticException notCarried) {
            return Optional.empty();
        }
    }
}
