// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/** What is tested: the definition part of an {@link ExecutionRequest}. */
public sealed interface DefinitionSource {
    /**
     * A transport-independent definition. {@code origin} is present only for a catalogue entry that is verified here, at construction, against the
     * catalogue's own registration of its exact revision (equal in every part, with the same definition digest), so no construction path
     * can assert one; it supplies the revision and bound arguments of the run's provenance.
     * A definition built by hand has no origin: a revision label would be a claim nothing verified.
     */
    record Portable(PortableScenario definition, Optional<Catalogue.Entry> origin) implements DefinitionSource {
        public Portable {
            Objects.requireNonNull(definition, "definition");
            Objects.requireNonNull(origin, "origin");
            origin.ifPresent(entry -> {
                if (!entry.definition().equals(definition)) throw new IllegalArgumentException("origin is not the entry of this definition");
                Catalogue.verify(entry);
                var registered = Catalogue.instantiate(entry.id(), entry.revision(), entry.arguments());
                if (!DefinitionDigest.of(entry).equals(DefinitionDigest.of(registered)))
                    throw new IllegalArgumentException("entry does not carry the registered digest of " + entry.id() + "@" + entry.revision());
            });
        }
    }

    /** A Java-only definition that carries callbacks; it has no digest and no remote form. */
    record Native<R extends WorkloadObservations>(NativeDefinition<R> definition) implements DefinitionSource {
        public Native { Objects.requireNonNull(definition, "definition"); }
    }
}
