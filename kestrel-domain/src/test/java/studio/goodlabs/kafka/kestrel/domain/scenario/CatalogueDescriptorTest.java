// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** Unbound catalogue metadata: one registration source for discovery, lookup and instantiation. */
class CatalogueDescriptorTest {
    @Test void everyRegisteredRevisionIsDescribedExactlyOnceInDeterministicOrder() {
        var descriptors = Catalogue.descriptors();
        var entries = Catalogue.list();
        assertEquals(entries.size(), descriptors.size());
        assertEquals(descriptors.stream().map(Catalogue.Descriptor::reference).collect(java.util.stream.Collectors.toSet()).size(), descriptors.size(),
                "no reference is listed twice");
        assertEquals(descriptors.stream().sorted(Comparator.comparing((Catalogue.Descriptor d) -> d.reference().id())
                .thenComparing(d -> d.reference().revision())).toList(), descriptors, "sorted by id, then revision");
        assertEquals(descriptors, Catalogue.descriptors(), "a snapshot is deterministic");
        var described = new HashSet<Catalogue.Reference>();
        descriptors.forEach(d -> described.add(d.reference()));
        for (var entry : entries) assertTrue(described.contains(new Catalogue.Reference(entry.id(), entry.revision())), entry.id());
    }

    @Test void aDescriptorCarriesTheDeclaredParametersAndWorkloadFormOfItsRevision() {
        for (var entry : Catalogue.list()) {
            var d = Catalogue.describe(new Catalogue.Reference(entry.id(), entry.revision()));
            assertEquals(entry.description(), d.description(), entry.id());
            assertEquals(entry.parameters(), d.parameters(), entry.id());
            var form = entry.actorWorkload().isPresent() ? Catalogue.WorkloadForm.ACTOR_PLAN : Catalogue.WorkloadForm.EXTERNAL;
            assertEquals(form, d.workloadForm(), entry.id());
        }
        var lost = Catalogue.describe(new Catalogue.Reference(Catalogue.PRODUCE, "11"));
        assertEquals(List.of("topic", "prefix"), lost.parameters().stream().map(Fragment.Parameter::name).toList());
        assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN, lost.workloadForm());
        assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN,
                Catalogue.describe(new Catalogue.Reference(ActorCatalogue.UNAPPLIED_IDEMPOTENT, "5")).workloadForm());
    }

    @Test void anUnknownExactReferenceIsNotFoundAndNeverResolvesToALatestRevision() {
        for (var revision : List.of("latest", "not-registered")) {
            assertThrows(NoSuchElementException.class, () -> Catalogue.describe(new Catalogue.Reference(Catalogue.PRODUCE, revision)), revision);
            assertFalse(Catalogue.contains(Catalogue.PRODUCE, revision));
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, revision, java.util.Map.of()), revision);
        }
        assertThrows(NoSuchElementException.class, () -> Catalogue.describe(new Catalogue.Reference("no.such.recipe", "1")));
        assertThrows(IllegalArgumentException.class, () -> new Catalogue.Reference("", "1"));
        assertThrows(IllegalArgumentException.class, () -> new Catalogue.Reference(Catalogue.PRODUCE, " "));
    }

    @Test void containsIsDerivedFromTheSameRegistrationAsDiscovery() {
        for (var d : Catalogue.descriptors()) assertTrue(Catalogue.contains(d.reference().id(), d.reference().revision()));
        assertFalse(Catalogue.contains(Catalogue.PRODUCE, "not-registered"));
        assertFalse(Catalogue.contains(Catalogue.LEADER, "not-registered"));
        assertFalse(Catalogue.contains("", "1"));
    }

    @Test void aRequiredParameterWithoutADefaultIsRepresentableAndDoesNotNeedBinding() {
        var required = Fragment.Parameter.string("topic", "[a-z]+", Optional.empty());
        var d = new Catalogue.Descriptor(new Catalogue.Reference("x", "1"), "needs a topic", List.of(required), Catalogue.WorkloadForm.NONE, List.of());
        assertTrue(d.parameters().get(0).defaultValue().isEmpty());
    }
}
