// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import org.junit.jupiter.api.Tag;

/**
 * Java and remote report one digest for one definition (#525, O3): the digest the Java engine puts in a run's provenance and the one
 * the host puts in the provenance of the run it creates are computed by the same codec, and this proves it over every registered
 * catalogue revision, through the host's own admission of the definition a remote client sends.
 */
@Tag("slice:S2")
class DefinitionDigestParityTest {

    @Test
    void everyCatalogueRevisionHasTheSameDigestInJavaAndOnTheRemotePath() {
        List<String> differing = new ArrayList<>();
        for (Catalogue.Entry entry : Catalogue.list()) {
            String java = DefinitionDigest.of(entry).orElseThrow(() -> new AssertionError("no Java digest for " + entry.id() + "@" + entry.revision()));
            String remote = RemoteScenarios.toPlan(DefinitionEncoder.definition(entry), true).provenance().getDigest();
            if (!java.equals(remote)) {
                differing.add(entry.id() + "@" + entry.revision() + ": java " + java + ", remote " + remote);
            }
        }
        assertThat(differing).isEmpty();
    }

    @Test
    void everyAuthoredDefinitionHasTheSameDigestInJavaAndOnTheRemotePath() {
        List<String> differing = new ArrayList<>();
        for (Catalogue.Entry entry : Catalogue.list()) {
            var definition = entry.definition();
            String java = DefinitionDigest.of(definition).orElseThrow(() -> new AssertionError("no Java digest for " + entry.id()));
            String remote = RemoteScenarios.toPlan(DefinitionEncoder.authored(definition), true).provenance().getDigest();
            if (!java.equals(remote)) {
                differing.add(entry.id() + "@" + entry.revision() + ": java " + java + ", remote " + remote);
            }
        }
        assertThat(differing).isEmpty();
    }

    @Test
    void theDigestIsTheSameInEveryJvmStateAndIsOfTheDefinitionNotOfTheInstance() {
        for (Catalogue.Entry entry : Catalogue.list()) {
            var again = Catalogue.instantiate(entry.id(), entry.revision(), entry.arguments());
            assertThat(DefinitionDigest.of(again)).as(entry.id() + "@" + entry.revision()).isEqualTo(DefinitionDigest.of(entry));
        }
    }

    @Test
    void aCatalogueEntryAndItsAnonymousDefinitionAreDifferentIdentities() {
        Catalogue.Entry entry = Catalogue.list().get(0);

        assertThat(DefinitionDigest.of(entry)).isNotEqualTo(DefinitionDigest.of(entry.definition()));
    }
}
