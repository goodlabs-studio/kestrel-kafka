// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * There is one canonical digest per definition (#525, S22): it does not depend on the order a message was built in or on a
 * serialisation round trip, and no two registered revisions share one. The golden baseline pins the value of every registered
 * revision; these cases state the properties on their own.
 */
class CanonicalDigestTest {

    private static List<RemoteProto.ScenarioDefinition> registered() {
        return Catalogue.list().stream().map(DefinitionEncoder::definition).toList();
    }

    @Test void theDigestIsTheSameAfterASerialisationRoundTripAndWhenComputedAgain() throws Exception {
        for (var definition : registered()) {
            var again = RemoteProto.ScenarioDefinition.parseFrom(definition.toByteArray());
            assertThat(DefinitionDigests.ofDefinition(again)).as(definition.getName()).isEqualTo(DefinitionDigests.ofDefinition(definition));
        }
    }

    @Test void everyRegisteredRevisionHasItsOwnDigest() {
        Set<String> digests = new HashSet<>();
        for (var definition : registered()) {
            assertThat(digests.add(DefinitionDigests.ofDefinition(definition))).as(definition.getName() + " " + definition.getRevision()).isTrue();
        }
    }
}
