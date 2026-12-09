// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProtocolProbePair;

/** The probe sends the declared tag and only the cells it can build faithfully are admitted. */
class ProtocolProbeTest {
    private static final UnknownBodyTag TAG = new UnknownBodyTag(65000, "unknown-extension".getBytes(StandardCharsets.UTF_8));

    private static ProtocolProbePair cell(int api, int version, ProbeRoute route) {
        return new ProtocolProbePair("probe", api, version, route, "plain", "tagged", TAG, 1000);
    }

    @Test void theTwoBuiltCellsAreAdmitted() {
        assertThat(ProtocolProbe.problem(cell(0, 9, ProbeRoute.LEADER))).isEmpty();
        assertThat(ProtocolProbe.problem(cell(0, 12, ProbeRoute.LEADER))).isEmpty();
        assertThat(ProtocolProbe.problem(cell(18, 3, ProbeRoute.CONNECTION_LOCAL))).isEmpty();
    }

    @Test void everyOtherCellIsRefusedWithItsApiVersionAndRoute() {
        for (var other : new ProtocolProbePair[] {cell(0, 8, ProbeRoute.LEADER), cell(0, 13, ProbeRoute.LEADER), cell(0, 9, ProbeRoute.ANY_BROKER),
                cell(18, 2, ProbeRoute.CONNECTION_LOCAL), cell(18, 3, ProbeRoute.ANY_BROKER), cell(3, 12, ProbeRoute.ANY_BROKER), cell(8, 8, ProbeRoute.GROUP_COORDINATOR)}) {
            assertThat(ProtocolProbe.problem(other)).as(other.toString()).hasValueSatisfying(r -> assertThat(r)
                    .contains("API " + other.api() + " v" + other.version()).contains(other.route().name()));
        }
    }

    @Test void theTagIsOnTheWireAndChangesTheSerializedBody() {
        var plain = ProtocolProbe.apiVersions(3, null);
        var tagged = ProtocolProbe.apiVersions(3, TAG);
        assertThat(ProtocolProbe.digest(plain)).isNotEqualTo(ProtocolProbe.digest(tagged));
        var bytes = new byte[tagged.serialize().remaining()];
        tagged.serialize().get(bytes);
        assertThat(new String(bytes, StandardCharsets.ISO_8859_1)).contains("unknown-extension");
        var plainBytes = new byte[plain.serialize().remaining()];
        plain.serialize().get(plainBytes);
        assertThat(new String(plainBytes, StandardCharsets.ISO_8859_1)).doesNotContain("unknown-extension");
    }

    @Test void aTaggedProduceDiffersFromThePlainOneOnlyByTheTag() {
        var plain = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, null);
        var tagged = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, TAG);
        assertThat(ProtocolProbe.digest(plain)).isNotEqualTo(ProtocolProbe.digest(tagged));
        var untagged = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, null);
        assertThat(ProtocolProbe.digest(untagged)).isEqualTo(ProtocolProbe.digest(plain));
    }
}
