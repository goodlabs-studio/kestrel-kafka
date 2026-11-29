// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

class ObservationTypesTest {

    @Test
    void anAcknowledgedRuleWithoutObservationHasNoCursor() {
        assertThat(ArmedRule.acknowledged(new RuleId("r1")).replayCursor()).isEmpty();
    }

    @Test
    void aCursorIdentifiesARecordedEventSoItStartsAtOne() {
        assertThat(new ArmedRule(new RuleId("r1"), OptionalLong.of(1)).replayCursor()).hasValue(1);
        assertThatThrownBy(() -> new ArmedRule(new RuleId("r1"), OptionalLong.of(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void positionsAreStrictSequencesFromOneOrLive() {
        assertThat(ReplayPosition.startOfSession()).isEqualTo(ReplayPosition.from(1));
        assertThat(ReplayPosition.live()).isInstanceOf(ReplayPosition.Live.class);
        assertThatThrownBy(() -> ReplayPosition.from(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void observationLostNamesWhatWasNeededAndWhatIsLeft() {
        BackendError.ObservationLost lost = new BackendError.ObservationLost(3, 17);

        assertThat(lost.requested()).isEqualTo(3);
        assertThat(lost.oldestRetained()).isEqualTo(17);
        assertThat(lost).isNotInstanceOf(BackendError.CapabilityMissing.class);
    }
}
