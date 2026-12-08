// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/** ADR-0006 section 5: mechanism and origin are optional typed facts; absent means not reported, and origin needs an injection. */
class FaultAppliedTypedFieldsTest {
    private static ScenarioEvent.FaultApplied event(Optional<ScenarioEvent.FaultApplied.Mechanism> mechanism,
            Optional<ScenarioEvent.FaultApplied.ErrorOrigin> origin) {
        return new ScenarioEvent.FaultApplied(new EventId("e2"), 2, Instant.EPOCH, new RuleId("r"), new RequestId("q"),
                RequestPhase.BEFORE_APPLY, "return-error", Optional.of(new EventId("e1")), OptionalLong.empty(), mechanism, origin);
    }

    @Test void existingConstructorsReportNeitherFieldSoAbsenceIsNotADefault() {
        var legacy = new ScenarioEvent.FaultApplied(new EventId("e2"), 2, Instant.EPOCH, new RuleId("r"), new RequestId("q"),
                RequestPhase.BEFORE_APPLY, "return-error", Optional.of(new EventId("e1")));
        assertThat(legacy.mechanism()).isEmpty();
        assertThat(legacy.errorOrigin()).isEmpty();
    }

    @Test void anOriginIsReportedOnlyForAReportedResponseInjection() {
        var injection = Optional.of(ScenarioEvent.FaultApplied.Mechanism.RESPONSE_INJECTION);
        assertThat(event(injection, Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.SYNTHETIC)).errorOrigin()).isPresent();
        assertThat(event(injection, Optional.empty()).errorOrigin()).as("injection with unknown origin stays unknown").isEmpty();
        assertThatThrownBy(() -> event(Optional.empty(), Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.BROKER)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> event(Optional.of(ScenarioEvent.FaultApplied.Mechanism.TRANSPORT_INTERFERENCE),
                Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.SYNTHETIC))).isInstanceOf(IllegalArgumentException.class);
    }
}
