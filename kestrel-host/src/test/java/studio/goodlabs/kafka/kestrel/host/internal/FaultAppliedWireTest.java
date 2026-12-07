// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/** The remote event carries the typed fields exactly when the backend reported them; absent stays absent. */
class FaultAppliedWireTest {
    private static ScenarioEvent.FaultApplied event(Optional<ScenarioEvent.FaultApplied.Mechanism> m, Optional<ScenarioEvent.FaultApplied.ErrorOrigin> o) {
        return new ScenarioEvent.FaultApplied(new EventId("e2"), 2, Instant.EPOCH, new RuleId("r"), new RequestId("q"),
                RequestPhase.BEFORE_APPLY, "return-error", Optional.of(new EventId("e1")), OptionalLong.empty(), m, o);
    }

    @Test void reportedFieldsCrossTheWireAndAbsentOnesDoNot() {
        var reported = RemoteEvents.toWire(event(Optional.of(ScenarioEvent.FaultApplied.Mechanism.RESPONSE_INJECTION),
                Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.SYNTHETIC))).getFaultApplied();
        assertThat(reported.hasMechanism()).isTrue();
        assertThat(reported.getMechanism().name()).isEqualTo("FAULT_MECHANISM_RESPONSE_INJECTION");
        assertThat(reported.getErrorOrigin().name()).isEqualTo("FAULT_ERROR_ORIGIN_SYNTHETIC");

        var transport = RemoteEvents.toWire(event(Optional.of(ScenarioEvent.FaultApplied.Mechanism.TRANSPORT_INTERFERENCE), Optional.empty())).getFaultApplied();
        assertThat(transport.hasMechanism()).isTrue();
        assertThat(transport.hasErrorOrigin()).isFalse();

        var absent = RemoteEvents.toWire(event(Optional.empty(), Optional.empty())).getFaultApplied();
        assertThat(absent.hasMechanism()).as("not reported is never a default").isFalse();
        assertThat(absent.hasErrorOrigin()).isFalse();
    }
}
