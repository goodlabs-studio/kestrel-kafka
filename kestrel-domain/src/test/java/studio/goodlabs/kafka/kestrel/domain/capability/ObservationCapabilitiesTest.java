// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

class ObservationCapabilitiesTest {

    @Test
    void eachEventTypeHasItsOwnKebabCaseCapability() {
        assertThat(ObservationCapabilities.RULE_ARMED.value()).isEqualTo("observation.event.rule-armed");
        assertThat(ObservationCapabilities.REQUEST_OBSERVED.value()).isEqualTo("observation.event.request-observed");
        assertThat(ObservationCapabilities.RULE_MATCHED.value()).isEqualTo("observation.event.rule-matched");
        assertThat(ObservationCapabilities.FAULT_APPLIED.value()).isEqualTo("observation.event.fault-applied");
        assertThat(ObservationCapabilities.RESPONSE_WRITTEN.value()).isEqualTo("observation.event.response-written");
        assertThat(ObservationCapabilities.CONNECTION_CLOSED.value()).isEqualTo("observation.event.connection-closed");
        assertThat(ObservationCapabilities.REQUEST_HOLD_RESOLVED.value())
                .isEqualTo("observation.event.request-hold-resolved");
        assertThat(ObservationCapabilities.RESPONSE_WITHHELD.value()).isEqualTo("observation.event.response-withheld");
        assertThat(ObservationCapabilities.RESPONSE_RELEASED.value()).isEqualTo("observation.event.response-released");
    }

    @Test
    void everyEventTypeHasACapabilityConstant() throws ReflectiveOperationException {
        // A new event type must come with its capability, so a backend can decline to advertise it.
        Set<String> expected = new HashSet<>();
        for (Class<?> type : ScenarioEvent.class.getPermittedSubclasses()) {
            expected.add("observation.event." + type.getSimpleName().replaceAll("([a-z0-9])([A-Z])", "$1-$2").toLowerCase(Locale.ROOT));
        }
        Set<String> declared = new HashSet<>();
        for (java.lang.reflect.Field field : ObservationCapabilities.class.getFields()) {
            String id = ((CapabilityId) field.get(null)).value();
            if (id.startsWith("observation.event.")) {
                declared.add(id);
            }
        }

        assertThat(declared).isEqualTo(expected);
    }

    @Test
    void typedFieldsAreCapabilitiesOfTheirOwn() {
        assertThat(ObservationCapabilities.PRODUCER_IDENTITY.value())
                .isEqualTo("observation.field.request-observed.producer-identity");
    }
}
