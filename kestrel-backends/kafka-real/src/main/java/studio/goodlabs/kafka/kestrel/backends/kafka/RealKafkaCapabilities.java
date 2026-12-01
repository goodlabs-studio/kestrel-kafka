// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * What the real Kafka backend advertises (ADR-0021): only what a registered contract proves against real Apache Kafka
 * (HonestyCheck). Everything else is refused before it has any effect.
 *
 * <p>The phase cells follow the interposer's two interception points: a request read and not yet forwarded is
 * {@code BEFORE_APPLY}; the broker's genuine response read and not yet written is {@code BEFORE_SEND}. There is no
 * {@code AFTER_APPLY_BEFORE_RESPONSE} cell: the interposer has no point between the broker finishing and writing, and
 * a cell is never advertised for the nearest mechanism (ADR-0021).
 */
final class RealKafkaCapabilities {

    static final BackendCapabilities ADVERTISED = new BackendCapabilities(Set.of(
            CoreCapabilities.FAULT_ARMING,
            CoreCapabilities.OBSERVATION,
            CoreCapabilities.STATE_INSPECTION,
            StateQuery.capabilityOf("partition-offsets"),
            StateQuery.capabilityOf("log"),
            id("fault.observe.api-0"),
            // A response made by the interposer, never by the broker: the id carries the origin (ADR-0015 section 5).
            id("fault.before-apply.error.api-0.code-7"),
            id("fault.before-apply.disconnect.api-0"),
            id("fault.before-apply.reset.api-0"),
            id("fault.before-send.withhold.api-0.signal"),
            id("fault.before-send.withhold.api-0.bound"),
            ObservationCapabilities.RULE_ARMED,
            ObservationCapabilities.REQUEST_OBSERVED,
            ObservationCapabilities.RULE_MATCHED,
            ObservationCapabilities.FAULT_APPLIED,
            ObservationCapabilities.RESPONSE_WRITTEN,
            ObservationCapabilities.CONNECTION_CLOSED,
            ObservationCapabilities.RESPONSE_WITHHELD,
            ObservationCapabilities.RESPONSE_RELEASED,
            ObservationCapabilities.PRODUCER_IDENTITY,
            ObservationCapabilities.PRODUCE_ACKS,
            ObservationCapabilities.REQUEST_CONNECTION,
            ObservationCapabilities.RESPONSE_CONNECTION,
            ObservationCapabilities.CONNECTION_CLOSED_CONNECTION,
            ObservationCapabilities.RULE_ARMING,
            ObservationCapabilities.REQUEST_BYTES,
            ObservationCapabilities.RESPONSE_BYTES));

    private static CapabilityId id(String value) {
        return new CapabilityId(value);
    }

    private RealKafkaCapabilities() {}
}
