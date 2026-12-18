// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The requests of the declared APIs were observed in this order (D7-10), not necessarily next to each other: the
 * order is a subsequence of the requests the backend observed. It is an assertion about the <em>observation order</em>
 * (the backend's sequence), which is not processing order and not causality (ADR-0006), and it is named for what it
 * checks. The same API may appear more than once and each occurrence needs its own request.
 */
public final class ObservedOrderOracle implements EvidenceAssertion {

    private final List<KafkaApiKey> order;

    public ObservedOrderOracle(List<KafkaApiKey> order) {
        this.order = List.copyOf(Objects.requireNonNull(order, "order"));
        if (this.order.isEmpty()) {
            throw new IllegalArgumentException("an observed order names at least one API");
        }
    }

    @Override
    public String name() {
        return "the requests of APIs " + order.stream().map(a -> String.valueOf(a.value())).toList() + " were in this observed order";
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        int next = 0;
        for (ScenarioEvent event : evidence.trace()) {
            if (next < order.size() && event instanceof ScenarioEvent.RequestObserved request && request.api().equals(order.get(next))) {
                next++;
            }
        }
        return next == order.size()
                ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), "only the first " + next + " of " + order.size() + " were observed in that order");
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof ObservedOrderOracle that && java.util.Objects.equals(order, that.order);
    }

    @Override public int hashCode() { return java.util.Objects.hash(order); }
}
