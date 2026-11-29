// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * How many requests, or responses, of an API the complete trace holds (D7-10), compared exactly, at least or at most. "At
 * most" and "exactly" are claims about the whole run, which only a complete trace supports, and the runner evaluates only
 * on one. A response is counted for the API of the request it answers; one that answers a request the trace never observed
 * cannot be attributed to an API, so a response count cannot be decided and the oracle says so rather than guess.
 */
public final class CountOracle implements EvidenceAssertion {

    /** What is counted. */
    public enum Target {
        REQUESTS,
        RESPONSES
    }

    private final KafkaApiKey api;
    private final Target target;
    private final Comparison comparison;
    private final long expected;

    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected) {
        this.api = Objects.requireNonNull(api, "api");
        this.target = Objects.requireNonNull(target, "target");
        this.comparison = Objects.requireNonNull(comparison, "comparison");
        if (expected < 0) {
            throw new IllegalArgumentException("a count is not negative: " + expected);
        }
        this.expected = expected;
    }

    @Override
    public String name() {
        return (target == Target.REQUESTS ? "request" : "response") + " count of API " + api.value() + " is " + comparison.words() + " " + expected;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>();
        required.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
        required.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        if (target == Target.RESPONSES) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
        }
        return Set.copyOf(required);
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        long count = 0;
        if (target == Target.REQUESTS) {
            count = apis.values().stream().filter(api::equals).count();
        } else {
            Set<RequestId> unknown = new HashSet<>();
            for (ScenarioEvent event : trace) {
                if (event instanceof ScenarioEvent.ResponseWritten response) {
                    KafkaApiKey of = apis.get(response.requestId());
                    if (of == null) {
                        unknown.add(response.requestId());
                    } else if (of.equals(api)) {
                        count++;
                    }
                }
            }
            if (!unknown.isEmpty()) {
                throw new AssertionEvidenceException("a response answers request " + unknown.iterator().next().value()
                        + ", which the trace never observed, so it cannot be attributed to an API and the count is not decided");
            }
        }
        return comparison.holds(count, expected)
                ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), "the trace holds " + count + ", not " + comparison.words() + " " + expected);
    }
}
