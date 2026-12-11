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
 * Something never happened in the whole run (D7-12): no request of {@code api} was observed, or, with an error, no
 * response to a request of {@code api} reported it. This is the one assertion shape that needs a <em>complete</em>
 * trace to be a proof, and it has one: the runner evaluates only on a trace the backend completed, and an
 * incomplete one is an infrastructure error before any assertion runs. It still fails closed on what the events do
 * not say: a response whose errors were not reported, or were cut before the code could be seen, leaves an error
 * unproved absent, so the oracle cannot decide; an error that <em>is</em> shown fails the assertion even in a cut list.
 */
public final class NeverObservedOracle implements EvidenceAssertion {

    private final KafkaApiKey api;
    private final Optional<KafkaErrorCode> error;

    public NeverObservedOracle(KafkaApiKey api, Optional<KafkaErrorCode> error) {
        this.api = Objects.requireNonNull(api, "api");
        this.error = Objects.requireNonNull(error, "error");
    }

    @Override
    public String name() {
        return error.map(code -> "no response to API " + api.value() + " reported error " + code.value())
                .orElse("no request of API " + api.value() + " was observed");
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new java.util.LinkedHashSet<>();
        required.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
        if (error.isPresent()) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_ERRORS));
        }
        return Set.copyOf(required);
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        if (error.isEmpty()) {
            long seen = apis.values().stream().filter(api::equals).count();
            return seen == 0
                    ? AssertionResult.pass(name())
                    : AssertionResult.fail(name(), seen + " request(s) of API " + api.value() + " were observed");
        }
        boolean unknown = false;
        for (ScenarioEvent event : trace) {
            if (event instanceof ScenarioEvent.ResponseWritten response && api.equals(apis.get(response.requestId()))) {
                Boolean carries = ResponseReading.carries(response, error.get());
                if (Boolean.TRUE.equals(carries)) {
                    return AssertionResult.fail(name(), "the response to request " + response.requestId().value() + " reported it");
                }
                unknown |= carries == null;
            }
        }
        if (unknown) {
            throw new AssertionEvidenceException("a response to a request of API " + api.value()
                    + " did not report its errors completely, so the absence of error " + error.get().value() + " is not proved");
        }
        return AssertionResult.pass(name());
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof NeverObservedOracle that && java.util.Objects.equals(api, that.api) && java.util.Objects.equals(error, that.error);
    }

    @Override public int hashCode() { return java.util.Objects.hash(api, error); }
}
