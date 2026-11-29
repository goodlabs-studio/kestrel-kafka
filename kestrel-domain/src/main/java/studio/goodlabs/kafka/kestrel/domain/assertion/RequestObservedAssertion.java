// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * At least {@code atLeast} requests were observed, of {@code api} when it is present and of any API when it is empty. A
 * portable, declarative protocol assertion (the remote scenario definition of D9 carries it as data). A claim that cannot
 * fail ({@code atLeast} below 1) is refused at construction. It counts {@code RequestObserved} events, so, being a lower
 * bound, an incomplete trace could only make it fail, never pass wrongly; the runner still evaluates it only on a trace the
 * backend completed.
 */
public record RequestObservedAssertion(Optional<KafkaApiKey> api, int atLeast) implements ProtocolAssertion {

    public RequestObservedAssertion {
        Objects.requireNonNull(api, "api");
        if (atLeast < 1) {
            throw new IllegalArgumentException("an assertion that at least " + atLeast + " request(s) were observed cannot fail");
        }
    }

    @Override
    public String name() {
        return "request-observed:" + api.map(key -> "api-" + key.value()).orElse("any") + ">=" + atLeast;
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        return Set.of(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
    }

    @Override
    public AssertionResult evaluate(List<ScenarioEvent> trace) {
        long observed = trace.stream()
                .filter(event -> event instanceof ScenarioEvent.RequestObserved request && api.map(request.api()::equals).orElse(true))
                .count();
        if (observed >= atLeast) {
            return AssertionResult.pass(name());
        }
        return AssertionResult.fail(name(), "observed " + observed + " request(s) of " + api.map(key -> "api " + key.value()).orElse("any API")
                + ", fewer than the " + atLeast + " required");
    }
}
