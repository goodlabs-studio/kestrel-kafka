// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * The two portable protocol assertions of the remote scenario definition (D9, Proposed). Each is a truth table over a
 * complete trace; they are never given an incomplete one (the runner learns completeness before it evaluates), and a claim
 * they cannot support is a failure with a reason, never a pass.
 */
class ProtocolAssertionsTest {

    private static final RuleId R1 = new RuleId("r1");

    private static ScenarioEvent request(long seq, int api) {
        return new ScenarioEvent.RequestObserved(
                new EventId("e" + seq), seq, Instant.EPOCH, new RequestId("q" + seq), KafkaApiKey.of(api), (short) 9, 1, List.of(),
                false, Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false, Optional.empty(),
                Optional.empty());
    }

    private static ScenarioEvent applied(long seq, RuleId rule) {
        return new ScenarioEvent.FaultApplied(
                new EventId("e" + seq), seq, Instant.EPOCH, rule, new RequestId("q" + seq), RequestPhase.BEFORE_APPLY, "return-error",
                Optional.of(new EventId("m" + seq)), OptionalLong.empty());
    }

    @Test
    void requestObservedPassesWhenAtLeastThatManyOfTheApiWereObservedAndFailsBelow() {
        RequestObservedAssertion produceOnce = new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 1);
        List<ScenarioEvent> trace = List.of(request(1, 18), request(2, 3), request(3, 0));

        assertThat(produceOnce.evaluate(trace).passed()).isTrue();
        assertThat(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 2).evaluate(trace).passed()).isFalse();
        assertThat(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 2).evaluate(trace).detail())
                .contains("1").contains("2");
    }

    @Test
    void requestObservedWithNoApiCountsEveryRequest() {
        List<ScenarioEvent> trace = List.of(request(1, 18), request(2, 3), request(3, 0));

        assertThat(new RequestObservedAssertion(Optional.empty(), 3).evaluate(trace).passed()).isTrue();
        assertThat(new RequestObservedAssertion(Optional.empty(), 4).evaluate(trace).passed()).isFalse();
    }

    @Test
    void requestObservedOnAnEmptyTraceFailsAndIsNeverAPass() {
        assertThat(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 1).evaluate(List.of()).passed()).isFalse();
    }

    @Test
    void requestObservedRefusesAClaimThatCannotFail() {
        assertThatThrownBy(() -> new RequestObservedAssertion(Optional.empty(), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RequestObservedAssertion(Optional.empty(), -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void faultAppliedCountsOnlyTheNamedRulesFaultsAndHoldsExactly() {
        List<ScenarioEvent> trace = new ArrayList<>(List.of(request(1, 0), applied(2, R1), applied(3, new RuleId("other"))));

        assertThat(new FaultAppliedAssertion(R1, 1).evaluate(trace).passed()).isTrue();
        assertThat(new FaultAppliedAssertion(R1, 0).evaluate(trace).passed()).isFalse();
        assertThat(new FaultAppliedAssertion(R1, 2).evaluate(trace).passed()).isFalse();
        trace.add(applied(4, R1));
        assertThat(new FaultAppliedAssertion(R1, 1).evaluate(trace).passed()).as("a second application is not exactly one").isFalse();
        assertThat(new FaultAppliedAssertion(R1, 2).evaluate(trace).passed()).isTrue();
    }

    @Test
    void faultAppliedZeroIsARealClaimOnACompleteTrace() {
        assertThat(new FaultAppliedAssertion(R1, 0).evaluate(List.of(request(1, 0))).passed()).isTrue();
        assertThat(new FaultAppliedAssertion(R1, 0).evaluate(List.of()).passed()).isTrue();
    }

    @Test
    void faultAppliedRefusesANegativeCount() {
        assertThatThrownBy(() -> new FaultAppliedAssertion(R1, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void namesAreStableAndSayWhatIsClaimed() {
        assertThat(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 1).name()).isEqualTo("request-observed:api-0>=1");
        assertThat(new RequestObservedAssertion(Optional.empty(), 3).name()).isEqualTo("request-observed:any>=3");
        assertThat(new FaultAppliedAssertion(R1, 1).name()).isEqualTo("fault-applied:r1=1");
    }

    @Test
    void eachNeedsTheEventTypeItReadsAndObservation() {
        assertThat(new RequestObservedAssertion(Optional.empty(), 1).requires()).containsExactlyInAnyOrder(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        assertThat(new FaultAppliedAssertion(R1, 1).requires()).containsExactlyInAnyOrder(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
    }
}
