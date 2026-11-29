// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * Required of a backend that advertises {@code fault.match.api-N.pending} (ADR-0005 and ADR-0015 amendment of #56, ORKA F-FETCH-1): a
 * rule armed while a long-poll request is parked at the broker may ask to act on it, and then the broker's answer to <em>that very
 * request</em> is the rule's, with the other rules' semantics unchanged. A cell is advertised for the APIs this contract drives (Fetch).
 *
 * <ul>
 *   <li>Given a Fetch written by hand that is parked (observed, not answered), and two rules armed after it arrived, one that asks for
 *       the pending request (an error) and one that does not (another error, armed first), when data arrives and the broker completes
 *       the Fetch, then the answer carries the error of the rule that asked, read exactly as encoded and with no records, and the
 *       other rule did not act on it;
 *   <li>the trace shows that request observed once (not again when it woke), the rule matched and applied to it at {@code BEFORE_APPLY},
 *       and the response recorded for it attributed to the fault;
 *   <li>the rule that did not ask acts on the next Fetch that arrives, and the one after that is genuine and reads the record.
 * </ul>
 */
public interface PendingRequestContract extends ObservationFixture {

    String TOPIC = "contract-topic";

    Pattern PENDING = Pattern.compile("fault\\.match\\.api-(\\d+)\\.pending");

    /** Whether {@code capability} is a pending-request predicate cell. */
    static boolean isPendingMatchId(CapabilityId capability) {
        return PENDING.matcher(capability.value()).matches();
    }

    /** What a long-poll Fetch of {@code contract-topic}-0 from offset 0 was answered with, read as encoded. */
    record FetchAnswer(int topLevelCode, int partitionCode, int records) {}

    /** A Fetch that was sent and is awaiting its answer. */
    interface PendingFetch {

        /** The answer, waiting up to {@code timeout}. */
        FetchAnswer await(Duration timeout);
    }

    /** How a backend's test class sends the requests this contract needs, written by hand on the wire. */
    interface PendingTraffic {

        /** ONE Fetch of {@code contract-topic}-0 from offset 0 that waits for data (at least one byte, up to ten seconds), sent now; its answer is awaited later. */
        PendingFetch startFetch(ClusterSession session);

        /** One record produced to {@code contract-topic}-0, so that data arrives for a parked Fetch. */
        void produceOne(ClusterSession session);
    }

    default Optional<PendingTraffic> pendingTraffic() {
        return Optional.empty();
    }

    @Test
    default void aRuleArmedWhileARequestIsParkedActsOnItWhenItCompletesOnlyIfItAsksTo() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(PendingRequestContract::isPendingMatchId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no pending-request predicate is advertised");
        requireObservation();
        requireArming();
        PendingTraffic traffic = pendingTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a pending-request predicate but its test class supplies no PendingTraffic to prove it"));
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));

        for (CapabilityId capability : advertised) {
            Matcher cell = PENDING.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            assertThat(cell.group(1)).as("%s: this contract has traffic for Fetch", id).isEqualTo("1");
            KafkaApiKey fetch = new KafkaApiKey((short) 1);
            RequestSelector once = new RequestSelector(fetch, Optional.empty(), Optional.empty(), Optional.empty(),
                    new Occurrence(1, OccurrenceScope.CLUSTER));
            FaultRule notAsking = new FaultRule(new RuleId("not-asking"), once, RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(KafkaErrorCode.of(71)));
            FaultRule asking = new FaultRule(new RuleId("asking"), once.includingPending(), RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(KafkaErrorCode.of(70)));
            assertThat(FaultCapabilities.required(asking)).as("the rule built for %s needs that capability", id).contains(capability);
            try (ClusterSession session = createBackend().start(spec)) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
                PendingFetch parked = traffic.startFetch(session);
                ScenarioEvent.RequestObserved fetchObserved = awaitObservedFetch(probe, id);

                // Both rules are armed after the Fetch arrived.
                session.faults().arm(notAsking);
                session.faults().arm(asking);
                traffic.produceOne(session);

                FetchAnswer first = parked.await(Duration.ofSeconds(20));
                assertThat(first.topLevelCode()).as("%s: the parked Fetch is answered with the error of the rule that asked", id).isEqualTo(70);
                assertThat(first.records()).as("%s: and carries no records", id).isZero();

                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.ruleId()).as("%s: the rule that asked is the one that acted", id).isEqualTo(asking.id());
                assertThat(applied.requestId()).as("%s: on the parked request itself", id).isEqualTo(fetchObserved.requestId());
                assertThat(applied.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(probe.events().stream()
                                .filter(e -> e instanceof ScenarioEvent.RuleMatched m && m.ruleId().equals(notAsking.id()))
                                .count())
                        .as("%s: a rule that did not ask never matched the parked request", id).isZero();
                assertThat(probe.events().stream()
                                .filter(e -> e instanceof ScenarioEvent.RequestObserved o && o.requestId().equals(fetchObserved.requestId()))
                                .count())
                        .as("%s: the parked request is observed once, not again when it completes", id).isEqualTo(1);
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    ScenarioEvent.ResponseWritten written = probe.awaitFirst(
                                    ScenarioEvent.ResponseWritten.class,
                                    w -> w.requestId().equals(fetchObserved.requestId()),
                                    observationTimeout())
                            .orElseThrow(() -> new AssertionError(id + ": the faulted request has no recorded response"));
                    assertThat(written.causedBy()).as("%s: attributed to the fault", id).contains(applied.eventId());
                }
                ObservationAsserts.assertCausalityOfWindow(session, probe.events());

                // The rule that did not ask acts on the Fetch that arrives after it; the next one is the cluster's own.
                assertThat(traffic.startFetch(session).await(Duration.ofSeconds(20)).topLevelCode())
                        .as("%s: a rule that did not ask acts on a request that arrives after it", id).isEqualTo(71);
                FetchAnswer genuine = traffic.startFetch(session).await(Duration.ofSeconds(20));
                assertThat(genuine.topLevelCode()).as("%s: then the answer is genuine", id).isZero();
                assertThat(genuine.records()).as("%s: and reads the record", id).isPositive();

                // Exactly one answer for the parked request, the fault's: never the data as well, whenever the broker would have written it.
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.events().stream()
                                    .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(fetchObserved.requestId()))
                                    .count())
                            .as("%s: exactly one response is recorded for the parked request (the fault's, not the data as well)", id)
                            .isEqualTo(1);
                    assertThat(probe.events().stream()
                                    .filter(e -> e instanceof ScenarioEvent.FaultApplied f && f.requestId().equals(fetchObserved.requestId()))
                                    .count())
                            .as("%s: exactly one fault is applied to the parked request", id).isEqualTo(1);
                }
            }
        }
    }

    private static ScenarioEvent.RequestObserved awaitObservedFetch(ObservationProbe probe, String id) {
        assertThat(probe.awaitMatching(
                        events -> events.stream().anyMatch(e -> e instanceof ScenarioEvent.RequestObserved o && o.api().value() == 1),
                        Duration.ofSeconds(20)))
                .as("%s: the Fetch is observed", id).isTrue();
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved o && o.api().value() == 1)
                .map(e -> (ScenarioEvent.RequestObserved) e)
                .findFirst()
                .orElseThrow();
    }
}
