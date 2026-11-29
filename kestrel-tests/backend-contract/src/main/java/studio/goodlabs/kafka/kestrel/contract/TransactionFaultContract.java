// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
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
 * Proves the faults a backend advertises on the four transaction APIs a transactional producer calls (D3-09, D3-10,
 * D3-11, D3-12): AddPartitionsToTxn (24), AddOffsetsToTxn (25), EndTxn (26) and TxnOffsetCommit (28),
 * {@code fault.before-apply.error.api-N.code-C}. With a transaction from {@link TransactionTraffic}, made by an
 * unmodified transactional producer:
 *
 * <ul>
 *   <li>Given a rule that fails the first request of the API with error E, when a transaction that needs it runs, then
 *       a retriable E is retried by the client and the transaction commits, and a fatal E is what the client was told;
 *       the rule fires once, is matched once on that request and nowhere else, and the next transaction is untouched;
 *   <li>a rule whose occurrence is never reached is never matched and applies nothing.
 * </ul>
 *
 * <p>This is a claim about the request and the client's reaction to it, never about the transaction's effect: nothing is
 * applied by a faulted request, and the visibility of records is a separate witness. A cell the backend does not
 * advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the ids it lacks.
 */
public interface TransactionFaultContract extends ObservationFixture {

    /** The transaction APIs, and which of them the transaction needs the group offsets for. */
    Set<Integer> TXN_APIS = Set.of(24, 25, 26, 28);

    /** The errors a transactional Kafka client retries by itself, per API: it asks again (after a coordinator lookup). */
    Map<Integer, Set<Integer>> TXN_RETRIED = Map.of(
            24, Set.of(15, 51), 25, Set.of(15, 51), 26, Set.of(15, 51), 28, Set.of(15));

    /**
     * What the Java client reports for a code it folds into another: it treats INVALID_PRODUCER_EPOCH (47) as the producer having been
     * fenced, so a producer told 47 reports PRODUCER_FENCED (90). The cell is proven by that effect, the rule still fires once.
     */
    Map<Integer, Integer> TXN_REPORTED_AS = Map.of(47, 90);

    Pattern TXN_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-(24|25|26|28)\\.code-(neg)?(\\d+)");

    /** How a backend's test class drives a transaction: an unmodified transactional producer. */
    interface TransactionTraffic {

        long lastRecordedSequence(ClusterSession session);

        /**
         * A new transactional producer initialises, begins a transaction, sends one record to {@code contract-topic} and,
         * when {@code withOffsets}, commits a consumed offset of a group through the transaction, then commits. A retriable
         * error is retried by the client; a fatal one is what it was told.
         */
        Transacted transact(ClusterSession session, boolean withOffsets);
    }

    /** What the client was told: the transaction committed, or the Kafka error it surfaced. */
    record Transacted(boolean committed, OptionalInt errorCode) {
        public static Transacted done() {
            return new Transacted(true, OptionalInt.empty());
        }

        public static Transacted error(int code) {
            return new Transacted(false, OptionalInt.of(code));
        }
    }

    default Optional<TransactionTraffic> transactionTraffic() {
        return Optional.empty();
    }

    static boolean isTransactionId(CapabilityId capability) {
        return TXN_ERROR.matcher(capability.value()).matches();
    }

    private TransactionTraffic requireTransactionTraffic() {
        return transactionTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a transaction fault but its test class supplies no TransactionTraffic to prove it"));
    }

    /** The advertised {api, code} pairs, in a fixed order. */
    private List<int[]> transactionCells() {
        List<int[]> cells = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = TXN_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        cells.add(new int[] {
                            Integer.parseInt(m.group(2)), (m.group(3) == null ? 1 : -1) * Integer.parseInt(m.group(4))
                        });
                    }
                });
        return cells;
    }

    private static boolean needsOffsets(int api) {
        return api == 25 || api == 28;
    }

    private static FaultRule failing(String id, int api, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                new RequestSelector(KafkaApiKey.of(api), Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(nth, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(TransactionTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheFirstTransactionRequestAndTheRuleFiresOnce() {
        List<int[]> cells = transactionCells();
        Assumptions.assumeFalse(cells.isEmpty(), "no transaction API error is advertised");
        requireObservation();
        requireArming();
        TransactionTraffic traffic = requireTransactionTraffic();

        for (int[] cell : cells) {
            int api = cell[0];
            int code = cell[1];
            String id = "fault.before-apply.error.api-" + api + ".code-" + code;
            FaultRule rule = failing("txn-" + api + "-" + code, api, 1, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability", id).contains(id);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                Transacted first = traffic.transact(session, needsOffsets(api));
                if (TXN_RETRIED.get(api).contains(code)) {
                    assertThat(first.committed()).as("%s: the client retries a retriable error and commits (%s)", id, first).isTrue();
                } else {
                    assertThat(first.errorCode()).as("%s: what the client was told", id).hasValue(TXN_REPORTED_AS.getOrDefault(code, code));
                }

                List<ScenarioEvent> trace = settled(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                ScenarioEvent.FaultApplied fault = applied.get(0);
                assertThat(fault.ruleId()).isEqualTo(rule.id());
                assertThat(fault.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: matched once, on the request it was applied to", id)
                        .filteredOn(e -> e instanceof ScenarioEvent.RuleMatched)
                        .hasSize(1)
                        .allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(fault.requestId()));
                assertThat(trace)
                        .as("%s: the faulted request is a request of API %d", id, api)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KafkaApiKey.of(api)));
                ObservationAsserts.assertCausalityOfWindow(session, trace);

                assertThat(traffic.transact(session, needsOffsets(api)).committed())
                        .as("%s: the rule fired once, so the next transaction commits", id).isTrue();
            }
        }
    }

    @Test
    default void aTransactionRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<int[]> cells = transactionCells();
        Assumptions.assumeFalse(cells.isEmpty(), "no transaction API error is advertised");
        requireObservation();
        requireArming();
        TransactionTraffic traffic = requireTransactionTraffic();
        int api = cells.get(0)[0];
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, failing("never", api, 1000, cells.get(0)[1], RequestPhase.BEFORE_APPLY));

            assertThat(traffic.transact(session, needsOffsets(api)).committed()).isTrue();
            settled(traffic, session, probe);

            assertThat(settled(traffic, session, probe))
                    .as("the 1000th request never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnTheTransactionApisIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the request was applied",
                failing("after", 26, 1, 51, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves",
                failing("unproven", 26, 1, 4242, RequestPhase.BEFORE_APPLY));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            cells.forEach((what, rule) -> {
                Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(rule));
                missing.removeAll(have);
                if (missing.isEmpty()) {
                    return;
                }
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", what)
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("it names exactly what the backend lacks").isEqualTo(missing));
            });
        }
    }
}
