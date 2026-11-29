// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The ambiguous commit (D3-14). Required of a backend that advertises
 * {@code fault.after-apply-before-response.disconnect.api-26} or the reset cell: the acknowledgment of an
 * {@code EndTxn} is lost after the transaction ended, so the client does not know whether its commit happened. What the
 * contract proves is what makes recovery possible and checkable:
 *
 * <ol>
 *   <li>the commit <em>was applied</em>: the partition's last stable offset reached its end and the transaction no
 *       longer pins it, whatever the client was told;
 *   <li>a reader at read_committed sees the transaction's records exactly once, never twice and never none, so a
 *       client that recovers by reading (or by retrying the commit, which must not duplicate) ends in the one state;
 *   <li>the backend says what it did: the fault is recorded at its phase for that EndTxn, the close is the fault's and
 *       no response is recorded as written for that request;
 *   <li>the loss is one acknowledgment, not the cluster: the rule fires once and a later transaction commits as usual.
 * </ol>
 *
 * <p>What the client is told is reported and not asserted: a client may retry the commit and be acknowledged, or
 * surface an error, and both are an ambiguous commit that the witness resolves.
 */
public interface TransactionAmbiguityContract extends TransactionVisibilityContract, ObservationFixture {

    Pattern END_TXN_AFTER_APPLY = Pattern.compile("fault\\.after-apply-before-response\\.(disconnect|reset)\\.api-26");

    /** Whether {@code capability} is the loss of an EndTxn's acknowledgment after it was applied. */
    static boolean isEndTxnAfterApplyId(CapabilityId capability) {
        return END_TXN_AFTER_APPLY.matcher(capability.value()).matches();
    }

    private static FaultRule endTxnRule(CapabilityId capability) {
        boolean reset = capability.value().contains(".reset.");
        return new FaultRule(
                new RuleId("ambiguous-" + capability.value()),
                new RequestSelector(KafkaApiKey.of(26), Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                reset ? new RuleAction.ResetConnection() : new RuleAction.DisconnectConnection());
    }

    private static StateValue.PartitionOffset offsets(ClusterSession session) {
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return ((StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value()).offsets().get(PARTITION);
    }

    @Test
    default void aLostCommitAcknowledgmentLeavesAnAppliedCommitThatTheWitnessShowsAndNeverADuplicate() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(TransactionAmbiguityContract::isEndTxnAfterApplyId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no after-apply fault on EndTxn is advertised");
        requireObservation();
        requireArming();
        TransactionVisibilityTraffic traffic = transactionVisibilityTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a fault on EndTxn but its test class supplies no TransactionVisibilityTraffic to prove it"));
        assertThat(createBackend().capabilities().supported())
                .as("the commit is witnessed through the last stable offset and the isolation levels")
                .contains(TransactionVisibilityContract.LAST_STABLE_OFFSET, TransactionVisibilityContract.ISOLATION,
                        CoreCapabilities.STATE_INSPECTION);

        for (CapabilityId capability : advertised) {
            String id = capability.value();
            FaultRule rule = endTxnRule(capability);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                long cursor = session.faults().arm(rule).replayCursor().getAsLong();
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));

                try (OpenTransaction transaction = traffic.begin(session, 3)) {
                    StateValue.PartitionOffset open = offsets(session);
                    assertThat(open.lastStableOffset().getAsLong()).as("%s: the open transaction pins the stable offset", id).isZero();

                    CommitResult told = transaction.tryCommit();

                    ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                    assertThat(applied.phase()).as("%s: the fault names its phase", id).isEqualTo(RequestPhase.AFTER_APPLY_BEFORE_RESPONSE);
                    assertThat(probe.events())
                            .as("%s: the fault is for the EndTxn", id)
                            .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                    && r.requestId().equals(applied.requestId())
                                    && r.api().equals(KafkaApiKey.of(26)));
                    ScenarioEvent.ConnectionClosed closed = probe.awaitFirst(
                                    ScenarioEvent.ConnectionClosed.class, c -> c.reason() == ConnectionCloseReason.FAULT, observationTimeout())
                            .orElseThrow(() -> new AssertionError(id + ": no ConnectionClosed by the fault was recorded"));
                    assertThat(closed.causedBy()).as("%s: the close names the fault", id).contains(applied.eventId());

                    StateValue.PartitionOffset after = offsets(session);
                    assertThat(after.lastStableOffset().getAsLong())
                            .as("%s: the commit was applied whatever the client was told (%s): the stable offset reached the log end",
                                    id, told)
                            .isEqualTo(after.highWatermark());
                    assertThat(traffic.view(session, true).visibleRecords())
                            .as("%s: a read_committed reader sees the three records exactly once", id)
                            .isEqualTo(3);

                    assertThat(probe.events())
                            .as("%s: no response is recorded for the EndTxn whose acknowledgment was lost", id)
                            .noneMatch(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(applied.requestId()));
                }

                // The loss was one acknowledgment: a later transaction commits as usual and is visible once.
                try (OpenTransaction next = traffic.begin(session, 2)) {
                    next.commit();
                }
                assertThat(traffic.view(session, true).visibleRecords())
                        .as("%s: the rule fired once, so the next transaction committed and the reader sees five", id)
                        .isEqualTo(5);
            }
        }
    }
}
