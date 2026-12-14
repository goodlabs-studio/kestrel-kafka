// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.DeliverySemantics;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The duplicate and loss obligations judged from the typed receipts of the operations that sent the records
 * ({@link ClientOperationReport}), the same evidence an operation binding and a remote consumer produce. A send an
 * operation performed justifies one copy; an acknowledged one must be in the log. Nothing is read from an
 * expectation: the receipts and the log witness are the whole evidence, and what neither can show ends the run
 * {@code Invalid}.
 */
class TypedSendEvidenceOraclesTest {

    private static final TopicPartition P0 = new TopicPartition("orders", 0);
    private static final TopicPartition P1 = new TopicPartition("orders", 1);

    private static ClientOperationReport.Ack ack(TopicPartition p, String key, String value, String error) {
        return new ClientOperationReport.Ack(p.topic(), p.partition(), error.isEmpty() ? 0 : -1, key, value, error);
    }

    private static ClientOperationReport.Receipt produced(int action, ClientOperationReport.Ack... acks) {
        return new ClientOperationReport.Produced(ActionId.generated(action), "writer", List.of(acks));
    }

    private static ClientOperationReport receipts(ClientOperationReport.Receipt... receipts) {
        return new ClientOperationReport(List.of(receipts));
    }

    private static StateSnapshot log(TopicPartition p, boolean complete, String... keyValue) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i = 0; i < keyValue.length; i += 2) {
            records.add(new StateValue.LogRecord(i / 2,
                    keyValue[i] == null ? null : keyValue[i].getBytes(StandardCharsets.UTF_8),
                    keyValue[i + 1].getBytes(StandardCharsets.UTF_8)));
        }
        return new StateSnapshot(new StateQuery.LogRead(p, 1000, ReadIsolation.READ_UNCOMMITTED),
                new StateAnswer.Present(new StateValue.LogValue(0, records.size(), records, complete)),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test");
    }

    private static Evidence evidence(WorkloadObservations workload, StateSnapshot... logs) {
        return new Evidence(List.of(), Map.of("p0", logs[0]), Optional.ofNullable(workload));
    }

    private static final NoUnjustifiedDuplicatesOracle DUPLICATES = new NoUnjustifiedDuplicatesOracle(List.of("p0"));
    private static final NoLossOracle LOSS = new NoLossOracle(List.of("p0"));

    // --- duplicates ---

    @Test
    void aRecordTheOperationSentOnceAndTheLogHoldsOnceIsNotDuplicated() {
        var result = DUPLICATES.evaluate(evidence(receipts(produced(1, ack(P0, null, "a", ""))), log(P0, true, null, "a")));

        assertThat(result.passed()).isTrue();
    }

    @Test
    void aSecondCopyOfARecordSentOnceIsUnjustifiedAndNamesTheRecord() {
        var result = DUPLICATES.evaluate(evidence(receipts(produced(1, ack(P0, null, "a", ""))), log(P0, true, null, "a", null, "a")));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("value=a").contains("2 copies").contains("1 justified");
    }

    @Test
    void aCopyThatASecondRecordedSendOfTheSameRecordJustifiesIsNotUnjustified() {
        var result = DUPLICATES.evaluate(evidence(
                receipts(produced(1, ack(P0, "k", "a", "request timed out")), produced(2, ack(P0, "k", "a", ""))),
                log(P0, true, "k", "a", "k", "a")));

        assertThat(result.passed()).as("the first send failed as the client saw it and the second succeeded: both are sends").isTrue();
    }

    @Test
    void moreCopiesThanRecordedSendsIsStillUnjustified() {
        var result = DUPLICATES.evaluate(evidence(
                receipts(produced(1, ack(P0, "k", "a", "")), produced(2, ack(P0, "k", "a", ""))),
                log(P0, true, "k", "a", "k", "a", "k", "a")));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("3 copies").contains("2 justified");
    }

    private static ClientOperationReport.Ack unattempted(TopicPartition p, String key, String value) {
        return new ClientOperationReport.Ack(p.topic(), p.partition(), -1, key, value, "org.apache.kafka.common.KafkaException", false);
    }

    @Test
    void aSendThatWasNeverAttemptedJustifiesNoCopyOfTheRecord() {
        var sends = receipts(produced(1, ack(P0, null, "a", "")), produced(2, unattempted(P0, null, "a")));

        var result = DUPLICATES.evaluate(evidence(sends, log(P0, true, null, "a", null, "a")));

        assertThat(result.passed()).as("one actual send and one that was never attempted: two copies are one too many").isFalse();
        assertThat(result.detail()).contains("2 copies").contains("1 justified");
    }

    @Test
    void anAttemptedSendThatFailedStillJustifiesACopyAndADistinctOneThatWasNeverAttemptedDoesNot() {
        var failedAttempt = receipts(produced(1, ack(P0, null, "a", "request timed out"), unattempted(P0, null, "a")));

        assertThat(DUPLICATES.evaluate(evidence(failedAttempt, log(P0, true, null, "a"))).passed()).isTrue();
        assertThat(DUPLICATES.evaluate(evidence(failedAttempt, log(P0, true, null, "a", null, "a"))).passed()).as("the failed attempt may have reached the log, the unattempted one cannot").isFalse();
    }

    @Test
    void aRecordThatWasNeverAttemptedIsNotAnAcknowledgedInputAndNothingAttemptedIsNoSendAtAll() {
        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(receipts(produced(1, unattempted(P0, null, "a"))), log(P0, true))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("no send");
    }

    @Test
    void anAcknowledgementThatClaimsAnOffsetOrNoErrorWhileNeverAttemptedIsNotAnAcknowledgement() {
        assertThatThrownBy(() -> new ClientOperationReport.Ack("orders", 0, 5, null, "a", "x", false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ClientOperationReport.Ack("orders", 0, -1, null, "a", "", false)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theIdentityOfARecordIsItsKeyAndItsValueOnItsTopicPartition() {
        var sends = receipts(produced(1, ack(P0, "k", "a", ""), ack(P0, null, "a", "")));

        assertThat(DUPLICATES.evaluate(evidence(sends, log(P0, true, "k", "a", null, "a"))).passed()).isTrue();
        assertThat(DUPLICATES.evaluate(evidence(sends, log(P0, true, "k", "a", "k", "a"))).passed()).as("a copy of the keyed one, not of the null-key one").isFalse();
        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(receipts(produced(1, ack(P1, null, "a", ""))), log(P0, true, null, "a", null, "a"))))
                .as("a record sent to a partition no witness covers is not decided by another's log")
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("orders-1");
    }

    @Test
    void aSeededRecordIsASendToo() {
        var seeded = new ClientOperationReport.Seeded(ActionId.generated(1), ack(P0, null, "a", ""));

        assertThat(DUPLICATES.evaluate(evidence(receipts(seeded), log(P0, true, null, "a", null, "a"))).passed()).isFalse();
        assertThat(DUPLICATES.evaluate(evidence(receipts(seeded), log(P0, true, null, "a"))).passed()).isTrue();
    }

    @Test
    void anIncompleteLogCannotShowTheAbsenceOfDuplicatesFromReceipts() {
        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(receipts(produced(1, ack(P0, null, "a", ""))), log(P0, false, null, "a"))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("stopped at its bound");
    }

    @Test
    void aRunWhoseOperationsReportedNoSendCannotShowTheAbsenceOfDuplicates() {
        var transactionOnly = receipts(new ClientOperationReport.Began(ActionId.generated(1), "writer", Optional.empty(), ""));

        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(transactionOnly, log(P0, true, null, "a"))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("no send");
    }

    @Test
    void aWorkloadThatReportedNothingEndsTheRunInvalid() {
        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(null, log(P0, true, null, "a"))))
                .isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void twoClaimsOfWhatWasSentAreNotBelievedAtOnce() {
        var both = new WorkloadObservationBundle(List.of(receipts(produced(1, ack(P0, null, "a", ""))),
                new KafkaWorkloadReport(List.of(new InputRecord("a", P0, 1, true)), DeliverySemantics.AT_LEAST_ONCE)));

        assertThatThrownBy(() -> DUPLICATES.evaluate(evidence(both, log(P0, true, null, "a"))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("two claims");
    }

    // --- loss ---

    @Test
    void anAcknowledgedRecordInTheLogIsNotLostAndAFailedSendNeedNotBeThere() {
        var sends = receipts(produced(1, ack(P0, null, "a", ""), ack(P0, null, "b", "request timed out")));

        assertThat(LOSS.evaluate(evidence(sends, log(P0, true, null, "a"))).passed()).isTrue();
    }

    @Test
    void anAcknowledgedRecordMissingFromTheLogIsLossAndNamesIt() {
        var sends = receipts(produced(1, ack(P0, null, "a", ""), ack(P0, null, "b", "")));

        var result = LOSS.evaluate(evidence(sends, log(P0, true, null, "a")));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("value=b").doesNotContain("value=a");
    }

    @Test
    void aWorkloadWhoseSendsWereAllRefusedProvesNothingAboutLoss() {
        assertThatThrownBy(() -> LOSS.evaluate(evidence(receipts(produced(1, ack(P0, null, "a", "refused"))), log(P0, true))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("acknowledged nothing");
    }
}
