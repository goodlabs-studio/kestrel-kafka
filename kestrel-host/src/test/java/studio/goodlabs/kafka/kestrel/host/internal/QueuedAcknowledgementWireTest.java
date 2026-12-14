// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * #525 S23, one acknowledgement receipt, on the wire. The records a {@code queue_produce} queued are acknowledged by the receipt of the {@code await_acks} that drains them,
 * which is an {@code ActorClientOperationReceipt.produce} exactly as a synchronous {@code produce} reports its own; the host admits it with the one
 * {@code ClientOperationAdmission} the Java embedding applies. The control lane no longer carries an acknowledgement (its member is reserved).
 */
class QueuedAcknowledgementWireTest {
    private static RemoteProto.ActionRef ref(String id) { return RemoteProto.ActionRef.newBuilder().setId(id).build(); }

    private static RemoteProto.ActorAction.Builder action(String id) { return RemoteProto.ActorAction.newBuilder().setId(id); }

    private static RemoteProto.ActorRecordInput record(int partition, String value) {
        return RemoteProto.ActorRecordInput.newBuilder().setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(partition)).setValue(value).build();
    }

    /** orders (primary) and audit are both addressed by the plan: one queue each, drained by one await. */
    private static RemoteProto.ActorWorkload plan() {
        return RemoteProto.ActorWorkload.newBuilder().setTopic("orders")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("w").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_IDEMPOTENT_PRODUCER).setMaxInflight(1))
                .addActions(action("open").setOpen(RemoteProto.ActorRef.newBuilder().setActor("w")))
                .addActions(action("queue-orders").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("w").addRecords(record(0, "a"))))
                .addActions(action("queue-audit").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("w").addRecords(record(1, "b")).setTopic("audit")))
                .addActions(action("await").setAwaitAcks(RemoteProto.ActorWait.newBuilder().setActor("w").setTimeoutMillis(5_000)))
                .addActions(action("close").setClose(RemoteProto.ActorRef.newBuilder().setActor("w")))
                .build();
    }

    private static RemoteProto.ActorSentRecord.Builder sent(String topic, int partition, long offset, String value) {
        return RemoteProto.ActorSentRecord.newBuilder().setTopic(topic).setPartition(partition).setOffset(offset).setValue(value);
    }

    private static RemoteProto.ActorCompletionReport report(String action, String actor, RemoteProto.ActorSentRecord.Builder... records) {
        var produce = RemoteProto.ActorProduceReceipt.newBuilder().setActor(actor);
        for (var r : records) produce.addRecords(r);
        return RemoteProto.ActorCompletionReport.newBuilder()
                .addOperationReceipts(RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(ref(action)).setProduce(produce)).build();
    }

    private static final RemoteProto.ActorSentRecord.Builder ORDERS = sent("orders", 0, 0, "a"), AUDIT = sent("audit", 1, 0, "b");

    @Test void theDrainOfTwoTopicsIsDecodedAndAdmittedWithTheTopicOfEachRecord() {
        var decoded = ClientOperationReports.domain(plan(), report("await", "w", ORDERS, AUDIT)).orElseThrow();
        assertThat(decoded.receipts()).hasSize(1);
    }

    @Test void anOffsetOfZeroIsAnAcknowledgementAndAnAbsentOffsetWithNoErrorIsNeither() {
        assertThat(ClientOperationReports.decode(report("await", "w", ORDERS, AUDIT)).orElseThrow().receipts()).hasSize(1);
        var neither = RemoteProto.ActorSentRecord.newBuilder().setTopic("orders").setPartition(0).setValue("a");
        assertThatThrownBy(() -> ClientOperationReports.decode(report("await", "w", neither, AUDIT))).hasMessageContaining("acknowledged at an offset or failed");
        var both = sent("orders", 0, 0, "a").setError("boom");
        assertThatThrownBy(() -> ClientOperationReports.decode(report("await", "w", both, AUDIT))).hasMessageContaining("acknowledged at an offset or failed");
    }

    @Test void aFailedAndANotAttemptedRecordAreHonestObservationsAndAreAdmitted() {
        var refused = RemoteProto.ActorSentRecord.newBuilder().setTopic("orders").setPartition(0).setValue("a").setError("org.apache.kafka.common.errors.TimeoutException");
        var skipped = RemoteProto.ActorSentRecord.newBuilder().setTopic("audit").setPartition(1).setValue("b").setError("org.apache.kafka.common.errors.TimeoutException").setNotAttempted(true);
        var decoded = ClientOperationReports.domain(plan(), report("await", "w", refused, skipped));
        assertThat(decoded).isPresent();
        var acks = ((studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced) decoded.get().receipts().get(0)).acks();
        assertThat(acks).extracting(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack::attempted).as("the failed send was attempted, the other was not").containsExactly(true, false);
    }

    @Test void aNotAttemptedRecordThatClaimsAnOffsetOrFailedWithNoErrorIsNotAnAcknowledgement() {
        var claimsAnOffset = RemoteProto.ActorSentRecord.newBuilder().setTopic("audit").setPartition(1).setValue("b").setOffset(3).setNotAttempted(true);
        var noError = RemoteProto.ActorSentRecord.newBuilder().setTopic("audit").setPartition(1).setValue("b").setNotAttempted(true);
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> ClientOperationReports.domain(plan(), report("await", "w", claimsAnOffset)));
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> ClientOperationReports.domain(plan(), report("await", "w", noError)));
    }

    @Test void everyReceiptThatDoesNotAnswerTheQueueIsRefused() {
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), RemoteProto.ActorCompletionReport.getDefaultInstance())).as("omitted").hasMessageContaining("AwaitAcks");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("await", "w", ORDERS))).as("partial").hasMessageContaining("does not answer the records queued");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("await", "w", ORDERS, AUDIT, AUDIT))).as("extra").hasMessageContaining("does not answer the records queued");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("await", "w", sent("orders", 1, 0, "b"), sent("orders", 0, 0, "a")))).as("wrong topic and order")
                .hasMessageContaining("differs from the record it sent");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("await", "w", ORDERS, sent("orders", 1, 0, "b")))).as("the audit record on the primary topic")
                .hasMessageContaining("differs from the record it sent");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("queue-orders", "w", ORDERS, AUDIT))).as("wrong action").hasMessageContaining("foreign");
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), report("await", "other", ORDERS, AUDIT))).as("wrong actor").hasMessageContaining("AwaitAcks");
        var twice = report("await", "w", ORDERS, AUDIT).toBuilder().addOperationReceipts(report("await", "w", ORDERS, AUDIT).getOperationReceipts(0)).build();
        assertThatThrownBy(() -> ClientOperationReports.domain(plan(), twice)).as("duplicate").hasMessageContaining("duplicate");
    }

    @Test void theControlLaneNoLongerCarriesAnAcknowledgement() {
        var control = RemoteProto.ActorControlReceipt.getDescriptor();
        assertThat(control.findFieldByName("acknowledged")).isNull();
        assertThat(control.findFieldByNumber(2)).isNull();
        assertThat(RemoteProto.ActionAnswer.getDescriptor().findFieldByName("all_acknowledged")).isNull();
        assertThat(Optional.ofNullable(RemoteProto.getDescriptor().findMessageTypeByName("ActorQueuedCallbacks"))).isEmpty();
    }
}
