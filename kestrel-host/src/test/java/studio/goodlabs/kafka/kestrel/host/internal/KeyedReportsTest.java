// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;
class KeyedReportsTest {
    @Test void keyedReceiptsRequireActualDeclaredCoverageAndExactDelivery(){
        var produce=ActorProduceKeyed.newBuilder().setActor("writer").setBatchSize(1).setPartitionLimit(4).addUntilPartitions(2).addUntilPartitions(3).setTimeoutMillis(1000)
                .addRecords(KeyedInputRecord.newBuilder().setKey("a").setValue("a")).addRecords(KeyedInputRecord.newBuilder().setKey("b").setValue("b")).addRecords(KeyedInputRecord.newBuilder().setKey("c").setValue("c"));
        var plan=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setProduceKeyed(produce)).addActions(ActorAction.newBuilder().setId("#2").setPollProduced(ActorPollProduced.newBuilder().setActor("reader").setProducer("writer").setProduce(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTimeoutMillis(1000))).build();
        var a=KeyedRecordObservation.newBuilder().setPartition(2).setOffset(0).setKey("a").setValue("a").build();
        var b=KeyedRecordObservation.newBuilder().setPartition(3).setOffset(0).setKey("b").setValue("b").build();
        var producer=ActorKeyedBatchObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("t").addRecords(a).addRecords(b).build();
        var consumer=ActorKeyedBatchObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setTopic("t").addRecords(b).addRecords(a).build();
        var report=ActorCompletionReport.newBuilder().addActors(ActorObservation.newBuilder().setActor("writer").addKeyedBatches(producer)).addActors(ActorObservation.newBuilder().setActor("reader").addKeyedBatches(consumer)).build();
        assertDoesNotThrow(()->KeyedReports.validate(plan,report));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.toBuilder().setActors(0,report.getActors(0).toBuilder().setKeyedBatches(0,producer.toBuilder().removeRecords(1))).build()));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.toBuilder().setActors(1,report.getActors(1).toBuilder().setKeyedBatches(0,consumer.toBuilder().setRecords(0,b.toBuilder().setKey("wrong")))).build()));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.toBuilder().setActors(1,report.getActors(1).toBuilder().clearKeyedBatches()).build()));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.toBuilder().setActors(0,report.getActors(0).toBuilder().setKeyedBatches(0,producer.toBuilder().setRecords(0,a.toBuilder().clearOffset()))).build()));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.toBuilder().setActors(0,report.getActors(0).toBuilder().setKeyedBatches(0,producer.toBuilder().addRecords(KeyedRecordObservation.newBuilder().setPartition(0).setOffset(0).setKey("c").setValue("c")))).build()));
    }

    @Test void aBatchThatNamesATopicIsAnsweredByReceiptsThatNameThatTopicAndNoOther(){
        var produce=ActorProduceKeyed.newBuilder().setActor("writer").setBatchSize(2).setPartitionLimit(4).setTimeoutMillis(1000).setTopic("audit")
                .addRecords(KeyedInputRecord.newBuilder().setKey("a").setValue("a")).addRecords(KeyedInputRecord.newBuilder().setKey("b").setValue("b"));
        var plan=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setProduceKeyed(produce)).build();
        var a=KeyedRecordObservation.newBuilder().setPartition(2).setOffset(0).setKey("a").setValue("a").build();
        var b=KeyedRecordObservation.newBuilder().setPartition(3).setOffset(0).setKey("b").setValue("b").build();
        java.util.function.Function<String,ActorCompletionReport> report=topic->ActorCompletionReport.newBuilder().addActors(ActorObservation.newBuilder().setActor("writer").addKeyedBatches(ActorKeyedBatchObservation.newBuilder()
                .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic(topic).addRecords(a).addRecords(b))).build();
        assertDoesNotThrow(()->KeyedReports.validate(plan,report.apply("audit")));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.apply("t")));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.apply("other")));
        assertThrows(RuntimeException.class,()->KeyedReports.validate(plan,report.apply("")));
    }
}
