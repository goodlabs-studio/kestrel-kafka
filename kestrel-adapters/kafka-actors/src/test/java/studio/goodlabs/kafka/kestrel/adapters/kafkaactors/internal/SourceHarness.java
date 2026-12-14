// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.record.MemoryRecords;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;

/**
 * One {@link KafkaActorSession} over the real executor code and a {@link FakeBroker}: a contract test runs an action through the
 * session's own {@code execute}, then reads what reached the fake peer and the receipt the session reports. The session is the
 * unit under test; nothing in it is replaced.
 */
final class SourceHarness implements AutoCloseable {
    static final String TOPIC = "orders";

    final FakeBroker broker;
    final ActorWorkload plan;
    final KafkaActorSession session;
    private int ordinal;
    private final AtomicLong nextOffset = new AtomicLong(40);

    SourceHarness(List<Actor> actors, List<Action> actions) throws Exception {
        broker = new FakeBroker(TOPIC, 1);
        broker.on(ApiKeys.PRODUCE, this::acknowledgeProduce);
        plan = new PlanBuilder().operations(actions).build(TOPIC,actors);
        session = new KafkaActorSession(plan, new BootstrapEndpoints(List.of(broker.address())));
    }

    static final long PRODUCER_ID = 1000L;

    private int brokerPort() { return Integer.parseInt(broker.address().substring(broker.address().indexOf(':') + 1)); }

    /** The answers a transactional producer needs from its coordinator, all successful; {@link #endTxn} may replace the EndTxn answer to stage a refusal. */
    SourceHarness transactional() {
        broker.on(ApiKeys.FIND_COORDINATOR, received -> {
            var request = (org.apache.kafka.common.message.FindCoordinatorRequestData) received.body();
            var data = new org.apache.kafka.common.message.FindCoordinatorResponseData();
            if (received.version() >= 4) {
                for (var key : request.coordinatorKeys())
                    data.coordinators().add(new org.apache.kafka.common.message.FindCoordinatorResponseData.Coordinator().setKey(key).setNodeId(0)
                            .setHost("127.0.0.1").setPort(brokerPort()));
            } else {
                data.setNodeId(0).setHost("127.0.0.1").setPort(brokerPort());
            }
            return data;
        });
        broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new org.apache.kafka.common.message.InitProducerIdResponseData().setProducerId(PRODUCER_ID).setProducerEpoch((short) 0));
        broker.on(ApiKeys.ADD_PARTITIONS_TO_TXN, received -> {
            var request = (org.apache.kafka.common.message.AddPartitionsToTxnRequestData) received.body();
            var data = new org.apache.kafka.common.message.AddPartitionsToTxnResponseData();
            for (var topic : request.v3AndBelowTopics()) {
                var result = new org.apache.kafka.common.message.AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResult().setName(topic.name());
                for (int partition : topic.partitions())
                    result.resultsByPartition().add(new org.apache.kafka.common.message.AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(partition).setPartitionErrorCode((short) 0));
                data.resultsByTopicV3AndBelow().add(result);
            }
            return data;
        });
        broker.on(ApiKeys.ADD_OFFSETS_TO_TXN, received -> new org.apache.kafka.common.message.AddOffsetsToTxnResponseData());
        broker.on(ApiKeys.TXN_OFFSET_COMMIT, received -> {
            var request = (org.apache.kafka.common.message.TxnOffsetCommitRequestData) received.body();
            var data = new org.apache.kafka.common.message.TxnOffsetCommitResponseData();
            for (var topic : request.topics()) {
                var answer = new org.apache.kafka.common.message.TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic().setName(topic.name());
                for (var partition : topic.partitions())
                    answer.partitions().add(new org.apache.kafka.common.message.TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition().setPartitionIndex(partition.partitionIndex()));
                data.topics().add(answer);
            }
            return data;
        });
        return endTxn(org.apache.kafka.common.protocol.Errors.NONE);
    }

    /** What the coordinator answers an EndTxn with. */
    SourceHarness endTxn(org.apache.kafka.common.protocol.Errors answer) {
        broker.on(ApiKeys.END_TXN, received -> new org.apache.kafka.common.message.EndTxnResponseData().setErrorCode(answer.code()));
        return this;
    }

    /** Runs one action through the executor under the next generated action id. */
    ActionId run(Action action) throws Exception {
        var id = ActionId.generated(++ordinal);
        session.execute(id, action);
        return id;
    }

    <T extends WorkloadObservations> T report(Class<T> type) {
        return session.reports().stream().filter(type::isInstance).map(type::cast).findFirst()
                .orElseThrow(() -> new AssertionError("the session reported no " + type.getSimpleName()));
    }

    /** The values of every record the fake peer received in Produce requests, in arrival order. */
    List<String> producedValues() {
        var values = new ArrayList<String>();
        for (var request : broker.requests(ApiKeys.PRODUCE)) {
            for (var topic : ((ProduceRequestData) request.body()).topicData())
                for (var partition : topic.partitionData())
                    for (var batch : ((MemoryRecords) partition.records()).batches())
                        for (var record : batch) values.add(new String(record.value().array(), record.value().arrayOffset() + record.value().position(), record.value().remaining()));
        }
        return values;
    }

    ProduceResponseData acknowledgeProduce(FakeBroker.Received received) {
        var data = new ProduceResponseData();
        for (var topic : ((ProduceRequestData) received.body()).topicData()) {
            var answer = new ProduceResponseData.TopicProduceResponse().setName(topic.name());
            for (var partition : topic.partitionData())
                answer.partitionResponses().add(new ProduceResponseData.PartitionProduceResponse().setIndex(partition.index())
                        .setErrorCode((short) 0).setBaseOffset(nextOffset.incrementAndGet()));
            data.responses().add(answer);
        }
        return data;
    }

    @Override public void close() throws java.io.IOException {
        try { session.close(); } finally { broker.close(); }
    }
}
