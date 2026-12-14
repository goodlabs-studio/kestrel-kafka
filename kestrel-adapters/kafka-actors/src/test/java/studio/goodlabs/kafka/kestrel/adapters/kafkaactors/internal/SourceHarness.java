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
        plan = PlanBuilder.generated(TOPIC, actors, actions);
        session = new KafkaActorSession(plan, new BootstrapEndpoints(List.of(broker.address())));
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
