// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedLogOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * The hand-authored experiments of the keyed Produce (#525, S24g), held in tests and not registered in the catalogue: the family is qualified by what ran, and nothing is claimed for
 * the recipe that also uses it ({@code metadata.partition-growth-live-clients}, which needs the exact controller route and a reader of a group that has never committed). A native producer
 * sends keyed records and the broker's own logs, read independently, say which partition each key reached and at which offset.
 */
final class KeyedExperiments {
    private KeyedExperiments() {}

    static final String TOPIC = "orders";
    static final String SECOND = "audit";
    static final int PARTITIONS = 4;

    static List<ActorWorkload.KeyedRecord> records(String prefix, int n) {
        return IntStream.range(0, n).mapToObj(i -> new ActorWorkload.KeyedRecord(prefix + "-key-" + i, prefix + "-value-" + i)).toList();
    }

    private static Step.Witness log(String topic, int partition) {
        return new Step.Witness("log-" + topic + "-" + partition, StateRequest.unordered(new StateQuery.LogRead(new TopicPartition(topic, partition), 256, ReadIsolation.READ_UNCOMMITTED)), Step.WitnessTiming.AFTER_WORKLOAD);
    }

    private static List<String> names(String topic, int partitions) { return IntStream.range(0, partitions).mapToObj(p -> "log-" + topic + "-" + p).toList(); }
    private static List<String> names(String topic) { return names(topic, PARTITIONS); }

    /**
     * A native producer under the default key partitioner sends twelve keyed records in one batch, and then keyed batches of four until every one of the four partitions has acknowledged
     * a record. The acknowledgements it reports are held to the complete logs of the four partitions.
     */
    static PortableScenario keyedProduce() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.OpenKeyedProducer("writer", 0, 0));
        var first = plan.operation("send-first", new ActorWorkload.ProduceKeyed("writer", records("first", 12), 12, PARTITIONS, List.of(), 60_000)).expecting(Expect.keyedDestinations(List.of()));
        var second = plan.operation("send-until", new ActorWorkload.ProduceKeyed("writer", records("second", 32), 4, PARTITIONS, List.of(0, 1, 2, 3), 60_000)).expecting(Expect.keyedDestinations(List.of(0, 1, 2, 3)));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.producer("writer", 1)));
        var steps = new ArrayList<Step>(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()));
        for (int p = 0; p < PARTITIONS; p++) steps.add(log(TOPIC, p));
        var assertions = new ArrayList<Assertion>();
        assertions.add(new KeyedLogOracle("writer", List.of(first.ref(), second.ref()), TOPIC, names(TOPIC)));
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.keyed-produce")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, PARTITIONS)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(Assertion[]::new)).deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    /**
     * The same producer sends keyed records to two topics of the cluster, the primary topic (two partitions) and a second (four): each batch names the topic it was sent to, and each is
     * held to the complete logs of the partitions of its own topic. A client that sends to the primary topic and reports the second is failed on both topics' logs.
     */
    static PortableScenario keyedProduceNamedTopic() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.OpenKeyedProducer("writer", 0, 0));
        var primary = plan.operation("send-orders", new ActorWorkload.ProduceKeyed("writer", records("orders", 8), 8, 2, List.of(), 60_000)).expecting(Expect.keyedDestinations(List.of()));
        var second = plan.operation("send-audit", new ActorWorkload.ProduceKeyed("writer", records("audit", 32), 4, PARTITIONS, List.of(0, 1, 2, 3), 60_000, TopicRef.named(SECOND))).expecting(Expect.keyedDestinations(List.of(0, 1, 2, 3)));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.producer("writer", 1)));
        var steps = new ArrayList<Step>(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()));
        for (int p = 0; p < 2; p++) steps.add(log(TOPIC, p));
        for (int p = 0; p < PARTITIONS; p++) steps.add(log(SECOND, p));
        var assertions = new ArrayList<Assertion>();
        assertions.add(new KeyedLogOracle("writer", List.of(primary.ref()), TOPIC, names(TOPIC, 2)));
        assertions.add(new KeyedLogOracle("writer", List.of(second.ref()), SECOND, names(SECOND, PARTITIONS)));
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.keyed-produce-named-topic")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 2), new TopicSpec(SECOND, PARTITIONS)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(Assertion[]::new)).deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    /** The keyed Produce read back by a manual group consumer (the recipe's reader): an experiment the consumer application does not perform, held to say so by name. */
    static PortableScenario keyedProduceReadBack() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.OpenKeyedProducer("writer", 0, 0));
        plan.operation("open-reader", new ActorWorkload.OpenGroupConsumer("reader", ActorWorkload.ResetPolicy.EARLIEST));
        var sent = plan.operation("send", new ActorWorkload.ProduceKeyed("writer", records("only", 4), 4, PARTITIONS, List.of(), 60_000)).expecting(Expect.keyedDestinations(List.of()));
        plan.operation("read", new ActorWorkload.PollProduced("reader", "writer", sent.ref(), 60_000));
        plan.operation("close-reader", new ActorWorkload.Close("reader"));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.producer("writer", 1), ActorWorkload.Actor.manualGroupConsumer("reader", "orders-group")));
        var steps = new ArrayList<Step>(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()));
        for (int p = 0; p < PARTITIONS; p++) steps.add(log(TOPIC, p));
        var assertions = new ArrayList<Assertion>();
        assertions.add(new KeyedLogOracle("writer", List.of(sent.ref()), TOPIC, names(TOPIC)));
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.keyed-produce-read-back")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, PARTITIONS)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(Assertion[]::new)).deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }
}
