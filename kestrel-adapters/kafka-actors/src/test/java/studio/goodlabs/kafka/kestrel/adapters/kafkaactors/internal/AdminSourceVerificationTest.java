// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.apache.kafka.common.message.CreatePartitionsRequestData;
import org.apache.kafka.common.message.CreatePartitionsResponseData;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.DeleteTopicsRequestData;
import org.apache.kafka.common.message.DeleteTopicsResponseData;
import org.apache.kafka.common.message.DescribeConfigsRequestData;
import org.apache.kafka.common.message.DescribeConfigsResponseData;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData;
import org.apache.kafka.common.message.IncrementalAlterConfigsResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the administration and discovery kinds: the real Kafka admin client (and, for discovery, the real producer)
 * inside {@link KafkaActorSession} talks to a {@link FakeBroker}. Each is judged on the request the client sent, which must be one
 * multi-resource exchange as declared, and on the per-resource verdicts the session reports, which are the peer's answers and not a
 * success the executor assumes.
 */
class AdminSourceVerificationTest {
    private static SourceHarness harness(List<Action> body) throws Exception {
        var actions = new ArrayList<Action>();
        actions.add(new Open("w"));
        actions.addAll(body);
        actions.add(new Close("w"));
        return new SourceHarness(List.of(Actor.wire("w")), actions);
    }

    private static ProtocolExchangeReport.Admin admin(SourceHarness h, ActionId id) {
        return h.report(ProtocolExchangeReport.class).receipts().stream().filter(r -> r instanceof ProtocolExchangeReport.Admin a && a.action().equals(id))
                .map(r -> (ProtocolExchangeReport.Admin) r).findFirst().orElseThrow(() -> new AssertionError("no Admin receipt for " + id));
    }

    private static List<String> verdicts(ProtocolExchangeReport.Admin receipt) {
        return receipt.verdicts().stream().map(v -> v.topic() + "=" + v.error()).toList();
    }

    /** CreateTopics answers: the named topic is refused with the error, every other is created. */
    private static void answerCreate(SourceHarness h, String refused, Errors error) {
        h.broker.on(ApiKeys.CREATE_TOPICS, received -> {
            var data = new CreateTopicsResponseData();
            for (var t : ((CreateTopicsRequestData) received.body()).topics())
                data.topics().add(new CreateTopicsResponseData.CreatableTopicResult().setName(t.name())
                        .setErrorCode(t.name().equals(refused) ? error.code() : Errors.NONE.code()).setNumPartitions(t.numPartitions()).setReplicationFactor((short) 1));
            return data;
        });
    }

    private static List<CreateTopicsRequestData> createRequests(SourceHarness h) {
        return h.broker.requests(ApiKeys.CREATE_TOPICS).stream().map(r -> (CreateTopicsRequestData) r.body()).toList();
    }

    @Test @SourceVerifies(CreateTopics.class)
    void allTopicsAreCreatedInOneRequestAndEachReportsItsOwnVerdictIncludingARefusal() throws Exception {
        var create = new CreateTopics("w", List.of(new TopicCreation("t1", 3), new TopicCreation("t2", 1)), false, 5_000);
        try (var h = harness(List.of(create))) {
            answerCreate(h, "t2", Errors.TOPIC_ALREADY_EXISTS);
            h.run(new Open("w"));
            var id = h.run(create);
            h.run(new Close("w"));
            var requests = createRequests(h);
            assertEquals(1, requests.size(), "a multi-resource CreateTopics must never be split per topic");
            assertEquals(List.of("t1=3", "t2=1"), requests.get(0).topics().stream().map(t -> t.name() + "=" + t.numPartitions()).toList());
            assertEquals(false, requests.get(0).validateOnly());
            var receipt = admin(h, id);
            assertEquals(List.of("t1=0", "t2=" + Errors.TOPIC_ALREADY_EXISTS.code()), verdicts(receipt));
            assertEquals(ProtocolExchangeReport.Route.NATIVE, receipt.route());
        }
    }

    @Test @SourceVerifies(CreateTopics.class)
    void aValidateOnlyCreationSaysSoOnTheWire() throws Exception {
        var create = new CreateTopics("w", List.of(new TopicCreation("t1", 2)), true, 5_000);
        try (var h = harness(List.of(create))) {
            answerCreate(h, "", Errors.NONE);
            h.run(new Open("w"));
            h.run(create);
            h.run(new Close("w"));
            assertEquals(true, createRequests(h).get(0).validateOnly());
        }
    }

    @Test @SourceVerifies(TopicAdmin.class)
    void everyAdministrationKindSendsItsOwnExchangeForAllItsResourcesAndReportsThePeersVerdicts() throws Exception {
        var create = new TopicAdmin("w", TopicAdminKind.CREATE, List.of(new TopicAdminResource("t1", 2, "", ""), new TopicAdminResource("t2", 4, "", "")), 5_000);
        var delete = new TopicAdmin("w", TopicAdminKind.DELETE, List.of(new TopicAdminResource("t1", 0, "", ""), new TopicAdminResource("t2", 0, "", "")), 5_000);
        var expand = new TopicAdmin("w", TopicAdminKind.EXPAND, List.of(new TopicAdminResource("t1", 6, "", "")), 5_000);
        var set = new TopicAdmin("w", TopicAdminKind.SET_CONFIG, List.of(new TopicAdminResource("t1", 0, "retention.ms", "1234")), 5_000);
        var describe = new TopicAdmin("w", TopicAdminKind.DESCRIBE_CONFIG, List.of(new TopicAdminResource("t1", 0, "retention.ms", "")), 5_000);
        try (var h = harness(List.of(create, delete, expand, set, describe))) {
            answerCreate(h, "t2", Errors.INVALID_REPLICATION_FACTOR);
            h.broker.on(ApiKeys.DELETE_TOPICS, received -> {
                var data = new DeleteTopicsResponseData();
                for (var t : ((DeleteTopicsRequestData) received.body()).topics())
                    data.responses().add(new DeleteTopicsResponseData.DeletableTopicResult().setName(t.name())
                            .setErrorCode(t.name().equals("t2") ? Errors.UNKNOWN_TOPIC_OR_PARTITION.code() : Errors.NONE.code()));
                return data;
            });
            h.broker.on(ApiKeys.CREATE_PARTITIONS, received -> {
                var data = new CreatePartitionsResponseData();
                for (var t : ((CreatePartitionsRequestData) received.body()).topics())
                    data.results().add(new CreatePartitionsResponseData.CreatePartitionsTopicResult().setName(t.name()).setErrorCode(Errors.INVALID_PARTITIONS.code()));
                return data;
            });
            h.broker.on(ApiKeys.INCREMENTAL_ALTER_CONFIGS, received -> {
                var data = new IncrementalAlterConfigsResponseData();
                for (var r : ((IncrementalAlterConfigsRequestData) received.body()).resources())
                    data.responses().add(new IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse().setResourceType(r.resourceType()).setResourceName(r.resourceName()));
                return data;
            });
            h.broker.on(ApiKeys.DESCRIBE_CONFIGS, received -> {
                var data = new DescribeConfigsResponseData();
                for (var r : ((DescribeConfigsRequestData) received.body()).resources())
                    data.results().add(new DescribeConfigsResponseData.DescribeConfigsResult().setResourceType(r.resourceType()).setResourceName(r.resourceName())
                            .setConfigs(List.of(new DescribeConfigsResponseData.DescribeConfigsResourceResult().setName("retention.ms").setValue("1234").setConfigSource((byte) 1))));
                return data;
            });
            h.run(new Open("w"));
            var created = h.run(create);
            var deleted = h.run(delete);
            var expanded = h.run(expand);
            var configured = h.run(set);
            var described = h.run(describe);
            h.run(new Close("w"));

            assertEquals(List.of("t1=2", "t2=4"), createRequests(h).stream().flatMap(r -> r.topics().stream()).map(t -> t.name() + "=" + t.numPartitions()).toList());
            assertEquals(List.of("t1=0", "t2=" + Errors.INVALID_REPLICATION_FACTOR.code()), verdicts(admin(h, created)));

            var deletes = h.broker.requests(ApiKeys.DELETE_TOPICS);
            assertEquals(1, deletes.size());
            assertEquals(List.of("t1", "t2"), ((DeleteTopicsRequestData) deletes.get(0).body()).topics().stream().map(DeleteTopicsRequestData.DeleteTopicState::name).toList());
            assertEquals(List.of("t1=0", "t2=" + Errors.UNKNOWN_TOPIC_OR_PARTITION.code()), verdicts(admin(h, deleted)));

            var grown = ((CreatePartitionsRequestData) h.broker.requests(ApiKeys.CREATE_PARTITIONS).get(0).body()).topics();
            assertEquals(List.of("t1=6"), grown.stream().map(t -> t.name() + "=" + t.count()).toList());
            assertEquals(List.of("t1=" + Errors.INVALID_PARTITIONS.code()), verdicts(admin(h, expanded)));

            var altered = ((IncrementalAlterConfigsRequestData) h.broker.requests(ApiKeys.INCREMENTAL_ALTER_CONFIGS).get(0).body()).resources();
            assertEquals(1, altered.size());
            var only = altered.iterator().next();
            assertEquals("t1", only.resourceName());
            assertEquals(List.of("retention.ms=1234"), only.configs().stream().map(c -> c.name() + "=" + c.value()).toList());
            assertEquals(List.of("t1=0"), verdicts(admin(h, configured)));

            assertEquals(1, h.broker.requests(ApiKeys.DESCRIBE_CONFIGS).size());
            var read = admin(h, described);
            assertEquals(List.of("t1=0"), verdicts(read));
            assertEquals(Optional.of("1234"), read.verdicts().get(0).configValue());
        }
    }

    @Test @SourceVerifies(OpenDiscovery.class)
    void discoveryOpensAProducerAtTheClientsDefaultsWhoseMetadataRequestPermitsAutoCreation() throws Exception {
        var open = new OpenDiscovery("p", true, OptionalInt.empty(), 0, 0, 0);
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(open, new Metadata("p"), new Close("p")))) {
            h.run(open);
            assertTrue(h.broker.requests(ApiKeys.METADATA).isEmpty(), "opening a discovery client sends nothing by itself");
            h.run(new Metadata("p"));
            h.run(new Close("p"));
            var asked = h.broker.requests(ApiKeys.METADATA).stream().map(r -> (MetadataRequestData) r.body()).toList();
            assertTrue(asked.stream().anyMatch(m -> m.allowAutoTopicCreation() && m.topics().stream().anyMatch(t -> SourceHarness.TOPIC.equals(t.name()))), String.valueOf(asked));
        }
    }
}
