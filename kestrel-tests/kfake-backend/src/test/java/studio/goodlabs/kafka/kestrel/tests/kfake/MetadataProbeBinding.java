// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;

/**
 * A product that asks the cluster where a topic is, as a Java {@link OperationBinding}: it opens its client, answers the exact Metadata request
 * it is handed (the topic and the version it asks for, never what the engine expects to find) with what the cluster actually answered, and
 * closes. It reports the topic's error, each partition's leader and replicas, the brokers and the topic's id as it received them.
 *
 * <p>{@code cached} is its defect: it serves a topic it has asked about before from its own cache and says nothing of that answer, which KESTREL
 * cannot tell from a request that was skipped, so the run is invalid and never a pass.
 */
final class MetadataProbeBinding implements OperationBinding {
    private final boolean cached;

    MetadataProbeBinding(boolean cached) { this.cached = cached; }

    @Override public ClientProfile clientProfile() { return ClientProfile.declared("metadata-probe/1", Set.of()); }

    @Override public Capabilities capabilities() {
        return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.WireMetadata.class);
    }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
        return new Run(endpoints.asBootstrapServers());
    }

    private final class Run implements Session {
        private final String bootstrap;
        private final Map<String, Admin> clients = new java.util.HashMap<>();
        private final List<ProtocolExchangeReport.Receipt> answers = new ArrayList<>();
        private final Set<String> asked = new HashSet<>();

        Run(String bootstrap) { this.bootstrap = bootstrap; }

        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            if (inputs instanceof ActorWorkload.Open open) {
                clients.put(open.actor(), Admin.create(Map.of("bootstrap.servers", bootstrap, "client.id", "metadata-probe." + open.actor())));
            } else if (inputs instanceof ActorWorkload.WireMetadata ask) {
                if (cached && !asked.add(ask.topic())) return; // answered from the product's own cache: nothing is reported
                asked.add(ask.topic());
                answers.add(answer(id, ask));
            } else if (inputs instanceof ActorWorkload.Close close) {
                clients.remove(close.actor()).close(java.time.Duration.ofSeconds(5));
            } else throw new UnsupportedOperationException(inputs.getClass().getSimpleName());
        }

        /** What the cluster answered for the topic: the topic's error, its partitions and the brokers, as one exchange saw them. */
        private ProtocolExchangeReport.Metadata answer(ActionId id, ActorWorkload.WireMetadata ask) throws Exception {
            var admin = clients.get(ask.actor());
            var brokers = new ArrayList<Integer>();
            for (Node node : admin.describeCluster().nodes().get(ask.timeoutMillis(), TimeUnit.MILLISECONDS)) brokers.add(node.id());
            brokers.sort(Integer::compare);
            try {
                var topic = admin.describeTopics(List.of(ask.topic())).allTopicNames().get(ask.timeoutMillis(), TimeUnit.MILLISECONDS).get(ask.topic());
                var partitions = topic.partitions().stream().map(p -> new ProtocolExchangeReport.Partition(p.partition(), 0, p.leader() == null ? -1 : p.leader().id(),
                        p.replicas().stream().map(Node::id).toList(), List.of())).toList();
                var topicId = topic.topicId();
                var hex = ask.version() >= 10 ? "%016x%016x".formatted(topicId.getMostSignificantBits(), topicId.getLeastSignificantBits()) : "";
                return new ProtocolExchangeReport.Metadata(ask.actor(), id, ask.topic(), 0, partitions, brokers, hex, OptionalInt.empty());
            } catch (ExecutionException failed) {
                if (!(failed.getCause() instanceof UnknownTopicOrPartitionException)) throw failed;
                return new ProtocolExchangeReport.Metadata(ask.actor(), id, ask.topic(), 3, List.of(), brokers, "", OptionalInt.empty());
            }
        }

        @Override public List<WorkloadObservations> reports() {
            return answers.isEmpty() ? List.of() : List.of(new ProtocolExchangeReport(answers));
        }

        @Override public void close() { new HashSet<>(clients.values()).forEach(c -> c.close(java.time.Duration.ofSeconds(5))); clients.clear(); }
    }
}
