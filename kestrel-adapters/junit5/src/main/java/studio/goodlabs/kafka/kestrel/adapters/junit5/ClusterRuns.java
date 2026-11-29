// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/**
 * Opens the cluster a test asked for by declaring a {@code ClusterHandle} parameter (ADR-0014). The cluster is
 * negotiated by {@code openCluster}, exactly as the scenario path negotiates, and a cluster that is not opened is
 * reported by {@link OutcomeMapping} as the scenario path reports it: it never becomes a handle and never passes.
 */
final class ClusterRuns {

    private final BackendRegistry registry;
    private final String backend;
    private final Map<String, String> options;
    private final Kestrel configuration;

    ClusterRuns(BackendRegistry registry, String backend, Map<String, String> options, Kestrel configuration) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.backend = Objects.requireNonNull(backend, "backend");
        this.options = Map.copyOf(options);
        this.configuration = Objects.requireNonNull(configuration, "configuration");
    }

    /**
     * @throws org.junit.jupiter.api.extension.ParameterResolutionException through the caller, for a declaration that
     *     is not valid; the mapped outcome exceptions for a cluster that did not open
     */
    ClusterHandle open() {
        ClusterRequest request = ClusterRequest.of(specification());
        List<CapabilityId> required = new ArrayList<>();
        for (String id : configuration.requires()) {
            required.add(new CapabilityId(id));
        }
        request = request.requiring(required.toArray(new CapabilityId[0]));
        ClusterOpening opening = KestrelBootstrap.openCluster(registry, backend, options).open(request);
        if (opening instanceof ClusterOpening.Opened opened) {
            return opened.handle();
        }
        OutcomeMapping.notOpened("cluster of the test", resultOf(opening), configuration.unsupported(), configuration.inapplicable());
        throw new IllegalStateException("unreachable: a cluster that was not opened always ends the test");
    }

    private ClusterSpecification specification() {
        List<TopicSpec> topics = new ArrayList<>();
        for (String topic : configuration.topics()) {
            int colon = topic.indexOf(':');
            String name = colon < 0 ? topic : topic.substring(0, colon);
            int partitions = 1;
            if (colon >= 0) {
                try {
                    partitions = Integer.parseInt(topic.substring(colon + 1));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("@Kestrel topic '" + topic + "' is not name or name:partitions");
                }
            }
            topics.add(new TopicSpec(name, partitions));
        }
        String[] release = configuration.kafka().split("[.]");
        if (release.length != 2) {
            throw new IllegalArgumentException("@Kestrel kafka '" + configuration.kafka() + "' is not major.minor");
        }
        return new ClusterSpecification(
                configuration.brokers(),
                topics,
                KafkaTarget.of(Integer.parseInt(release[0]), Integer.parseInt(release[1])));
    }

    /** The ways an opening ends before there is a cluster, as the outcome the scenario path would have reported. */
    private static ScenarioResult resultOf(ClusterOpening opening) {
        ScenarioOutcome outcome;
        if (opening instanceof ClusterOpening.Unsupported u) {
            outcome = new ScenarioOutcome.Unsupported(u.missing(), u.stage(), u.detail());
        } else if (opening instanceof ClusterOpening.Inapplicable i) {
            outcome = new ScenarioOutcome.Inapplicable(i.detail(), i.evidence());
        } else if (opening instanceof ClusterOpening.Cancelled c) {
            outcome = new ScenarioOutcome.Cancelled(c.detail());
        } else if (opening instanceof ClusterOpening.InfrastructureError e) {
            outcome = new ScenarioOutcome.InfrastructureError(e.detail());
        } else {
            outcome = new ScenarioOutcome.InfrastructureError(
                    "opening a cluster ended in " + opening.getClass().getSimpleName() + ", which this adapter does not know");
        }
        return new ScenarioResult(outcome, java.util.Optional.empty());
    }
}
