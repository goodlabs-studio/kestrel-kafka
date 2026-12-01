// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * One session of the real Kafka backend: a cluster, the interposer in front of it, and the ports over both. A port
 * whose capability is not advertised rejects its operations; it never ignores them.
 */
final class RealKafkaSession implements ClusterSession {

    private final ClusterSessionId id;
    private final BootstrapEndpoints endpoints;
    private final ProvisionedCluster cluster;
    private final KafkaInterposer interposer;
    private final EventLog log;
    private final RuleEngine rules;
    private final ExecutorService delivery;
    private final WitnessState state;
    private final Optional<ClusterCompatibility> effective;
    private final Cleanup cleanup;
    private final AtomicBoolean closed = new AtomicBoolean();

    RealKafkaSession(
            ClusterSessionId id,
            BootstrapEndpoints endpoints,
            ProvisionedCluster cluster,
            KafkaInterposer interposer,
            EventLog log,
            RuleEngine rules,
            ExecutorService delivery,
            WitnessState state,
            Optional<ClusterCompatibility> effective,
            Cleanup cleanup) {
        this.id = id;
        this.endpoints = endpoints;
        this.cluster = cluster;
        this.interposer = interposer;
        this.log = log;
        this.rules = rules;
        this.delivery = delivery;
        this.state = state;
        this.effective = effective;
        this.cleanup = cleanup;
    }

    /** How a session releases what it owns: the cluster last, and never skipped because an earlier release failed. */
    static Cleanup cleanupOf(
            KafkaInterposer interposer, WitnessState state, EventLog log, ExecutorService delivery, ProvisionedCluster cluster) {
        return new Cleanup()
                .add("cluster", cluster::close)
                .add("event delivery", delivery::shutdown)
                .add("event log", log::close)
                .add("witness state", state::close)
                .add("interposer", () -> {
                    try {
                        interposer.close();
                    } catch (RuntimeException | Error failure) {
                        log.fail(failure);
                        throw failure;
                    }
                });
    }

    /** The compatibility the running cluster really presents: its release as the provisioner states it and the API versions the broker reports. */
    @Override
    public Optional<ClusterCompatibility> effectiveCompatibility() {
        return effective;
    }

    @Override
    public ClusterSessionId id() {
        return id;
    }

    @Override
    public BootstrapEndpoints bootstrapEndpoints() {
        return endpoints;
    }

    /** The witness listener: the broker's own address on a listener the interposer is never in front of. */
    @Override
    public Optional<BootstrapEndpoints> witnessEndpoints() {
        return Optional.of(new BootstrapEndpoints(List.of(cluster.witnessBootstrap())));
    }

    @Override
    public BackendCapabilities runtimeCapabilities() {
        return RealKafkaCapabilities.ADVERTISED;
    }

    /** The witness listener, which never passes through the interposer: for the independent witnesses of the same session. */
    String witnessBootstrap() {
        return cluster.witnessBootstrap();
    }

    long lastRecordedSequence() {
        return log.lastSequence();
    }

    List<studio.goodlabs.kafka.kestrel.domain.event.ConnectionId> acceptedConnections() {
        return interposer.acceptedConnections();
    }

    int unattributedRequests() {
        return interposer.unattributedRequests();
    }

    String kafkaRelease() {
        return cluster.kafkaRelease();
    }

    String effectiveProfile() {
        return cluster.effectiveProfile();
    }

    @Override
    public FaultInjectionPort faults() {
        return new FaultInjectionPort() {
            @Override
            public ArmedRule arm(FaultRule rule) {
                ensureOpen();
                Set<CapabilityId> missing = new java.util.LinkedHashSet<>(rule.requiredCapabilities());
                missing.removeAll(RealKafkaCapabilities.ADVERTISED.supported());
                if (!missing.isEmpty()) {
                    throw new BackendError.CapabilityMissing(missing, "the kafka backend cannot honor this rule: it lacks " + missing);
                }
                var cursor = new java.util.concurrent.atomic.AtomicLong();
                rules.arm(rule, arming -> cursor.set(log.record((eventId, sequence, timestamp) -> new ScenarioEvent.RuleArmed(
                        eventId, sequence, timestamp, rule.id(), Optional.empty(), OptionalLong.of(arming))).sequence()));
                return new ArmedRule(rule.id(), OptionalLong.of(cursor.get()));
            }

            @Override
            public void disarm(RuleId ruleId) {
                ensureOpen();
                if (!rules.disarm(ruleId)) {
                    throw new BackendError.NotFound("rule " + ruleId.value() + " is not armed");
                }
            }

            @Override
            public List<HoldOutcome> release(RuleId ruleId) {
                ensureOpen();
                return interposer.release(ruleId);
            }
        };
    }

    @Override
    public ClusterMutationPort mutations() {
        return mutation -> {
            throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.CLUSTER_MUTATION),
                    "the kafka backend advertises no cluster mutation: create topics through the cluster specification");
        };
    }

    @Override
    public ClusterObservationPort observations() {
        return position -> {
            ensureOpen();
            return log.events(position);
        };
    }

    @Override
    public StateInspectionPort state() {
        return state;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new BackendError.Closed("session " + id.value() + " is closed");
        }
    }

    /**
     * Releases everything, each step on its own: a step that throws never keeps the cluster from being stopped. A close that failed
     * leaves what failed still owned and says so; closing again retries exactly that, and releases nothing twice.
     */
    @Override
    public void close() {
        closed.set(true);
        RuntimeException failure = cleanup.run();
        if (failure != null) {
            throw failure;
        }
    }
}
