// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import studio.goodlabs.kafka.kestrel.application.port.in.AwaitQuery;
import studio.goodlabs.kafka.kestrel.application.port.in.Awaited;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.in.EventMatch;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.in.FinishedTrace;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.host.HostLimits;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The host's state and the semantics of its commands, with no gRPC in them (ADR-0017 sections 5 to 7). Every mutation is
 * {@code (scope, idempotency key, request)}:
 *
 * <ul>
 *   <li>deciding that a key is new and reserving it as {@code PENDING} is one atomic step under the lock, before the
 *       backend is called; a client's deadline or cancellation never resets it;
 *   <li>the same key and an equal request returns the recorded operation and never executes twice (a retry that arrives
 *       while the first still runs sees {@code PENDING}); the same key with a different request is refused;
 *   <li>a refusal changes nothing and creates no record; a record is never evicted, and at the cap a <em>new</em> key is
 *       refused while existing keys are still answered;
 *   <li>an uncertain backend outcome is {@code UNRESOLVED}, never success and never failure.
 * </ul>
 *
 * <p>The lock guards this class's state only, never a call into the backend.
 */
public final class HostCore {

    static final List<String> FEATURES = List.of(
            "sessions.v1", "operations.v1", "idempotency-key.v1", "observation.stream.v1", "await.v1", "finish.v1",
            "credential.sha-256", "session.security.v1", "session.witness-endpoints.v1");
    /** What a host that serves the state witness API adds (B4b): the service and the wire shape of each query kind. */
    static final List<String> WITNESS_FEATURES = List.of(
            "witness.v1", "witness.query.committed-offsets.v1", "witness.query.partition-offsets.v1", "witness.query.log.v1",
            "witness.query.group-state.v1", "witness.query.topology.v1", "witness.query.connection-stats.v1",
            "witness.query.transaction-state.v1", "witness.query.share-coordinator.v1");
    /**
     * What a host that serves cluster mutations adds: the service and one feature per kind, so a consumer states
     * the one it needs. Served with the fault API: a host started without faults is exactly the surface before it.
     */
    static final List<String> CLUSTER_FEATURES = List.of(
            "cluster.mutation.v1", "cluster.mutation.create-topic.v1", "cluster.mutation.delete-topic.v1",
            "cluster.mutation.expand-partitions.v1", "cluster.mutation.add-broker.v1", "cluster.mutation.remove-broker.v1",
            "cluster.mutation.move-leader.v1", "cluster.mutation.advance-log-start.v1", "cluster.mutation.rehash-coordinators.v1",
            "cluster.mutation.set-broker-availability.v1", "cluster.mutation.set-api-version-ceiling.v1",
            "cluster.mutation.set-advertised-host.v1", "cluster.mutation.set-followers.v1", "cluster.mutation.compact-logs.v1", "cluster.mutation.set-controller.v1",
            "cluster.mutation.acquire-response-snapshot.v1", "cluster.mutation.set-controller-forwarding.v1",
            "cluster.mutation.change-scram-credential.v1", "cluster.mutation.replace-tls-certificate.v1",
            "cluster.mutation.close-broker-connections.v1", "cluster.mutation.move-group-coordinator.v1",
            "cluster.mutation.move-transaction-coordinator.v1", "cluster.mutation.add-broker.new-endpoint.v1");
    /**
     * The one conflict boundary of every cluster mutation of a session. It starts with a control character, which no rule id a
     * caller can name is made of, so it never collides with the boundary of a rule.
     */
    private static final String CLUSTER_BOUNDARY = "\u0000cluster-mutation";
    /** What a host that serves the fault API adds (B5): the service and the wire shape of each action kind. */
    static final List<String> FAULT_FEATURES = List.of(
            "fault.v1", "fault.action.return-error.v1", "fault.action.disconnect-connection.v1", "fault.action.observe.v1",
            "fault.action.reset-connection.v1", "fault.action.return-partition-error.v1",
            "fault.lifetime.counted.v1", "fault.lifetime.persistent.v1", "fault.action.patch-response.v1",
            "fault.action.apply-mutation.v1", "fault.selector.group.v1", "fault.selector.broker.v1",
            "fault.selector.pending.v1", "fault.patch.keep-bytes.v1");
    /** What a host that serves the fault API adds for connection rules (ADR-0017): the family and each action kind. */
    static final List<String> CONNECTION_FEATURES = java.util.stream.Stream.concat(
            java.util.stream.Stream.of("fault.connection.v1", "fault.disarm-scope.v1"), RemoteConnectionRules.ACTION_FEATURES.stream()).toList();
    /** Security options on session creation (ADR-0017): TLS, SASL and ACLs, with write-only secrets. */
    static final String FEATURE_SESSION_SECURITY = "session.security.v1";
    /** The scope of a disarm-all (#525 S8): the family of rules a call covers. */
    static final String FEATURE_DISARM_SCOPE = "fault.disarm-scope.v1";
    static final String FEATURE_HOLD = "fault.hold.v1";
    static final String FEATURE_HOLD_REQUEST = "fault.action.hold-request.v1";
    static final String FEATURE_WITHHOLD_RESPONSE = "fault.action.withhold-response.v1";
    /** What a host that serves holds adds to the fault API (C2b): the release, the resolved wait, the events and the two actions. */
    static final List<String> HOLD_FEATURES = List.of(FEATURE_HOLD, FEATURE_HOLD_REQUEST, FEATURE_WITHHOLD_RESPONSE, "fault.hold.timed.v1",
            "fault.hold.retain.v1", "fault.hold.answer-error.v1");
    /** What a host that serves scenario runs adds (D9): the service, its definition schema version 1 and its outcomes. */
    static final String FEATURE_CATALOGUE_DESCRIPTORS = "scenario.catalogue.descriptors.v1";
    static final String FEATURE_SCENARIO = "scenario.v1";
    static final String FEATURE_MANAGED = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.MANAGED_EXECUTION;
    static final String FEATURE_COMPOSE = "scenario.additive-composition.v1";
    static final String FEATURE_MUTATION_RESULTS = "cluster.mutation.results.v1";
    private final studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry managed;
    static final String FEATURE_WORKLOAD_CHECKPOINT = "scenario.workload-checkpoint.v1";
    static final String FEATURE_EXPLICIT_WORKLOAD = "scenario.explicit-workload.v1";
    static final String FEATURE_PREPARED_OBSERVATION = "scenario.prepared-observation.v1";
    /** Parallel, conditional and repeated steps, barriers, external signals, fragments, parameters and per-step status (S9b). */
    static final String FEATURE_COMPOSITION = "scenario.composition.v1";
    /** The run's own event stream, its replay and the evidence reference (D9-08, D9-09, D9-10). */
    static final String FEATURE_RUN_EVENTS = "scenario.events.v1";
    /** Run synchronization (#525): the run events {@code endpoints_published}, {@code completion_accepted} and {@code intervention_recorded}, and {@code await_resume_millis} on a checkpoint arrival. */
    static final String FEATURE_RUN_SYNC = "scenario.run-sync.v1";
    /** SignalRun, the discriminated signal that replaced SignalWorkload. */
    static final String FEATURE_SIGNALS = "scenario.signals.v1";
    /** PreflightRun, the structured read-only preflight that replaced ValidateManagedRun. */
    static final String FEATURE_PREFLIGHT = "scenario.preflight.v1";
    /** CreateBoundRun and OpenBindingSession: a run executed by the consumer's own registered operations, invoked by the host (#525, S7b). */
    static final String FEATURE_BINDING_SESSION = BindingDeclarations.FEATURE;
    /** Variants selected on compatibility, runtime premises and the client profile (D8-15). */
    static final String FEATURE_VARIANTS = "scenario.variants.v1";
    static final String FEATURE_STATED_REQUIREMENTS = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.STATED_REQUIREMENTS;
    /** The provenance every run states of its definition (D8-19). */
    static final String FEATURE_PROVENANCE = "scenario.provenance.v1";
    /** Cluster mutation steps (D8-11). */
    static final String FEATURE_MUTATE = "scenario.mutate.v1";
    /** Witness steps over any query kind and a stated minimum guarantee. */
    static final String FEATURE_WITNESS_V2 = "scenario.witness.v2";
    /** The evidence assertions and the workload report (D8-12, D7-10 to D7-14). */
    static final String FEATURE_ASSERT_V2 = "scenario.assert.v2";
    /** The group recovery oracle (D7-15). */
    static final String FEATURE_ASSERT_GROUP_RECOVERY = "scenario.assert.group-recovery.v1";
    /** The transaction visibility oracle, on offsets and counts only (D7-16). */
    static final String FEATURE_ASSERT_TRANSACTION_VISIBILITY = "scenario.assert.transaction-visibility.v1";
    /** The report of a terminal run (D7-18, #205; before #205 the evidence export, scenario.export.v1). */
    static final String FEATURE_REPORT = "scenario.report.v1";
    /** Every definition carries its workload as the WorkloadContract union (#525, S5; the old flag and plan fields are reserved). */
    static final String FEATURE_WORKLOAD_CONTRACT = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.WORKLOAD_CONTRACT;
    /** A typed plan's actions have stable ids and every reference to one is an ActionRef (#525, S5; the ordinal fields are reserved). */
    static final String FEATURE_ACTION_IDS = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.ACTION_IDS;
    /** A definition declares insertion slots, and a composition inserts actions under them (#525, S6). */
    static final String FEATURE_INSERTION_SLOTS = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.INSERTION_SLOTS;
    /** A definition records its lineage, and a request derives a definition (#525, S6). */
    static final String FEATURE_DERIVATION = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.DERIVATION;
    static final int PROTOCOL_MINOR = 2;

    private final String instanceId = UUID.randomUUID().toString();
    private final BackendRegistry registry;
    private final Verifier principal;
    private final HostLimits limits;
    private final boolean witnesses;
    private final boolean faults;
    private final boolean holds;
    private final RunLimits runLimits;
    /** The scenario runs this host serves (D9), or null for a host without them. */
    private final HostRuns runs;
    /** The Java facade over this host's registry and provider allowlist, which answers every preflight so the two surfaces judge alike. Never starts a run here. */
    private final studio.goodlabs.kafka.kestrel.api.Kestrel judge;
    private final Object lock = new Object();
    private final Map<String, OperationRecord> creations = new LinkedHashMap<>();
    private final Map<String, HostSession> sessions = new LinkedHashMap<>();
    private boolean closing;
    private int opening;
    private final List<RuntimeException> lateReleaseFailures = new ArrayList<>();

    public HostCore(
            BackendRegistry registry, Verifier principal, HostLimits limits, boolean witnesses, boolean faults, boolean holds,
            boolean scenarios, RunLimits runLimits) {
        this(registry, principal, limits, witnesses, faults, holds, scenarios, runLimits,
                studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry.empty());
    }

    public HostCore(
            BackendRegistry registry, Verifier principal, HostLimits limits, boolean witnesses, boolean faults, boolean holds,
            boolean scenarios, RunLimits runLimits, studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry managed) {
        this.managed = Objects.requireNonNull(managed, "managed");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.principal = Objects.requireNonNull(principal, "principal");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.witnesses = witnesses;
        this.faults = faults;
        this.holds = faults && holds;
        this.runLimits = Objects.requireNonNull(runLimits, "runLimits");
        this.runs = scenarios ? new HostRuns(registry, runLimits, this.holds, managed) : null;
        this.judge = scenarios ? studio.goodlabs.kafka.kestrel.api.Kestrel.builder().sharedRegistry(registry).managedExecutors(managed).build() : null;
    }

    /** Whether this host serves scenario runs (D9). A host that does not is exactly the surface before them. */
    public boolean scenarios() {
        return runs != null;
    }

    public RunLimits runLimits() {
        return runLimits;
    }

    /** Whether this host serves the state witness API. A host that does not is exactly the B1 surface. */
    public boolean witnesses() {
        return witnesses;
    }

    /** What this host implements: the B1 features, and the witness features only when it serves witnesses. */
    public List<String> features() {
        List<String> all = new ArrayList<>(FEATURES);
        if (witnesses) {
            all.addAll(WITNESS_FEATURES);
        }
        if (faults) {
            all.addAll(FAULT_FEATURES);
        }
        if (faults) {
            all.add(FEATURE_MUTATION_RESULTS);
        }
        if (faults) {
            all.addAll(CONNECTION_FEATURES);
        }
        if (faults) {
            all.addAll(CLUSTER_FEATURES);
        }
        if (holds) {
            all.addAll(HOLD_FEATURES);
        }
        if (runs != null) {
            all.add(FEATURE_SCENARIO);
            all.add(FEATURE_PREPARED_OBSERVATION);
            all.add(FEATURE_EXPLICIT_WORKLOAD);
            all.add(FEATURE_WORKLOAD_CHECKPOINT);
            all.add(FEATURE_COMPOSITION);
            all.add(FEATURE_RUN_EVENTS);
            all.add(FEATURE_RUN_SYNC);
            all.add(FEATURE_SIGNALS);
            all.add(FEATURE_PREFLIGHT);
            all.add(FEATURE_BINDING_SESSION);
            all.add(FEATURE_WORKLOAD_CONTRACT);
            all.add(FEATURE_ACTION_IDS);
            all.add(FEATURE_VARIANTS);
            all.add(FEATURE_STATED_REQUIREMENTS);
            all.add(FEATURE_PROVENANCE);
            all.add(FEATURE_MUTATE);
            all.add("scenario.mutate-during-workload.v1");
            all.add(FEATURE_WITNESS_V2);
            all.add(FEATURE_ASSERT_V2);
            all.add(FEATURE_ASSERT_GROUP_RECOVERY);
            all.add(FEATURE_ASSERT_TRANSACTION_VISIBILITY);
            all.add(FEATURE_REPORT);
            all.add("scenario.catalogue.workload.v2");
            all.add("scenario.catalogue.workload.v3");
            all.add("scenario.actor-workload.v1");
            all.add(ActorReports.FEATURE);
            all.add("scenario.transaction-actors.v1");
            all.add("scenario.protocol-actors.v1");
            all.add("scenario.classic-group-wire.v1");
            all.add("scenario.classic-transaction-wire.v1");
            all.add("scenario.transaction-protocol.v1");
            all.add("scenario.partition-recovery.v1");
            all.add("scenario.external-intervention.v1");
            all.add("scenario.live-checkpoint.v1");
            all.add("scenario.direct-consumer.v1");
            all.add("scenario.wire-identity.v1");
            all.add("scenario.native-admin.v1");
            all.add(OutstandingRequestReports.FEATURE);
            all.add(TopicIncarnationReports.FEATURE);
            all.add(ScopedTopicReports.FEATURE);
            all.add(ProtocolProbeReports.FEATURE);
            all.add(ShareCoordinatorReports.FEATURE);
            all.add(OverlappingInitReports.FEATURE);
            all.add(OffsetDepartureReports.FEATURE);
            all.add("scenario.controller-exchange.v1");
            all.add("scenario.external-native-client.v1");
            all.add("scenario.metadata-pipeline.v1");
            all.add("scenario.wire-acknowledgments.v1");
            all.add("scenario.transaction-resolution.v1");
            all.add("scenario.abandoned-poll.v1");
            all.add("scenario.throttle-exchange.v1");
            all.add("scenario.wire-batch-produce.v1");
            all.add("scenario.broker-lifecycle.v1");
            all.add("scenario.native-keyed-routing.v1");
            all.add("scenario.outage-recovery.v1");
            all.add("scenario.native-client-recovery.v1");
            all.add("scenario.native-group-isolation.v1");
            all.add("scenario.leader-epoch-history.v1");
            all.add("scenario.multi-topic-subscription.v1");
            all.add("scenario.fetch-session-continuity.v1");
            all.add("scenario.topic-lifecycle.v1");
            all.add("scenario.admin-exchange.v1");
            all.add("scenario.assert.fault-window.v1");
            all.add("scenario.fetch-session-evidence.v1");
            all.add("scenario.fetch-leader-transition.v1");
            all.add("scenario.fetch-session-windows.v1");
            all.add("scenario.native-producer-identity.v1");
            all.add("scenario.transactional-offset-stability.v1");
            all.add("scenario.transaction-expiry.v1");
            all.add("scenario.transaction-recovery.v1");
            all.add("scenario.coordinator-discovery.v1");
            all.add("scenario.group-coordinator-binding.v1");
            all.add("scenario.batch-offset-fetch.v1");
            all.add("scenario.partitioned-offsets.v1");
            all.add("scenario.transaction-coordinator-placement.v1");
            all.add("scenario.transaction-coordinator.v1");
            all.add("scenario.multi-topic-readback.v1");
            all.add("scenario.native-consumer.v1");
            all.add("scenario.wire-topic-id-fetch.v1");
            all.add("scenario.wire-metadata.v1");
            all.add("scenario.direct-fetch-ready.v1");
            all.add("scenario.disarm-fault.v1");
            all.add("scenario.produce-recovery-profile.v1");
            all.add("scenario.assert.partition-response-window.v1");
            all.add("scenario.assert.group-partition-response-window.v1");
            all.add("scenario.assert.connection-count.v1");
            all.add("scenario.manual-group-consumer.v1");
            all.add("scenario.keyed-actor-records.v1");
            all.add("scenario.native-consumer-offsets.v1");
            all.add("scenario.native-producer.v1");
            all.add("scenario.assert.closed-count-window.v1");
            all.add("scenario.assert.named-topic-count.v1");
            all.add("scenario.sever-held-response.v1");
            all.add("scenario.assert.count-window.v1");
            all.add("scenario.producer-outcomes.v1");
            all.add("scenario.await-hold.v1");
            all.add("scenario.assert.group-churn.v1");
            all.add("scenario.assert.partition-count.v1");
            all.add("scenario.assert.count-range.v1");
            all.add("scenario.assert.response-error-count.v1");
            all.add("scenario.catalogue.instantiate.v1");
            all.add(FEATURE_CATALOGUE_DESCRIPTORS);
            all.add(FEATURE_COMPOSE);
            all.add(FEATURE_INSERTION_SLOTS);
            all.add(FEATURE_DERIVATION);
            // Advertised only when this host actually has a locally installed provider to run on.
            if (!managed.descriptors().isEmpty()) all.add(FEATURE_MANAGED);
            all.add("scenario.definition-features.v1");
            all.add("scenario.evidence.v1");
            all.add("scenario.assert.retry-identity.v1");
            all.add("scenario.assert.retry-identity.v2");
            all.add("scenario.assert.exact-log.v1");
            all.add(ActorReadReports.FEATURE);
            all.add(ClientOperationReports.FEATURE);
            all.add(ClientOperationReports.TRANSACTION_FEATURE);
            all.add(studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.TOPIC_ADDRESSING);
            all.add(studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.STATE_INVARIANTS);
            all.add(studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.EXACT_WIRE_VERSIONS);
            all.add(ActorWireReports.FEATURE);
            all.add(studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.ACTION_ANSWERS);
            all.add("scenario.assert.offset-commit-retry.v1");
            all.add("scenario.assert.topology-recovery.v1");
        }
        return List.copyOf(all);
    }

    private static io.grpc.StatusRuntimeException noHolds() {
        return RemoteErrors.unsupportedFeatures(List.of(FEATURE_HOLD));
    }

    /** Whether this host serves the fault API (B5). A host that does not is exactly the surface before it. */
    public boolean faults() {
        return faults;
    }

    public String instanceId() {
        return instanceId;
    }

    public HostLimits limits() {
        return limits;
    }

    public Set<String> backends() {
        return registry.names();
    }

    // ---- admission checks (before any change) -------------------------------------------------------------------

    /** The principal's credential, for calls that are the principal's. */
    public void authenticatePrincipal(byte[] secret) {
        if (!principal.accepts(secret)) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED, "the credential is missing or not the principal's");
        }
    }

    /** A request that names another host instance is refused: the host never infers that an earlier operation happened. */
    public void checkInstance(String stated) {
        if (!stated.isEmpty() && !stated.equals(instanceId)) {
            throw RemoteErrors.refusal(
                    RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED,
                    "the request names host instance " + stated + " but this host is " + instanceId
                            + "; sessions of the earlier instance are gone and nothing is inferred about its operations");
        }
    }

    /** Tier 3: a feature the client requires that this host lacks is refused before any change. */
    public void checkFeatures(List<String> required) {
        List<String> missing = new ArrayList<>();
        List<String> implemented = features();
        for (String feature : required) {
            if (!implemented.contains(feature)) {
                missing.add(feature);
            }
        }
        if (!missing.isEmpty()) {
            throw RemoteErrors.unsupportedFeatures(missing);
        }
    }

    /**
     * A session's credential, for everything inside the session. A session that does not exist and a credential that is
     * not its own are the same refusal, so the call is no existence oracle.
     */
    public HostSession authorised(String sessionId, byte[] secret) {
        HostSession session;
        synchronized (lock) {
            session = sessions.get(sessionId);
        }
        Verifier verifier = session == null ? Verifier.sha256Of(new byte[0]) : session.verifier();
        boolean accepted = verifier.accepts(secret);
        if (session == null || !accepted) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such session, or not yours");
        }
        return session;
    }

    // ---- create ---------------------------------------------------------------------------------------------------

    /** What a create request asks for, validated and converted before anything is reserved. */
    public record CreateAsk(
            String key, String backend, Map<String, String> options, ClusterRequest request, Verifier session,
            Verifier recovery, String fingerprint) {}

    public CreateAsk validate(RemoteProto.CreateSessionRequest request) {
        if (request.getIdempotencyKey().isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        if (!request.hasSessionCredentialVerifier()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the session credential verifier is required: it is what confers rights within the session");
        }
        Verifier session = verifier(request.getSessionCredentialVerifier(), "session credential verifier");
        Verifier recovery = request.hasRecoveryVerifier() ? verifier(request.getRecoveryVerifier(), "recovery verifier") : null;
        if (recovery != null && recovery.sameAs(session)) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the recovery verifier is the session credential verifier: a credential that reads the terminal record of a "
                            + "session must not also be the one that has every right within it");
        }
        if (!registry.names().contains(request.getBackend())) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "no backend named '" + request.getBackend() + "'; available: " + registry.names());
        }
        ClusterRequest cluster;
        try {
            cluster = clusterRequest(request);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "the request is not valid: " + bad.getMessage());
        }
        return new CreateAsk(
                request.getIdempotencyKey(),
                request.getBackend(),
                new TreeMap<>(request.getBackendOptionsMap()),
                cluster,
                session,
                recovery,
                Fingerprint.ofCreate(request));
    }

    private static Verifier verifier(RemoteProto.CredentialVerifier wire, String what) {
        if (!Verifier.knows(wire.getAlgorithm())) {
            throw RemoteErrors.unsupportedFeatures(List.of("credential." + wire.getAlgorithm()));
        }
        if (wire.getDigest().size() != 32) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "the " + what + " is not a sha-256 digest");
        }
        return new Verifier(wire.getAlgorithm(), wire.getDigest().toByteArray());
    }

    private static ClusterRequest clusterRequest(RemoteProto.CreateSessionRequest request) {
        if (!request.hasSpecification()) {
            throw new IllegalArgumentException("the cluster specification names no Kafka release");
        }
        ClusterRequest cluster = ClusterRequest.of(specification(request.getSpecification()));
        Set<CapabilityId> declared = new TreeSet<>(java.util.Comparator.comparing(CapabilityId::value));
        for (String id : request.getDeclaredCapabilityIdsList()) {
            declared.add(new CapabilityId(id));
        }
        return cluster.requiring(declared.toArray(new CapabilityId[0]));
    }

    /**
     * The domain specification of a wire cluster specification, shared by a session's creation and a scenario definition.
     *
     * @throws IllegalArgumentException if it does not state a cluster (no Kafka release, no brokers, a bad topic)
     */
    /** The domain's endpoints for the wire's; an empty message is the default (loopback). */
    static BrokerEndpoints endpoints(RemoteProto.EndpointSpec wire) {
        String bind = wire.getBindHost().isEmpty() ? BrokerEndpoints.LOOPBACK.bindHost() : wire.getBindHost();
        String advertised = wire.getAdvertisedHost().isEmpty() ? bind : wire.getAdvertisedHost();
        return new BrokerEndpoints(
                bind, advertised, wire.getBasePort() == 0 ? java.util.OptionalInt.empty() : java.util.OptionalInt.of(wire.getBasePort()));
    }

    static ClusterSpecification specification(RemoteProto.ClusterSpec spec) {
        if (!spec.hasKafkaRelease()) {
            throw new IllegalArgumentException("the cluster specification names no Kafka release");
        }
        List<TopicSpec> topics = new ArrayList<>();
        for (RemoteProto.TopicSpec topic : spec.getTopicsList()) {
            topics.add(new TopicSpec(topic.getName(), topic.getPartitions(), topic.getConfigsMap()));
        }
        KafkaTarget target = new KafkaTarget(
                new KafkaRelease(spec.getKafkaRelease().getMajor(), spec.getKafkaRelease().getMinor()), spec.getBrokerSettingsMap());
        BrokerEndpoints endpoints = spec.hasEndpoints() ? endpoints(spec.getEndpoints()) : BrokerEndpoints.LOOPBACK;
        TopicAutoCreation auto = TopicAutoCreation.DISABLED;
        if (spec.hasTopicAutoCreation() && spec.getTopicAutoCreation().getEnabled()) {
            auto = TopicAutoCreation.enabled(spec.getTopicAutoCreation().getPartitions());
        }
        ClusterSpecification cluster = new ClusterSpecification(spec.getBrokers(), topics, target, endpoints, auto);
        // WRITE-ONLY secrets are read here, once, into the domain value the backend gets; nothing below keeps the wire message.
        return spec.hasSecurity() ? cluster.withSecurity(RemoteSecurity.toDomain(spec.getSecurity())) : cluster;
    }

    /**
     * Creates a session, once per key. Admission (the lookup, the cap and the reservation) is one step under the lock;
     * the backend is called after it, outside the lock.
     */
    public RemoteProto.Operation create(CreateAsk ask) {
        OperationRecord record;
        synchronized (lock) {
            OperationRecord existing = creations.get(ask.key());
            if (existing != null) {
                if (!existing.fingerprint().equals(ask.fingerprint())) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST,
                            "the idempotency key '" + ask.key() + "' was used for a different request; nothing was changed");
                }
                return existing.operation();
            }
            if (closing) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                        "the host is shutting down; no session was created");
            }
            if (creations.size() >= limits.maxSessionsCreatedPerPrincipal()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                        .setKind(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED)
                        .setHint("this principal has created " + creations.size() + " sessions, the host's lifetime limit; "
                                + "records are never evicted, so a new key is refused (the limit is per host lifetime)")
                        .build());
            }
            record = new OperationRecord(ask.key(), ask.fingerprint());
            creations.put(ask.key(), record);
            opening++;
        }
        try {
            return record.settle(execute(ask));
        } finally {
            synchronized (lock) {
                opening--;
                lock.notifyAll();
            }
        }
    }

    private RemoteProto.Operation.Builder execute(CreateAsk ask) {
        RemoteProto.Operation.Builder operation = RemoteProto.Operation.newBuilder().setIdempotencyKey(ask.key());
        ClusterOpening opening;
        try {
            opening = KestrelBootstrap.openCluster(registry, ask.backend(), ask.options()).open(ask.request());
        } catch (IllegalArgumentException refused) {
            // The backend refused its options or the registry its name: nothing was opened.
            return failed(operation, RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, refused.getMessage());
        } catch (BackendError.Closed closed) {
            return failed(operation, RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, closed.getMessage());
        } catch (BackendError e) {
            return unresolvedOrFailed(operation, e);
        } catch (RuntimeException e) {
            // Whether a backend session was started cannot be told, and it is not guessed: effect unknown.
            return operation.setState(RemoteProto.OperationState.UNRESOLVED)
                    .setError(RemoteProto.ErrorDetail.newBuilder()
                            .setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                            .setUnresolvedCause(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_BACKEND_REPORTED)
                            .setHint("opening the cluster failed unexpectedly (" + e.getClass().getSimpleName() + ": "
                                    + e.getMessage() + "); whether a backend session was started is unknown"));
        }
        RemoteProto.CreateSessionResult.Builder result = RemoteProto.CreateSessionResult.newBuilder();
        if (opening instanceof ClusterOpening.Opened opened) {
            ClusterHandle handle = opened.handle();
            String id = "s-" + UUID.randomUUID();
            HostSession session = new HostSession(id, handle, ask.session(), ask.recovery());
            try {
                RemoteProto.Opened.Builder wire = RemoteProto.Opened.newBuilder().setSessionId(id);
                RemoteProto.OpenedSecurity publicSecurity = RemoteSecurity.opened(ask.request().cluster().security());
                if (publicSecurity != null) {
                    wire.setSecurity(publicSecurity);
                }
                handle.bootstrapEndpoints().addresses().forEach(wire::addBootstrapServers);
                handle.witnessEndpoints().ifPresent(witness -> witness.addresses().forEach(wire::addWitnessBootstrapServers));
                handle.capabilities().supported().stream().map(CapabilityId::value).sorted().forEach(wire::addCapabilityIds);
                synchronized (lock) {
                    if (!closing) {
                        sessions.put(id, session);
                        result.setOpened(wire);
                        return operation.setState(RemoteProto.OperationState.SUCCEEDED).setCreateSession(result);
                    }
                }
            } catch (RuntimeException metadataFailure) {
                RuntimeException releaseFailure = releaseUnpublished(session);
                if (releaseFailure != null) metadataFailure.addSuppressed(releaseFailure);
                return operation.setState(RemoteProto.OperationState.SUCCEEDED).setCreateSession(result.setInfrastructureError(
                        RemoteProto.InfrastructureError.newBuilder().setDetail("session metadata failed before publication: " + metadataFailure
                                + (releaseFailure == null ? "" : "; release failed: " + releaseFailure))));
            }
            // An opening admitted before shutdown but not yet published still belongs to this call.
            RuntimeException releaseFailure = releaseUnpublished(session);
            if (releaseFailure == null) {
                result.setCancelled(RemoteProto.Cancelled.newBuilder().setDetail("the host closed during session creation"));
            } else {
                result.setInfrastructureError(RemoteProto.InfrastructureError.newBuilder()
                        .setDetail("the host closed during session creation; release failed: " + releaseFailure));
            }
        } else if (opening instanceof ClusterOpening.Unsupported unsupported) {
            RemoteProto.Unsupported.Builder wire = RemoteProto.Unsupported.newBuilder()
                    .setStage(unsupported.stage() == UnsupportedStage.PREFLIGHT
                            ? RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT
                            : RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_RUNTIME)
                    .setDetail(unsupported.detail());
            unsupported.missing().stream().map(CapabilityId::value).sorted().forEach(wire::addMissingCapabilityIds);
            result.setUnsupported(wire);
        } else if (opening instanceof ClusterOpening.Inapplicable inapplicable) {
            result.setInapplicable(RemoteProto.Inapplicable.newBuilder().setDetail(inapplicable.detail()));
        } else if (opening instanceof ClusterOpening.Cancelled cancelled) {
            result.setCancelled(RemoteProto.Cancelled.newBuilder().setDetail(cancelled.detail()));
        } else if (opening instanceof ClusterOpening.InfrastructureError error) {
            result.setInfrastructureError(RemoteProto.InfrastructureError.newBuilder().setDetail(error.detail()));
        } else {
            // A way of ending an opening this host does not know: never read as an opening.
            return failed(operation, RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                    "opening a cluster ended in " + opening.getClass().getSimpleName() + ", which this host does not map");
        }
        return operation.setState(RemoteProto.OperationState.SUCCEEDED).setCreateSession(result);
    }

    /** The registry and host retain ownership if an unpublished handle cannot be released. */
    private RuntimeException releaseUnpublished(HostSession session) {
        try {
            session.handle().close();
            return null;
        } catch (RuntimeException failure) {
            synchronized (lock) {
                sessions.put(session.id(), session);
                if (closing) lateReleaseFailures.add(failure);
            }
            return failure;
        }
    }

    // ---- lifecycle: close and finish ------------------------------------------------------------------------------

    /**
     * A lifecycle command of a session, once per key. A key reused for another lifecycle command is refused; closing an
     * already closed session returns the established state under a new key without consuming a regular record.
     */
    public RemoteProto.Operation lifecycle(HostSession session, String key, boolean finish) {
        if (key.isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        String fingerprint = (finish ? "finish:" : "close:") + session.id();
        OperationRecord record;
        synchronized (session) {
            OperationRecord existing = session.operations().get(key);
            if (existing != null) {
                if (!existing.fingerprint().equals(fingerprint)) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST,
                            "the idempotency key '" + key + "' was used for a different request; nothing was changed");
                }
                return existing.operation();
            }
            if (!finish && session.ended()) {
                // The established state is answered under a previously unseen key statelessly: no record is inserted and no
                // quota is consumed, so repeated closes cannot grow the map past its cap. A recorded key was validated
                // above; this key is not readable afterwards (Operation.Get is NOT_FOUND), which is the cost of not
                // remembering it.
                return RemoteProto.Operation.newBuilder()
                        .setIdempotencyKey(key)
                        .setState(RemoteProto.OperationState.SUCCEEDED)
                        .setCloseSession(RemoteProto.CloseSessionResult.newBuilder().setEnd(RemoteProto.SessionEnd.SESSION_END_CLOSED))
                        .build();
            }
            // The session's lifecycle conflict boundary (ADR-0017 section 7): one command at a time. A refusal creates no
            // record, and the same key is the retry that reads the operation as it stands.
            if (session.lifecycleInFlight() != null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                        .setKind(RemoteProto.ErrorKind.ERROR_KIND_BUSY)
                        .setRetryable(true)
                        .setHint("lifecycle command '" + session.lifecycleInFlight() + "' is in flight on this session; "
                                + "nothing was changed, retry with the same key")
                        .build());
            }
            // After a lifecycle command whose effect is unknown only a close (a termination) is admitted: the cluster may
            // be released or not, and a finish would ask for a trace of a state nobody knows.
            if (finish && session.unresolved()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT,
                        "an earlier lifecycle command of this session ended with an unknown effect; only a close under a new "
                                + "key is admitted until one succeeds");
            }
            boolean termination = !finish;
            if (!termination && session.operations().size() >= limits.maxOperationRecordsPerSession()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED,
                        "the session holds " + session.operations().size() + " operation records, the limit; a close of an open "
                                + "session is still admitted, and every recorded key is still answered");
            }
            record = new OperationRecord(key, fingerprint);
            session.operations().put(key, record);
            session.lifecycleInFlight(key);
        }
        try {
            return record.settle(executeLifecycle(session, key, finish));
        } finally {
            synchronized (session) {
                session.lifecycleInFlight(null);
            }
        }
    }

    private RemoteProto.Operation.Builder executeLifecycle(HostSession session, String key, boolean finish) {
        RemoteProto.Operation.Builder operation = RemoteProto.Operation.newBuilder().setIdempotencyKey(key);
        try {
            if (finish) {
                FinishedTrace trace = session.handle().finish();
                session.markEnded();
                operation.setState(RemoteProto.OperationState.SUCCEEDED).setFinishSession(finishResult(trace));
            } else {
                session.handle().close();
                session.markEnded();
                operation.setState(RemoteProto.OperationState.SUCCEEDED)
                        .setCloseSession(RemoteProto.CloseSessionResult.newBuilder().setEnd(RemoteProto.SessionEnd.SESSION_END_CLOSED));
            }
        } catch (BackendError e) {
            // The release failed: the handle stays open and the backend may still hold the session. The effect is not
            // known to be absent, so it is reconciled by asking, and a close with a new key may be sent again.
            unresolvedOrFailed(operation, e);
        } catch (RuntimeException e) {
            operation.setState(RemoteProto.OperationState.UNRESOLVED)
                    .setError(RemoteProto.ErrorDetail.newBuilder()
                            .setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                            .setUnresolvedCause(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_BACKEND_REPORTED)
                            .setHint("releasing the cluster failed unexpectedly (" + e.getClass().getSimpleName() + ": " + e.getMessage() + ")"));
        }
        synchronized (session) {
            session.unresolved(operation.getState() == RemoteProto.OperationState.UNRESOLVED
                    || (session.unresolved() && operation.getState() != RemoteProto.OperationState.SUCCEEDED));
        }
        return operation;
    }

    private RemoteProto.FinishSessionResult finishResult(FinishedTrace trace) {
        RemoteProto.FinishSessionResult.Builder result = RemoteProto.FinishSessionResult.newBuilder();
        if (trace instanceof FinishedTrace.Complete complete) {
            List<ScenarioEvent> events = complete.trace().events();
            if (events.size() > limits.maxFinishEvents()) {
                // Never a shortened "complete": the trace is reported as what it is, one that cannot be carried.
                return result.setIncomplete(RemoteProto.IncompleteTrace.newBuilder()
                        .setReason(RemoteProto.IncompleteReason.INCOMPLETE_REASON_TOO_LARGE_FOR_MESSAGE)).build();
            }
            RemoteProto.CompleteTrace.Builder wire = RemoteProto.CompleteTrace.newBuilder();
            events.forEach(event -> wire.addEvents(RemoteEvents.toWire(event)));
            RemoteProto.FinishSessionResult carried = result.setComplete(wire).build();
            if (carried.getSerializedSize() > limits.maxFinishBytes()) {
                // Too large to be carried and so to be read back by Operations.Get: reported as what it is, never shortened.
                return RemoteProto.FinishSessionResult.newBuilder().setIncomplete(RemoteProto.IncompleteTrace.newBuilder()
                        .setReason(RemoteProto.IncompleteReason.INCOMPLETE_REASON_TOO_LARGE_FOR_MESSAGE)).build();
            }
            return carried;
        }
        FinishedTrace.Incomplete incomplete = (FinishedTrace.Incomplete) trace;
        RemoteProto.IncompleteTrace.Builder wire = RemoteProto.IncompleteTrace.newBuilder().setReason(reason(incomplete.reason()));
        if (incomplete.prefix().size() <= limits.maxFinishEvents()) {
            incomplete.prefix().forEach(event -> wire.addPrefix(RemoteEvents.toWire(event)));
        }
        RemoteProto.FinishSessionResult carried = result.setIncomplete(wire).build();
        if (carried.getSerializedSize() > limits.maxFinishBytes()) {
            // The prefix is evidence, not the verdict: dropped whole rather than shortened, the reason kept.
            return result.setIncomplete(wire.clearPrefix()).build();
        }
        return carried;
    }

    private static RemoteProto.IncompleteReason reason(FinishedTrace.Reason reason) {
        switch (reason) {
            case LOST:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_LOST;
            case GAP:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_GAP;
            case NO_COMPLETION:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_NO_COMPLETION;
            case CANCELLED:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_CANCELLED;
            case CLOSED_BEFORE_FINISH:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_CLOSED_BEFORE_FINISH;
            case INFRASTRUCTURE:
                return RemoteProto.IncompleteReason.INCOMPLETE_REASON_INFRASTRUCTURE;
            default:
                throw new IllegalStateException("unmapped incomplete reason " + reason);
        }
    }

    // ---- operations -------------------------------------------------------------------------------------------------

    public RemoteProto.Operation operationOfCreation(String key) {
        synchronized (lock) {
            OperationRecord record = creations.get(key);
            if (record == null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such operation, or not yours");
            }
            return record.operation();
        }
    }

    /**
     * The session scope of {@code Operations.Get} (ADR-0017 section 5, #205): the session's own credential reads any of its
     * records; the registered recovery credential reads only the retained terminal close or finish operation of a session
     * that has ended, and nothing else. A session that does not exist, a credential that is neither, a recovery credential
     * with nothing terminal to read and a record that is not a terminal lifecycle operation are all the same refusal.
     */
    public RemoteProto.Operation operationOfSessionOrRecovery(String sessionId, byte[] secret, String key) {
        HostSession session;
        synchronized (lock) {
            session = sessions.get(sessionId);
        }
        Verifier none = Verifier.sha256Of(new byte[0]);
        boolean owner = (session == null ? none : session.verifier()).accepts(secret);
        boolean recovering = session != null && session.recovery() != null && session.recovery().accepts(secret);
        if (session != null && owner) {
            return operationOfSession(session, key);
        }
        if (session != null && recovering && session.ended()) {
            synchronized (session) {
                OperationRecord record = session.operations().get(key);
                if (record != null && isTerminalLifecycle(record.operation())) {
                    return record.operation();
                }
            }
        }
        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such session, or not yours");
    }

    private static boolean isTerminalLifecycle(RemoteProto.Operation operation) {
        if (operation.getState() != RemoteProto.OperationState.SUCCEEDED) {
            return false;
        }
        return operation.getResultCase() == RemoteProto.Operation.ResultCase.CLOSE_SESSION
                || operation.getResultCase() == RemoteProto.Operation.ResultCase.FINISH_SESSION;
    }

    public RemoteProto.Operation operationOfSession(HostSession session, String key) {
        synchronized (session) {
            OperationRecord record = session.operations().get(key);
            if (record == null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such operation, or not yours");
            }
            return record.operation();
        }
    }

    // ---- state witnesses (B4b) ---------------------------------------------------------------------------------

    /**
     * Reads one witness: a read, so it reserves nothing, creates no operation record and takes no conflict boundary, and
     * repeating it is always safe. The session's own port decides what it can substantiate: a kind or a guarantee it does
     * not advertise is refused (unsupported, with the missing ids), an unknown partition is not found, and after the
     * release the handle is closed. What comes back is checked against the request before it is trusted: a witness that
     * is not the answer to the question, or that gives less than was asked, is an infrastructure failure and never a
     * weaker witness presented as the one requested.
     */
    public RemoteProto.StateWitness readState(HostSession session, RemoteProto.ReadStateRequest request) {
        if (session.ended()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
        }
        StateRequest ask = RemoteWitnesses.toDomain(request);
        StateSnapshot snapshot;
        try {
            snapshot = session.handle().state().snapshot(ask);
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
        if (!snapshot.query().equals(ask.query()) || !snapshot.guarantee().satisfies(ask.minimum())) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                    "the backend answered a different question or gave a weaker guarantee than the request required ("
                            + snapshot.guarantee().id() + " for a minimum of " + ask.minimum().id() + "); nothing is passed on");
        }
        RemoteProto.StateWitness witness = RemoteWitnesses.toWire(snapshot);
        if (witness.getSerializedSize() > limits.maxWitnessBytes()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED,
                    "the witness is " + witness.getSerializedSize() + " bytes, over the host limit of " + limits.maxWitnessBytes()
                            + "; ask for less (a smaller max_records or fewer partitions). It is never shortened.");
        }
        return witness;
    }

    // ---- faults (B5) -------------------------------------------------------------------------------------------

    /** The seam between the admission of a fault mutation and the work it does: what it needs checked, under the lock, first. */
    private interface Admission {
        void check();
    }

    /**
     * A fault mutation of a session, once per key: the key, the retained record and the semantic fingerprint are those of
     * every other command. Admission (the record lookup, the session's state, the conflict boundary, the cap and the
     * reservation) is one step under the session's monitor, before the backend is called; the work runs after it, outside
     * every lock, and a refusal creates no record. {@code rule} is the boundary the command takes (the rule id), or null for
     * a command on every rule.
     */
    private RemoteProto.Operation mutate(
            HostSession session, String key, String fingerprint, String rule, boolean needsRule, Admission admission,
            java.util.function.Supplier<RemoteProto.Operation.Builder> work) {
        if (key.isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        OperationRecord record;
        synchronized (session) {
            OperationRecord existing = session.operations().get(key);
            if (existing != null) {
                if (!existing.fingerprint().equals(fingerprint)) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST,
                            "the idempotency key '" + key + "' was used for a different request; nothing was changed");
                }
                return existing.operation();
            }
            if (session.ended()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
            }
            // A close or finish in flight owns the session's lifecycle boundary.
            if (session.lifecycleInFlight() != null) {
                throw busy("lifecycle command '" + session.lifecycleInFlight() + "' is in flight on this session");
            }
            if (needsRule && session.unresolvedFaults().contains(rule)) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT,
                        "an earlier command on rule '" + rule + "' ended with an unknown effect; its boundary is held until the "
                                + "session ends (disarming everything is still admitted)");
            }
            if (session.faultsAllInFlight()) {
                throw busy("a disarm of every rule is in flight on this session");
            }
            if (needsRule ? session.faultsInFlight().contains(rule) : !session.faultsInFlight().isEmpty()) {
                throw busy(needsRule ? "another command on rule '" + rule + "' is in flight" : "a command on a rule is in flight");
            }
            admission.check();
            if (session.operations().size() >= limits.maxOperationRecordsPerSession()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED,
                        "the session holds " + session.operations().size() + " operation records, the limit; a close of an open "
                                + "session is still admitted, every recorded key is still answered, and waits and reads are free");
            }
            record = new OperationRecord(key, fingerprint);
            session.operations().put(key, record);
            if (needsRule) {
                session.faultsInFlight().add(rule);
            } else {
                session.faultsAllInFlight(true);
            }
        }
        RemoteProto.Operation.Builder outcome;
        try {
            outcome = work.get();
        } catch (BackendError e) {
            outcome = unresolvedOrFailed(RemoteProto.Operation.newBuilder().setIdempotencyKey(key), e);
        } catch (RuntimeException e) {
            // Any other exception after dispatch (an IllegalStateException included) says nothing about whether the backend
            // installed or removed a rule, and a rollback may itself have failed: the effect is unknown, never a definite
            // failure. A duplicate rule id is established before dispatch (the admission check), never inferred from here.
            outcome = RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                    .setState(RemoteProto.OperationState.UNRESOLVED)
                    .setError(RemoteProto.ErrorDetail.newBuilder()
                            .setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                            .setUnresolvedCause(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_BACKEND_REPORTED)
                            .setHint("the fault command failed unexpectedly (" + e.getClass().getSimpleName() + ": " + e.getMessage()
                                    + "); whether it took effect is unknown"));
        }
        synchronized (session) {
            if (needsRule) {
                session.faultsInFlight().remove(rule);
                if (outcome.getState() == RemoteProto.OperationState.UNRESOLVED) {
                    // The effect is unknown: nothing infers that the rule is not armed, so its boundary is held until the
                    // session ends. Recorded in the same step that releases the in-flight mark, so nothing slips between.
                    session.unresolvedFaults().add(rule);
                }
            } else {
                session.faultsAllInFlight(false);
            }
        }
        return record.settle(outcome);
    }

    private static io.grpc.StatusRuntimeException busy(String why) {
        return RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                .setKind(RemoteProto.ErrorKind.ERROR_KIND_BUSY)
                .setRetryable(true)
                .setHint(why + "; nothing was changed, retry with the same key")
                .build());
    }

    /** A rule the host cannot honour is refused before any change, naming what is missing (ADR-0004: never weaken). */
    private static void requireCapabilities(HostSession session, FaultRule rule) {
        java.util.TreeSet<String> missing = new java.util.TreeSet<>();
        for (CapabilityId needed : rule.requiredCapabilities()) {
            if (!session.handle().capabilities().supports(needed)) {
                missing.add(needed.value());
            }
        }
        if (!missing.isEmpty()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                    .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                    .setHint("this session does not advertise what the rule needs; nothing was armed")
                    .addAllMissingCapabilityIds(missing)
                    .build());
        }
    }

    private static void requireOpen(HostSession session) {
        if (session.ended()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
        }
    }

    public RemoteProto.Operation arm(HostSession session, RemoteProto.ArmFaultRequest request) {
        FaultRule rule = RemoteFaults.toDomain(request.getRule(), holds);
        String key = request.getIdempotencyKey();
        String id = rule.id().value();
        return mutate(session, key, Fingerprint.ofArm(session.id(), request.getRule()), id, true,
                () -> {
                    requireCapabilities(session, rule);
                    List<RuleId> armed;
                    try {
                        armed = session.handle().faults().armed();
                    } catch (BackendError.Closed closed) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
                    }
                    if (armed.contains(rule.id()) || connectionRuleArmed(session, id)) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS,
                                "rule '" + id + "' is already armed in this session; nothing was changed");
                    }
                },
                () -> {
                    FaultHandle handle = session.handle().faults().arm(rule);
                    synchronized (session) {
                        session.faults().put(id, handle);
                        if (rule.action() instanceof RuleAction.HoldRequest || rule.action() instanceof RuleAction.WithholdResponse) {
                            session.holdRules().add(id);
                        } else {
                            session.holdRules().remove(id);
                        }
                    }
                    RemoteProto.ArmFaultResult.Builder result = RemoteProto.ArmFaultResult.newBuilder().setRuleId(id);
                    handle.replayCursor().ifPresent(sequence -> result.setReplayCursor(Cursors.of(sequence)));
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED).setArmFault(result);
                });
    }

    public RemoteProto.Operation disarm(HostSession session, RemoteProto.DisarmFaultRequest request) {
        String ruleId = request.getRuleId();
        String key = request.getIdempotencyKey();
        return mutate(session, key, Fingerprint.ofDisarm(session.id(), ruleId), ruleId, true,
                () -> faultOf(session, ruleId),
                () -> {
                    faultOf(session, ruleId).disarm();
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED)
                            .setDisarmFault(RemoteProto.DisarmFaultResult.newBuilder().setRuleId(ruleId));
                });
    }

    public RemoteProto.Operation disarmAll(HostSession session, RemoteProto.DisarmAllFaultsRequest request) {
        String key = request.getIdempotencyKey();
        FaultLifecycle.Scope scope = scopeOf(request.getScope());
        if (scope != FaultLifecycle.Scope.REQUEST_RULES) {
            // A scope beyond the request rules is a feature of its own: a caller that names one must have required it, so an older
            // host never reads the field as "request rules only" and reports that nothing is armed.
            if (!request.getRequiredFeaturesList().contains(FEATURE_DISARM_SCOPE)) {
                throw RemoteErrors.unsupportedFeatures(List.of(FEATURE_DISARM_SCOPE));
            }
            if (!faults) {
                throw RemoteErrors.unsupportedFeatures(List.of("fault.connection.v1"));
            }
        }
        return mutate(session, key, Fingerprint.ofDisarmAll(session.id(), scope), null, false, () -> {}, () -> {
            FaultLifecycle.DisarmReport report = session.handle().faults().disarmAll(scope);
            synchronized (session) {
                for (RuleId disarmed : report.disarmed()) {
                    HostSession.ConnectionEntry entry = session.connectionRules().get(disarmed.value());
                    if (entry != null) {
                        entry.disarmed(true);
                    }
                }
            }
            RemoteProto.DisarmAllFaultsResult.Builder result = RemoteProto.DisarmAllFaultsResult.newBuilder();
            report.disarmed().forEach(id -> result.addDisarmed(id.value()));
            new TreeMap<>(report.residual().entrySet().stream()
                    .collect(java.util.stream.Collectors.toMap(e -> e.getKey().value(), java.util.Map.Entry::getValue)))
                    .forEach((id, why) -> result.addResidual(RemoteProto.ResidualFault.newBuilder().setRuleId(id).setReason(why)));
            return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                    .setState(RemoteProto.OperationState.SUCCEEDED).setDisarmAllFaults(result);
        });
    }

    /** The scope a disarm-all names: not set is the request rules, as the call was before it had one; an unknown value is refused. */
    private static FaultLifecycle.Scope scopeOf(RemoteProto.FaultScope wire) {
        switch (wire) {
            case FAULT_SCOPE_UNSPECIFIED:
            case FAULT_SCOPE_REQUEST_RULES:
                return FaultLifecycle.Scope.REQUEST_RULES;
            case FAULT_SCOPE_CONNECTION_RULES:
                return FaultLifecycle.Scope.CONNECTION_RULES;
            case FAULT_SCOPE_ALL:
                return FaultLifecycle.Scope.ALL;
            default:
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "a disarm-all names the family it covers (request rules, connection rules or all), got " + wire);
        }
    }

    /**
     * Releases what a hold rule holds now (C2b). A mutation like every other: key, retained result, the rule's
     * conflict boundary. A rule that was never armed, and one that was disarmed (a handle is the lifetime of one arming, so
     * it is never asked to release what a later arming of the same id might hold), is NOT_FOUND before any record; a rule
     * that is not a hold rule is INVALID_ARGUMENT. A rule that holds nothing yet is the backend's NOT_FOUND, a failed
     * operation (the effect is known: nothing happened) that can be retried under a new key once the hold exists.
     */
    public RemoteProto.Operation release(HostSession session, RemoteProto.ReleaseHoldRequest request) {
        if (!holds) {
            throw noHolds();
        }
        String ruleId = request.getRuleId();
        String key = request.getIdempotencyKey();
        return mutate(session, key, Fingerprint.ofRelease(session.id(), ruleId), ruleId, true,
                () -> {
                    FaultHandle handle = faultOf(session, ruleId);
                    requireHoldRule(session, ruleId);
                    boolean disarmed;
                    try {
                        disarmed = handle.state() == studio.goodlabs.kafka.kestrel.application.port.in.FaultState.DISARMED;
                    } catch (BackendError e) {
                        throw RemoteErrors.refusal(RemoteErrors.detail(e));
                    }
                    if (disarmed) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND,
                                "rule '" + ruleId + "' was disarmed: a release goes through an armed rule, and what the "
                                        + "disarmed arming held ends with its connection or the session");
                    }
                },
                () -> {
                    List<HoldOutcome> outcomes = faultOf(session, ruleId).release();
                    RemoteProto.ReleaseHoldResult.Builder result = RemoteProto.ReleaseHoldResult.newBuilder().setRuleId(ruleId);
                    for (HoldOutcome outcome : outcomes) {
                        RemoteProto.HoldOutcome.Builder holdOutcome = RemoteProto.HoldOutcome.newBuilder()
                                .setHoldId(outcome.hold().value())
                                .setRequestId(outcome.request().value())
                                .setState(RemoteFaults.toWire(outcome.state()))
                                .setCause(RemoteFaults.toWire(outcome.cause()));
                        outcome.delivery().ifPresent(d -> holdOutcome.setDelivery(RemoteFaults.toWire(d)));
                        result.addHolds(holdOutcome);
                    }
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED).setReleaseHold(result);
                });
    }

    private static void requireHoldRule(HostSession session, String ruleId) {
        synchronized (session) {
            if (!session.holdRules().contains(ruleId)) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "rule '" + ruleId + "' is not a hold rule: only a request hold or a response hold has a hold to release or "
                                + "to wait for");
            }
        }
    }

    /** The handle this session armed for a rule id, or {@code NOT_FOUND}. */
    private static FaultHandle faultOf(HostSession session, String ruleId) {
        synchronized (session) {
            FaultHandle handle = session.faults().get(ruleId);
            if (handle == null) {
                if (session.connectionRules().containsKey(ruleId)) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                            "rule '" + ruleId + "' is a connection rule: it is disarmed, read and waited on through the connection rule calls");
                }
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no rule '" + ruleId + "' was armed in this session");
            }
            return handle;
        }
    }

    /** A read: a bounded wait on one rule, replayed from the cursor arming returned. No key, no record, no boundary. */
    public RemoteProto.WaitFaultResponse waitFault(HostSession session, RemoteProto.WaitFaultRequest request) {
        requireOpen(session);
        if (request.getKind() == RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED && !holds) {
            throw noHolds();
        }
        FaultHandle handle = faultOf(session, request.getRuleId());
        if (request.getTimeoutMillis() == 0 || request.getTimeoutMillis() > limits.maxAwaitMillis()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "timeout_millis must be between 1 and " + limits.maxAwaitMillis() + " (the host's limit)");
        }
        Duration timeout = Duration.ofMillis(request.getTimeoutMillis());
        FaultWait waited;
        try {
            switch (request.getKind()) {
                case FAULT_WAIT_KIND_MATCHED:
                    waited = handle.waitMatched(timeout);
                    break;
                case FAULT_WAIT_KIND_FIRED:
                    waited = handle.waitFired(timeout);
                    break;
                case FAULT_WAIT_KIND_RESOLVED:
                    requireHoldRule(session, request.getRuleId());
                    waited = handle.waitResolved(timeout);
                    break;
                default:
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                            "a wait states what it waits for (matched, fired or, for a hold rule, resolved), got " + request.getKind());
            }
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
        RemoteProto.WaitFaultResponse.Builder response = RemoteProto.WaitFaultResponse.newBuilder();
        if (waited instanceof FaultWait.Fired fired) {
            return response.setFired(RemoteEvents.toWire(fired.event())).build();
        } else if (waited instanceof FaultWait.TimedOut timedOut) {
            return response.setTimedOut(RemoteProto.FaultWaitTimedOut.newBuilder().setHits(timedOut.hits())).build();
        } else if (waited instanceof FaultWait.ObservationFailed failed) {
            RemoteProto.FaultObservationFailed.Builder wire = RemoteProto.FaultObservationFailed.newBuilder()
                    .setDetail(String.valueOf(failed.cause().getMessage()));
            failed.requested().ifPresent(sequence -> wire.setRequestedCursor(Cursors.of(sequence)));
            failed.oldestRetained().ifPresent(sequence -> wire.setOldestRetainedCursor(Cursors.of(sequence)));
            return response.setObservationFailed(wire).build();
        } else if (waited instanceof FaultWait.Released) {
            return response.setReleased(RemoteProto.FaultWaitReleased.getDefaultInstance()).build();
        } else if (waited instanceof FaultWait.Interrupted) {
            Thread.interrupted();
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_CANCELLED, "the wait was interrupted");
        }
        // A way of ending a wait this host does not know is never presented as a fire.
        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                "a wait ended in " + waited.getClass().getSimpleName() + ", which this host does not map");
    }

    /** A read: what one handle has seen. */
    public RemoteProto.FaultStatus faultStatus(HostSession session, RemoteProto.GetFaultRequest request) {
        requireOpen(session);
        FaultHandle handle = faultOf(session, request.getRuleId());
        try {
            RemoteProto.FaultStatus.Builder status = RemoteProto.FaultStatus.newBuilder()
                    .setRuleId(request.getRuleId())
                    .setState(RemoteFaults.toWire(handle.state()))
                    .setHits(handle.hits())
                    .setApplied(handle.applied());
            handle.replayCursor().ifPresent(sequence -> status.setReplayCursor(Cursors.of(sequence)));
            return status.build();
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
    }

    /** A read: the rules armed through this service and not known to be disarmed. */
    public RemoteProto.ListFaultsResponse listFaults(HostSession session) {
        requireOpen(session);
        RemoteProto.ListFaultsResponse.Builder list = RemoteProto.ListFaultsResponse.newBuilder();
        try {
            session.handle().faults().armed(FaultLifecycle.Scope.REQUEST_RULES).forEach(id -> list.addArmedRuleIds(id.value()));
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
        return list.build();
    }

    // ---- connection rules (ADR-0017) ---------------------------------------------------------------------------

    /** Whether the rule id is armed in the connection ledger (armed and not disarmed). */
    private static boolean connectionRuleArmed(HostSession session, String ruleId) {
        synchronized (session) {
            HostSession.ConnectionEntry entry = session.connectionRules().get(ruleId);
            return entry != null && !entry.disarmed();
        }
    }

    private void requireConnectionFaults() {
        if (!faults) {
            throw RemoteErrors.unsupportedFeatures(List.of("fault.connection.v1"));
        }
    }

    /** A rule the backend cannot honour is refused before any change, naming what the session lacks (never weakened). */
    private static void requireCapabilities(HostSession session, studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
        java.util.TreeSet<String> missing = new java.util.TreeSet<>();
        for (CapabilityId needed : rule.required()) {
            if (!session.handle().capabilities().supports(needed)) {
                missing.add(needed.value());
            }
        }
        if (!missing.isEmpty()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                    .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                    .setHint("this session does not advertise what the connection rule needs; nothing was armed")
                    .addAllMissingCapabilityIds(missing)
                    .build());
        }
    }

    /** The connection ledger entry of a rule that is armed, or {@code NOT_FOUND} (never armed, or disarmed). */
    private static HostSession.ConnectionEntry connectionEntry(HostSession session, String ruleId, boolean armedOnly) {
        synchronized (session) {
            HostSession.ConnectionEntry entry = session.connectionRules().get(ruleId);
            if (entry == null || (armedOnly && entry.disarmed())) {
                boolean request = session.faults().containsKey(ruleId);
                throw RemoteErrors.refusal(request ? RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT : RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND,
                        request
                                ? "rule '" + ruleId + "' is a request rule: it is disarmed, read and waited on through the fault calls"
                                : "no connection rule '" + ruleId + "' is armed in this session");
            }
            return entry;
        }
    }

    public RemoteProto.Operation armConnection(HostSession session, RemoteProto.ArmConnectionRuleRequest request) {
        requireConnectionFaults();
        studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule = RemoteConnectionRules.toDomain(request.getRule());
        String key = request.getIdempotencyKey();
        String id = rule.id().value();
        return mutate(session, key, Fingerprint.ofArmConnection(session.id(), request.getRule()), id, true,
                () -> {
                    requireCapabilities(session, rule);
                    List<RuleId> armed;
                    try {
                        armed = session.handle().faults().armed();
                    } catch (BackendError.Closed closed) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
                    }
                    if (armed.contains(rule.id()) || connectionRuleArmed(session, id)) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS,
                                "rule '" + id + "' is already armed in this session; nothing was changed");
                    }
                },
                () -> {
                    studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle armed = session.handle().faults().arm(rule);
                    synchronized (session) {
                        session.connectionRules().put(id, new HostSession.ConnectionEntry(rule, armed.replayCursor(), armed));
                    }
                    RemoteProto.ArmConnectionRuleResult.Builder result = RemoteProto.ArmConnectionRuleResult.newBuilder().setRuleId(id);
                    if (armed.replayCursor().isPresent()) {
                        result.setReplayCursor(Cursors.of(armed.replayCursor().getAsLong()));
                    }
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED).setArmConnectionRule(result);
                });
    }

    /**
     * Executes one cluster mutation, once per key. A mutation the session cannot honour is refused UNSUPPORTED naming what it
     * lacks, before any record and before the backend is called; every other outcome is the operation's.
     */
    public RemoteProto.Operation executeMutation(HostSession session, RemoteProto.ExecuteMutationRequest request) {
        if (!faults) {
            throw RemoteErrors.unsupportedFeatures(List.of("cluster.mutation.v1"));
        }
        studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation = RemoteScenarios.mutation("mutation", request.getMutation(), true);
        String key = request.getIdempotencyKey();
        return mutate(session, key, Fingerprint.ofMutation(session.id(), mutation), CLUSTER_BOUNDARY, true,
                () -> {
                    java.util.TreeSet<String> missing = new java.util.TreeSet<>();
                    for (CapabilityId needed : mutation.requiredCapabilities()) {
                        if (!session.handle().capabilities().supports(needed)) {
                            missing.add(needed.value());
                        }
                    }
                    if (!missing.isEmpty()) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                                .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                                .setHint("this session does not advertise what the mutation needs; nothing was changed")
                                .addAllMissingCapabilityIds(missing)
                                .build());
                    }
                },
                () -> {
                    session.handle().mutations().execute(mutation);
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED)
                            .setExecuteMutation(RemoteProto.ExecuteMutationResult.newBuilder().setKind(mutation.kind()));
                });
    }

    /**
     * Executes one cluster mutation and returns the effect the backend established, once per key, on the same operation ledger,
     * conflict boundary and refusal rules as {@link #executeMutation}. A mutation whose kind the session does not report a result
     * for is refused UNSUPPORTED naming {@code cluster.mutation.result.<kind>} before any record and before the backend is called.
     * The result is the backend's own report of the acknowledged operation, not an independent witness.
     */
    public RemoteProto.Operation executeMutationWithResult(HostSession session, RemoteProto.ExecuteMutationRequest request) {
        if (!faults) {
            throw RemoteErrors.unsupportedFeatures(List.of(FEATURE_MUTATION_RESULTS));
        }
        studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation = RemoteScenarios.mutation("mutation", request.getMutation(), true);
        String key = request.getIdempotencyKey();
        CapabilityId resultCapability = new CapabilityId("cluster.mutation.result." + mutation.kind());
        return mutate(session, key, Fingerprint.ofMutation(session.id(), mutation) + ":with-result", CLUSTER_BOUNDARY, true,
                () -> {
                    java.util.TreeSet<String> missing = new java.util.TreeSet<>();
                    for (CapabilityId needed : mutation.requiredCapabilities()) {
                        if (!session.handle().capabilities().supports(needed)) missing.add(needed.value());
                    }
                    if (!session.handle().capabilities().supports(resultCapability)) missing.add(resultCapability.value());
                    if (!missing.isEmpty()) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                                .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                                .setHint("this session does not advertise what the mutation or its result needs; nothing was changed")
                                .addAllMissingCapabilityIds(missing)
                                .build());
                    }
                },
                () -> {
                    var effect = session.handle().mutations().executeWithResult(mutation);
                    var result = RemoteProto.ExecuteMutationResult.newBuilder().setKind(effect.kind());
                    if (effect instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult.BrokerAdded added) {
                        result.setBrokerAdded(RemoteProto.AddedBrokerEffect.newBuilder().setBrokerId(added.brokerId().value()));
                    } else {
                        result.setApplied(com.google.protobuf.Empty.getDefaultInstance());
                    }
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED).setExecuteMutation(result);
                });
    }

    public RemoteProto.Operation disarmConnection(HostSession session, RemoteProto.DisarmConnectionRuleRequest request) {
        requireConnectionFaults();
        String ruleId = request.getRuleId();
        String key = request.getIdempotencyKey();
        return mutate(session, key, Fingerprint.ofDisarmConnection(session.id(), ruleId), ruleId, true,
                () -> connectionEntry(session, ruleId, true),
                () -> {
                    HostSession.ConnectionEntry entry;
                    synchronized (session) {
                        entry = session.connectionRules().get(ruleId);
                    }
                    entry.handle().disarm();
                    synchronized (session) {
                        entry.disarmed(true);
                    }
                    return RemoteProto.Operation.newBuilder().setIdempotencyKey(key)
                            .setState(RemoteProto.OperationState.SUCCEEDED)
                            .setDisarmConnectionRule(RemoteProto.DisarmConnectionRuleResult.newBuilder().setRuleId(ruleId));
                });
    }

    /** A read: what the host's ledger knows of one connection rule. */
    public RemoteProto.ConnectionRuleStatus connectionRuleStatus(HostSession session, RemoteProto.GetConnectionRuleRequest request) {
        requireConnectionFaults();
        requireOpen(session);
        HostSession.ConnectionEntry entry = connectionEntry(session, request.getRuleId(), false);
        RemoteProto.ConnectionRuleStatus.Builder status = RemoteProto.ConnectionRuleStatus.newBuilder().setRuleId(request.getRuleId());
        synchronized (session) {
            status.setState(entry.disarmed() ? RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_DISARMED
                    : RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_ARMED);
        }
        if (entry.cursor().isPresent()) {
            status.setReplayCursor(Cursors.of(entry.cursor().getAsLong()));
        }
        return status.build();
    }

    /** A read: the connection rules armed through this family and not disarmed. */
    public RemoteProto.ListConnectionRulesResponse listConnectionRules(HostSession session) {
        requireConnectionFaults();
        requireOpen(session);
        RemoteProto.ListConnectionRulesResponse.Builder list = RemoteProto.ListConnectionRulesResponse.newBuilder();
        synchronized (session) {
            session.connectionRules().forEach((id, entry) -> {
                if (!entry.disarmed()) {
                    list.addArmedRuleIds(id);
                }
            });
        }
        return list.build();
    }

    /**
     * A read: a bounded wait for a refused connection of a refuse rule, replayed from the rule's arming. The evidence is a
     * {@code ConnectionClosed(REFUSED)} caused by the rule's {@code RuleArmed}; it is found in two bounded awaits that share
     * one deadline. A stall and a blackhole record nothing when they act, so a wait on one is refused (silence would read as
     * absence). A timeout and a release say nothing about absence.
     */
    public RemoteProto.WaitConnectionRuleResponse waitConnectionRule(HostSession session, RemoteProto.WaitConnectionRuleRequest request) {
        requireConnectionFaults();
        requireOpen(session);
        HostSession.ConnectionEntry entry = connectionEntry(session, request.getRuleId(), false);
        boolean stalled = request.getKind() == RemoteProto.ConnectionRuleWaitKind.CONNECTION_RULE_WAIT_KIND_STALLED;
        if (!stalled && request.getKind() != RemoteProto.ConnectionRuleWaitKind.CONNECTION_RULE_WAIT_KIND_REFUSED) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "a wait states what it waits for (refused or stalled), got " + request.getKind());
        }
        if (request.getTimeoutMillis() == 0 || request.getTimeoutMillis() > limits.maxAwaitMillis()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "timeout_millis must be between 1 and " + limits.maxAwaitMillis() + " (the host's limit)");
        }
        boolean refuses = entry.rule().action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.Refuse;
        if (stalled == refuses) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "rule '" + request.getRuleId() + "' is " + (refuses ? "a refuse rule, whose evidence is a refused connection"
                            : "not a refuse rule, whose evidence is a stalled connection") + ": wait for "
                            + (refuses ? "refused" : "stalled") + ", never for the other, since silence would read as absence");
        }
        if (entry.cursor().isEmpty()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                    .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                    .setHint("observation was not negotiated for this session, so the rule has no arming to replay from")
                    .addMissingCapabilityIds("observation.replay")
                    .build());
        }
        RuleId rule = new RuleId(request.getRuleId());
        long deadline = System.nanoTime() + Duration.ofMillis(request.getTimeoutMillis()).toNanos();
        RemoteProto.WaitConnectionRuleResponse.Builder response = RemoteProto.WaitConnectionRuleResponse.newBuilder();
        try {
            ReplayPosition from = ReplayPosition.from(entry.cursor().getAsLong());
            Awaited armed = session.handle().events().await(
                    new AwaitQuery(from, EventMatch.ofType(EventMatch.Type.RULE_ARMED).withRule(rule)), remaining(deadline));
            if (!(armed instanceof Awaited.Matched armedEvent)) {
                return connectionWaitEnded(response, armed);
            }
            if (stalled) {
                Awaited held = session.handle().events().await(
                        new AwaitQuery(from, EventMatch.ofType(EventMatch.Type.CONNECTION_STALLED).withCausedBy(armedEvent.event().eventId())),
                        remaining(deadline));
                if (held instanceof Awaited.Matched matched) {
                    if (!(matched.event() instanceof ScenarioEvent.ConnectionStalled)) {
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                                "an event caused by the arming of rule '" + request.getRuleId() + "' is not a stalled connection; nothing is passed on");
                    }
                    return response.setStalled(RemoteEvents.toWire(matched.event())).build();
                }
                return connectionWaitEnded(response, held);
            }
            Awaited closed = session.handle().events().await(
                    new AwaitQuery(from, EventMatch.ofType(EventMatch.Type.CONNECTION_CLOSED).withCausedBy(armedEvent.event().eventId())),
                    remaining(deadline));
            if (closed instanceof Awaited.Matched matched) {
                if (!(matched.event() instanceof ScenarioEvent.ConnectionClosed close)
                        || close.reason() != studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.REFUSED) {
                    // An event caused by the arming that is not a refusal is never presented as one.
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                            "an event caused by the arming of rule '" + request.getRuleId() + "' is not a refused connection; nothing is passed on");
                }
                return response.setRefused(RemoteEvents.toWire(matched.event())).build();
            }
            return connectionWaitEnded(response, closed);
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
    }

    private static Duration remaining(long deadlineNanos) {
        long left = deadlineNanos - System.nanoTime();
        return left < 1_000_000L ? Duration.ofMillis(1) : Duration.ofNanos(left);
    }

    private static RemoteProto.WaitConnectionRuleResponse connectionWaitEnded(
            RemoteProto.WaitConnectionRuleResponse.Builder response, Awaited awaited) {
        if (awaited instanceof Awaited.TimedOut) {
            return response.setTimedOut(RemoteProto.ConnectionWaitTimedOut.getDefaultInstance()).build();
        } else if (awaited instanceof Awaited.Lost lost) {
            return response.setObservationFailed(RemoteProto.FaultObservationFailed.newBuilder()
                    .setRequestedCursor(Cursors.of(lost.loss().requested()))
                    .setOldestRetainedCursor(Cursors.of(lost.loss().oldestRetained()))
                    .setDetail("the trace was lost before the event could be found")).build();
        } else if (awaited instanceof Awaited.Closed) {
            return response.setReleased(RemoteProto.FaultWaitReleased.getDefaultInstance()).build();
        }
        // A way of ending a wait this host does not know is never presented as a refusal.
        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                "a wait ended in " + awaited.getClass().getSimpleName() + ", which this host does not map");
    }

    // ---- await --------------------------------------------------------------------------------------------------------

    public RemoteProto.AwaitResponse await(HostSession session, RemoteProto.AwaitRequest request) {
        if (request.getTimeoutMillis() == 0 || request.getTimeoutMillis() > limits.maxAwaitMillis()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "timeout_millis must be between 1 and " + limits.maxAwaitMillis() + " (the host's limit)");
        }
        ReplayPosition from;
        try {
            from = request.getFromStart()
                    ? ReplayPosition.startOfSession()
                    : request.getFromCursor().isEmpty() ? ReplayPosition.live() : ReplayPosition.from(Cursors.sequenceOf(request.getFromCursor()));
        } catch (IllegalArgumentException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, bad.getMessage());
        }
        EventMatch match = match(request.getMatch());
        try {
            Awaited awaited = session.handle().events().await(new AwaitQuery(from, match), Duration.ofMillis(request.getTimeoutMillis()));
            RemoteProto.AwaitResponse.Builder response = RemoteProto.AwaitResponse.newBuilder();
            if (awaited instanceof Awaited.Matched matched) {
                return response.setMatched(RemoteEvents.toWire(matched.event())).build();
            } else if (awaited instanceof Awaited.TimedOut timedOut) {
                return response.setTimedOut(RemoteProto.TimedOut.newBuilder().setLastObservedCursor(Cursors.of(timedOut.lastObserved()))).build();
            } else if (awaited instanceof Awaited.Lost lost) {
                return response.setLost(RemoteProto.Lost.newBuilder()
                        .setRequestedCursor(Cursors.of(lost.loss().requested()))
                        .setOldestRetainedCursor(Cursors.of(lost.loss().oldestRetained()))).build();
            } else if (awaited instanceof Awaited.Closed closed) {
                return response.setClosed(RemoteProto.ClosedDuringWait.newBuilder().setLastObservedCursor(Cursors.of(closed.lastObserved()))).build();
            }
            // A result this host does not map is never presented as a match.
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                    "an await ended in " + awaited.getClass().getSimpleName() + ", which this host does not map");
        } catch (BackendError e) {
            throw RemoteErrors.refusal(RemoteErrors.detail(e));
        }
    }

    private static EventMatch match(RemoteProto.EventMatch wire) {
        EventMatch match = EventMatch.any();
        switch (wire.getType()) {
            case EVENT_TYPE_UNSPECIFIED:
                break;
            case EVENT_TYPE_RULE_ARMED:
                match = match.withType(EventMatch.Type.RULE_ARMED);
                break;
            case EVENT_TYPE_REQUEST_OBSERVED:
                match = match.withType(EventMatch.Type.REQUEST_OBSERVED);
                break;
            case EVENT_TYPE_RULE_MATCHED:
                match = match.withType(EventMatch.Type.RULE_MATCHED);
                break;
            case EVENT_TYPE_FAULT_APPLIED:
                match = match.withType(EventMatch.Type.FAULT_APPLIED);
                break;
            case EVENT_TYPE_RESPONSE_WRITTEN:
                match = match.withType(EventMatch.Type.RESPONSE_WRITTEN);
                break;
            case EVENT_TYPE_CONNECTION_CLOSED:
                match = match.withType(EventMatch.Type.CONNECTION_CLOSED);
                break;
            default:
                // An event type this host does not know cannot be waited for: refused, never read as "any".
                throw RemoteErrors.unsupportedFeatures(List.of("await.event-type." + wire.getTypeValue()));
        }
        try {
            if (wire.hasRequestId()) {
                match = match.withRequest(new RequestId(wire.getRequestId()));
            }
            if (wire.hasRuleId()) {
                match = match.withRule(new RuleId(wire.getRuleId()));
            }
            if (wire.hasCausedBy()) {
                match = match.withCausedBy(new EventId(wire.getCausedBy()));
            }
            if (wire.hasApiKey()) {
                match = match.withApi(KafkaApiKey.of(wire.getApiKey()));
            }
        } catch (IllegalArgumentException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, bad.getMessage());
        }
        return match;
    }

    // ---- observation --------------------------------------------------------------------------------------------------

    /** The position a subscription starts at, and its cursor (empty for live: the port reports no live position). */
    public static ReplayPosition position(RemoteProto.SubscribeRequest request) {
        if (request.getFromStart()) {
            return ReplayPosition.startOfSession();
        }
        if (request.getResumeCursor().isEmpty()) {
            return ReplayPosition.live();
        }
        try {
            return ReplayPosition.from(Cursors.sequenceOf(request.getResumeCursor()));
        } catch (IllegalArgumentException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, bad.getMessage());
        }
    }

    // ---- shutdown -----------------------------------------------------------------------------------------------------

    /** Releases every session this host still holds open, best effort; the registry is the final owner. */
    // ---- scenario runs (D9) ----------------------------------------------------------------------------------------

    /**
     * Decodes and checks a definition exactly as a creation would and starts nothing: a read. The size limit is checked
     * first (a larger definition is refused whole, never truncated).
     */
    private RemoteScenarios.Plan plan(RemoteProto.ScenarioDefinition definition) {
        if (definition.getSerializedSize() > runLimits.maxDefinitionBytes()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED,
                    "the definition is " + definition.getSerializedSize() + " bytes, over the host limit of " + runLimits.maxDefinitionBytes()
                            + "; it is never truncated");
        }
        return RemoteScenarios.toPlan(definition, holds);
    }

    private record AdmittedScenario(RemoteScenarios.Plan plan, List<String> requiredFeatures) {}

    private AdmittedScenario admitScenario(RemoteProto.ScenarioDefinition definition, List<String> declared) {
        RemoteScenarios.Plan plan = plan(definition);
        List<String> required = ScenarioFeatureRequirements.of(plan.definition());
        List<String> missing = ScenarioFeatureRequirements.missing(required, declared);
        if (!missing.isEmpty()) throw RemoteErrors.undeclaredScenarioFeatures(missing);
        return new AdmittedScenario(plan, required);
    }

    public RemoteProto.ValidateScenarioResponse validateScenario(RemoteProto.ValidateScenarioRequest request) {
        var admitted = admitScenario(request.getDefinition(), request.getRequiredFeaturesList());
        var plan = admitted.plan();
        RemoteProto.ValidateScenarioResponse.Builder response = RemoteProto.ValidateScenarioResponse.newBuilder();
        response.addAllRequiredCapabilityIds(plan.requiredCapabilityIds()).addAllVariants(plan.variantCapabilities())
                .setDefinitionDigest(plan.provenance().getDigest()).addAllRequiredFeatureIds(admitted.requiredFeatures());
        return response.build();
    }


    // ---- additive composition (feature scenario.additive-composition.v1) -------------------------------------------------------

    /**
     * Pure composition of a new authored definition from an admitted base and a concrete extension, through the one shared
     * transformation. Nothing is provisioned or recorded. The base is decoded and bound by the ordinary decoder; the result is
     * encoded losslessly or refused UNSUPPORTED (never approximated), re-admitted exactly as a submitted definition would be,
     * and the response says which base digest it was made from. The output has a new name and inherits no catalogue revision.
     */
    public RemoteProto.ComposeScenarioResponse composeScenario(RemoteProto.ComposeScenarioRequest request) {
        // Exactly one kind of composition per request, and a request that needs a feature must list it: a host never reads a request
        // for less than it states.
        if (request.hasExtension() == request.hasDerive()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "a composition request states exactly one of an additive extension and a derivation");
        }
        var needed = new java.util.TreeSet<String>();
        if (request.hasDerive()) needed.add(FEATURE_DERIVATION);
        if (request.hasExtension() && request.getExtension().getActionsCount() > 0) needed.add(FEATURE_INSERTION_SLOTS);
        var undeclared = ScenarioFeatureRequirements.missing(List.copyOf(needed), request.getRequiredFeaturesList());
        if (!undeclared.isEmpty()) throw RemoteErrors.undeclaredScenarioFeatures(undeclared);
        var base = admitScenario(request.getBase(), request.getRequiredFeaturesList());
        final studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario composed;
        try {
            if (request.hasDerive()) {
                var derivation = RemoteScenarios.toDerivation(base.plan().definition(), Optional.empty(), request.getDerive(), holds);
                composed = studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition.derive(derivation, base.plan().provenance().getDigest());
            } else {
                var extension = RemoteScenarios.toExtension(request.getExtension(), holds);
                composed = studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition.extend(base.plan().definition(), extension,
                        base.plan().provenance().getDigest());
            }
        } catch (IllegalArgumentException refused) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, refused.getMessage());
        }
        final RemoteProto.ScenarioDefinition encoded;
        try {
            encoded = DefinitionEncoder.authored(composed);
            // Lossless by construction and by check: the encoding decodes, and encodes again to exactly itself.
            var decoded = RemoteScenarios.toPlan(encoded, holds);
            if (!DefinitionEncoder.authored(decoded.definition()).equals(encoded))
                throw new IllegalArgumentException("the composed definition does not survive its own encoding");
        } catch (IllegalArgumentException cannot) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED, "the composed definition cannot be encoded losslessly: " + cannot.getMessage());
        }
        var admitted = admitScenario(encoded, request.getRequiredFeaturesList());
        var inspection = RemoteProto.ValidateScenarioResponse.newBuilder()
                .addAllRequiredCapabilityIds(admitted.plan().requiredCapabilityIds()).addAllVariants(admitted.plan().variantCapabilities())
                .setDefinitionDigest(admitted.plan().provenance().getDigest()).addAllRequiredFeatureIds(admitted.requiredFeatures());
        return RemoteProto.ComposeScenarioResponse.newBuilder().setDefinition(encoded).setInspection(inspection)
                .setBaseDefinitionDigest(base.plan().provenance().getDigest()).build();
    }

    // ---- managed execution (feature scenario.managed-execution.v1) ---------------------------------------------------------

    /** Largest provider snapshot returned; a larger one is refused RESOURCE_EXHAUSTED, never truncated. */
    private static final int MAX_EXECUTOR_BYTES = 1024 * 1024;

    private studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Reference managedReference(RemoteProto.ManagedExecutorReference wire) {
        try {
            return new studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Reference(wire.getId(), wire.getRevision());
        } catch (IllegalArgumentException blank) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an exact executor id and revision are required");
        }
    }

    private studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor managedDescriptor(
            studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Reference reference) {
        try {
            return managed.descriptor(reference);
        } catch (java.util.NoSuchElementException unknown) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "unknown managed executor " + reference.id() + "@" + reference.revision());
        }
    }

    /** A bounded deterministic snapshot of the locally installed providers, sorted by reference. A declaration, not per-plan support. */
    public RemoteProto.ListManagedExecutorsResponse listManagedExecutors() {
        var response = RemoteProto.ListManagedExecutorsResponse.newBuilder();
        managed.descriptors().forEach(d -> response.addExecutors(RemoteScenarios.managedExecutor(d)));
        if (response.build().getSerializedSize() > MAX_EXECUTOR_BYTES)
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED, "the executor snapshot exceeds " + MAX_EXECUTOR_BYTES + " bytes");
        return response.build();
    }

    private RemoteScenarios.Target managedTarget(boolean has, RemoteProto.ExecutionTarget target) {
        return RemoteScenarios.toTarget(has, target, registry.names());
    }

    private studio.goodlabs.kafka.kestrel.api.ExecutionTarget managedOptions(RemoteScenarios.Target target) {
        return new studio.goodlabs.kafka.kestrel.api.ExecutionTarget(
                target.backend(), target.options(), java.util.Optional.of(target.endpoints()), target.security());
    }

    /**
     * The structured, read-only preflight of a run (rpc PreflightRun, feature {@code scenario.preflight.v1}), which replaced
     * ValidateManagedRun. It decodes the definition as ValidateScenario does and puts the request to the same Java admission the Java
     * facade answers with ({@code Kestrel.ScenarioAccess#preflight}), so the two surfaces cannot judge differently: at target depth
     * (a {@code target} was sent) the actual backend registry and the backend's own static answer are asked, and no cluster is
     * ever opened or run started or recorded. A definition that cannot be decoded is INVALID_ARGUMENT, an unknown provider
     * NOT_FOUND, an unlisted extension UNSUPPORTED; everything the host would end as Invalid, Unsupported or Inapplicable is a
     * normal REFUSED response. ESTABLISHED is admission only: never a verdict, never backend qualification.
     */
    public RemoteProto.PreflightRunResponse preflightRun(RemoteProto.PreflightRunRequest request) {
        if (!request.getRequiredFeaturesList().contains(FEATURE_PREFLIGHT)) throw RemoteErrors.unsupportedFeatures(List.of(FEATURE_PREFLIGHT));
        if (request.getBindingCase() == RemoteProto.PreflightRunRequest.BindingCase.BINDING_NOT_SET) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "a binding is required: name none, a managed executor or the external lane (there is no default lane)");
        }
        var admitted = admitScenario(request.getDefinition(), request.getRequiredFeaturesList());
        var definition = admitted.plan().definition();
        var depth = request.hasTarget() ? studio.goodlabs.kafka.kestrel.api.Preflight.Depth.TARGET : studio.goodlabs.kafka.kestrel.api.Preflight.Depth.STRUCTURAL;
        // A target that names a backend the registry does not know is not a malformed request: the registry's answer is the TARGET part.
        var target = request.hasTarget()
                ? managedOptions(RemoteScenarios.decodeTarget(true, request.getTarget()))
                : studio.goodlabs.kafka.kestrel.api.ExecutionTarget.of("(no target sent)");
        var draft = studio.goodlabs.kafka.kestrel.api.ExecutionRequest.of(definition).on(target);
        final studio.goodlabs.kafka.kestrel.api.ExecutionRequest judged;
        BindingDeclarations.Decoded declaration = null;
        switch (request.getBindingCase()) {
            case NONE -> judged = draft.unbound();
            case MANAGED_EXECUTOR -> {
                var reference = managedReference(request.getManagedExecutor());
                managedDescriptor(reference);
                judged = draft.managed(reference);
            }
            case EXTERNAL -> judged = draft.external(new studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding(
                    definition.scenario().compatibility().client(),
                    ActorReports.externalBinding(request.getExternal(), definition.actorPlan().isPresent())));
            case REMOTE_BINDING -> {
                // The consumer's registered operations are judged by the one admission of an in-process binding: nothing here is a second judgement.
                declaration = BindingDeclarations.decode(request.getRemoteBinding());
                var legacy = BindingDeclarations.untypedRefusal(definition);
                if (legacy.isPresent()) {
                    // A definition with no typed actor plan has no remote binding: Unsupported at PREFLIGHT, whatever the consumer declared.
                    return RemotePreflight.toWire(RemotePreflight.untypedBinding(depth, admitted.plan().provenance().getDigest(),
                            (studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported) legacy.get()), inspectionOf(admitted), FEATURE_BINDING_SESSION);
                }
                judged = draft.operations(declaration.declared(), declaration.interventions().toArray(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention[0]));
            }
            default -> throw new IllegalStateException("unreachable: the binding is set");
        }
        studio.goodlabs.kafka.kestrel.api.Preflight preflight;
        try {
            // The structural judgement first, which asks nothing of any backend: a plan this host cannot export is refused here, and the target is not asked.
            preflight = judge.scenarios().preflight(judged, studio.goodlabs.kafka.kestrel.api.Preflight.Depth.STRUCTURAL);
            var hostLimit = request.getBindingCase() == RemoteProto.PreflightRunRequest.BindingCase.MANAGED_EXECUTOR
                    && preflight.definition().status() == studio.goodlabs.kafka.kestrel.api.Preflight.Status.ESTABLISHED
                    && preflight.binding().status() == studio.goodlabs.kafka.kestrel.api.Preflight.Status.ESTABLISHED
                    && preflight.executor().status() == studio.goodlabs.kafka.kestrel.api.Preflight.Status.ESTABLISHED
                    ? ManagedCompletions.hostRefusal(definition) : java.util.Optional.<studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported>empty();
            if (hostLimit.isPresent()) preflight = RemotePreflight.refuseExecutor(preflight, hostLimit.get(), depth);
            else if (depth == studio.goodlabs.kafka.kestrel.api.Preflight.Depth.TARGET) preflight = judge.scenarios().preflight(judged, depth);
        }
        catch (IllegalStateException mismatch) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, mismatch.getMessage());
        }
        return RemotePreflight.toWire(preflight, inspectionOf(admitted), declaration == null ? null : FEATURE_BINDING_SESSION);
    }

    private static RemoteProto.ValidateScenarioResponse inspectionOf(AdmittedScenario admitted) {
        return RemoteProto.ValidateScenarioResponse.newBuilder()
                .addAllRequiredCapabilityIds(admitted.plan().requiredCapabilityIds()).addAllVariants(admitted.plan().variantCapabilities())
                .setDefinitionDigest(admitted.plan().provenance().getDigest()).addAllRequiredFeatureIds(admitted.requiredFeatures()).build();
    }

    /**
     * Creates a run executed by an exact installed provider, once per key, on the same run lifecycle as CreateRun. A separate
     * operation so an older host cannot ignore the provider and start the external lane. The request identity includes the
     * execution mode and exact provider; a replay returns the original operation, and the same key with a different mode or
     * provider is a conflict. Invalid input, an unknown provider and an unnegotiated feature are refused before any record
     * exists; a well-formed plan the provider cannot execute becomes a terminal UNSUPPORTED run without provisioning.
     */
    public RemoteProto.Operation createManagedRun(RemoteProto.CreateManagedRunRequest request) {
        if (request.getIdempotencyKey().isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        var reference = managedReference(request.getExecutor());
        var descriptor = managedDescriptor(reference);
        var admitted = admitScenario(request.getDefinition(), request.getRequiredFeaturesList());
        var target = managedTarget(request.hasTarget(), request.getTarget());
        final studio.goodlabs.kafka.kestrel.api.OperationBinding executor;
        try { executor = managed.create(reference); }
        catch (IllegalStateException mismatch) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, mismatch.getMessage());
        }
        var refusal = ManagedCompletions.admit(admitted.plan().definition(), managedOptions(target), executor);
        if (refusal.isPresent() && refusal.get() instanceof studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Invalid invalid)
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, invalid.detail());
        return runs.create(request.getIdempotencyKey(), RemoteScenarios.launchManaged(request, admitted.plan(), target, descriptor));
    }

    /**
     * Creates a run executed by the consumer's own registered operations, once per key, on the same run lifecycle as CreateRun and CreateManagedRun and
     * in the same key space. A separate operation, so an older host cannot ignore the lane and start another. The request identity includes the lane and the
     * digest of the declaration. A declaration that contradicts the definition (intervention choices that are not its checkpoints) or a definition that
     * cannot be decoded is refused before any record exists; a definition with no typed plan, or a plan the declaration cannot perform, becomes a terminal
     * UNSUPPORTED run at PREFLIGHT with nothing provisioned. The run waits AWAITING_BINDING until its consumer attaches through OpenBindingSession.
     */
    public RemoteProto.Operation createBoundRun(RemoteProto.CreateBoundRunRequest request) {
        if (request.getIdempotencyKey().isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        if (!request.hasBinding()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "a binding declaration is required: name the operations the consumer performs");
        }
        var admitted = admitScenario(request.getDefinition(), request.getRequiredFeaturesList());
        var target = managedTarget(request.hasTarget(), request.getTarget());
        var declaration = BindingDeclarations.decode(request.getBinding());
        var refusal = BindingDeclarations.admit(admitted.plan().definition(), managedOptions(target), declaration);
        if (refusal.isPresent() && refusal.get() instanceof studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Invalid invalid)
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, invalid.detail());
        return runs.create(request.getIdempotencyKey(), RemoteScenarios.launchBound(request, admitted.plan(), target, declaration));
    }

    /**
     * The stream a consumer opens to serve its bound run (rpc OpenBindingSession). The caller is the principal; the first message must be Attach, which is
     * checked here (the host instance, the features, the run and its owner, the declaration digest) before the run's session lane sees anything, and every
     * later message is the lane's. Returns the observer of the consumer's messages.
     */
    public io.grpc.stub.StreamObserver<RemoteProto.BindingClientMessage> openBindingSession(byte[] secret, io.grpc.stub.StreamObserver<RemoteProto.BindingHostMessage> out) {
        authenticatePrincipal(secret);
        if (runs == null) throw RemoteErrors.unsupportedFeatures(List.of(FEATURE_SCENARIO));
        var stream = "stream-" + UUID.randomUUID();
        return new io.grpc.stub.StreamObserver<>() {
            private io.grpc.stub.StreamObserver<RemoteProto.BindingClientMessage> bound;

            @Override public void onNext(RemoteProto.BindingClientMessage message) {
                try {
                    if (bound == null) {
                        if (message.getBodyCase() != RemoteProto.BindingClientMessage.BodyCase.ATTACH) {
                            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "the first message of a binding session is Attach");
                        }
                        var attach = message.getAttach();
                        checkInstance(attach.getHostInstanceId());
                        var features = new ArrayList<>(attach.getRequiredFeaturesList());
                        if (!features.contains(FEATURE_BINDING_SESSION)) features.add(FEATURE_BINDING_SESSION);
                        checkFeatures(features);
                        var session = runs.boundSession(attach.getRunId());
                        if (!session.declaration().digest().equals(attach.getDeclarationDigest())) {
                            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "the declaration digest is not the one the run was admitted with");
                        }
                        bound = session.observer(stream, out);
                        session.attach(stream, message.getEpoch(), attach);
                    } else {
                        bound.onNext(message);
                    }
                } catch (StatusRuntimeException refused) {
                    try { out.onError(refused); } catch (RuntimeException ended) { /* the stream is already over */ }
                    if (bound != null) bound.onError(refused);
                }
            }

            @Override public void onError(Throwable lost) { if (bound != null) bound.onError(lost); }

            @Override public void onCompleted() { if (bound != null) bound.onCompleted(); else out.onCompleted(); }
        };
    }

    public RemoteProto.Operation createRun(RemoteProto.CreateRunRequest request) {
        if (request.getIdempotencyKey().isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        // The definition and the target are both validated before anything exists; the capabilities and the compatibility are
        // negotiated when the run starts, so a backend that cannot run the definition is an UNSUPPORTED run, never an invalid one.
        var admitted = admitScenario(request.getDefinition(), request.getRequiredFeaturesList());
        var plan = admitted.plan();
        RemoteScenarios.Target target = RemoteScenarios.toTarget(request, registry.names());
        return runs.create(request.getIdempotencyKey(), RemoteScenarios.launch(request, plan, target));
    }

    /** A read: the retained operation of a run creation by the principal's key (#205). Never creates or reruns a run. */
    public RemoteProto.Operation operationOfRunCreation(String key) {
        if (runs == null) {
            throw RemoteErrors.unsupportedFeatures(List.of("scenario.v1"));
        }
        return runs.operationOfCreation(key);
    }

    public RemoteProto.Run getRun(String runId) {
        return runs.get(runId);
    }

    public RemoteProto.RunEvidencePage readRunEvidence(RemoteProto.ReadRunEvidenceRequest request) {
        return runs.readEvidence(request);
    }

    public RemoteProto.RunReportExport exportRunReport(String runId) {
        return runs.export(runId);
    }

    public void streamRunEvents(RemoteProto.StreamRunEventsRequest request, io.grpc.stub.ServerCallStreamObserver<RemoteProto.RunEvent> call) {
        runs.stream(request.getRunId(), request.hasAfterSequence() ? java.util.OptionalLong.of(request.getAfterSequence()) : java.util.OptionalLong.empty(), call);
    }

    /**
     * A claim of the external workload about its own traffic (rpc SignalRun, feature {@code scenario.signals.v1}), which replaced
     * SignalWorkload. The signal is a discriminated oneof: exactly one variant, and none is INVALID_ARGUMENT, never "finished". Each
     * variant is decoded into the one run lane (the legality of each in the run is that lane's, unchanged), and the response says
     * whether this call changed the run (ADMITTED) or the run already stood as the signal says (REPLAYED).
     */
    public RemoteProto.SignalRunResponse signalRun(RemoteProto.SignalRunRequest request) {
        var features = request.getRequiredFeaturesList();
        if (!features.contains(FEATURE_SIGNALS)) throw RemoteErrors.unsupportedFeatures(List.of(FEATURE_SIGNALS));
        String barrier = "";
        String checkpoint = null;
        RemoteProto.WorkloadReport report = null;
        RemoteProto.ActorCompletionReport actors = null;
        RemoteProto.InterventionReceipt receipt = null;
        long awaitMillis = 0;
        switch (request.getSignalCase()) {
            case BARRIER -> {
                barrier = request.getBarrier().getName();
                if (barrier.isEmpty()) throw invalidSignal("a barrier signal names the barrier");
            }
            case CHECKPOINT_ARRIVAL -> {
                var arrival = request.getCheckpointArrival();
                checkpoint = arrival.getName();
                if (checkpoint.isEmpty()) throw invalidSignal("a checkpoint arrival names the checkpoint");
                if (arrival.hasReceipt()) {
                    if (!features.contains(ActorReports.FEATURE)) throw RemoteErrors.unsupportedFeatures(List.of(ActorReports.FEATURE));
                    receipt = arrival.getReceipt();
                }
                awaitMillis = Integer.toUnsignedLong(arrival.getAwaitResumeMillis());
                if (awaitMillis > limits.maxAwaitMillis()) {
                    throw invalidSignal("await_resume_millis " + awaitMillis + " is over the host's limit of " + limits.maxAwaitMillis());
                }
            }
            case LEGACY_COMPLETION -> {
                var legacy = request.getLegacyCompletion();
                report = legacy.getReport();
                if (!legacy.hasReport() || report.getSemantics() == RemoteProto.DeliverySemantics.DELIVERY_SEMANTICS_UNSPECIFIED
                        && report.getRecordsCount() == 0) {
                    throw invalidSignal("a legacy completion reports at least one record; a workload that reports nothing signals bare_completion");
                }
            }
            case ACTOR_COMPLETION -> {
                if (!features.contains(ActorReports.FEATURE)) throw RemoteErrors.unsupportedFeatures(List.of(ActorReports.FEATURE));
                if (!request.getActorCompletion().hasReport()) throw invalidSignal("an actor completion carries its report");
                actors = request.getActorCompletion().getReport();
            }
            case BARE_COMPLETION -> { /* the final claim with nothing reported */ }
            case SIGNAL_NOT_SET -> throw invalidSignal("exactly one signal is required: none is never \"the workload has finished\"");
            default -> throw invalidSignal("unknown signal");
        }
        var signalled = runs.signal(request.getRunId(), barrier, checkpoint, report, actors, receipt, awaitMillis);
        return RemoteProto.SignalRunResponse.newBuilder().setRun(signalled.run()).setResumeWait(signalled.resumeWait())
                .setDisposition(signalled.admitted() ? RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_ADMITTED
                        : RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_REPLAYED).build();
    }

    private static StatusRuntimeException invalidSignal(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    public RemoteProto.Run cancelRun(String runId) {
        return runs.cancel(runId);
    }

    public void releaseAll() {
        List<HostSession> open;
        synchronized (lock) {
            closing = true;
            if (runs != null) runs.seal();
            open = new ArrayList<>(sessions.values());
        }
        List<RuntimeException> failures = new ArrayList<>();
        if (runs != null) {
            try {
                runs.shutdown();
            } catch (RuntimeException failure) {
                failures.add(failure);
            }
        }
        for (HostSession session : open) {
            try {
                session.handle().close();
            } catch (RuntimeException failure) {
                failures.add(failure);
            }
        }
        // A late opening must release its own handle before leaving the in-flight count.
        // Use a single real-time watchdog, not one timeout per operation.
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        boolean interrupted = Thread.interrupted();
        try {
            synchronized (lock) {
                while (opening != 0) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        failures.add(new IllegalStateException(opening + " session opening(s) survived host shutdown"));
                        break;
                    }
                    try {
                        java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                failures.addAll(lateReleaseFailures);
                lateReleaseFailures.clear();
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
        if (!failures.isEmpty()) {
            IllegalStateException failure = new IllegalStateException("host shutdown did not release all resources");
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    // ---- helpers ------------------------------------------------------------------------------------------------------

    private static RemoteProto.Operation.Builder failed(RemoteProto.Operation.Builder operation, RemoteProto.ErrorKind kind, String hint) {
        return operation.setState(RemoteProto.OperationState.FAILED)
                .setError(RemoteProto.ErrorDetail.newBuilder().setKind(kind).setHint(String.valueOf(hint)));
    }

    /**
     * A backend failure on a mutating call: whether it took effect is known only for a definite refusal. A timeout, a
     * lost connection or an unresolved call leaves the effect unknown, and is never reported as a failure.
     */
    private static RemoteProto.Operation.Builder unresolvedOrFailed(RemoteProto.Operation.Builder operation, BackendError e) {
        RemoteProto.ErrorDetail detail = RemoteErrors.detail(e);
        if (e instanceof BackendError.Unresolved
                || e instanceof BackendError.Timeout
                || e instanceof BackendError.TransportFailure
                || e instanceof BackendError.Unrecognised) {
            RemoteProto.ErrorDetail.Builder unresolved = detail.toBuilder();
            if (detail.getUnresolvedCause() == RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_UNSPECIFIED) {
                unresolved.setUnresolvedCause(
                        e instanceof BackendError.Timeout
                                ? RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TIMEOUT
                                : e instanceof BackendError.Unrecognised
                                        ? RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_UNRECOGNISED_ERROR_KIND
                                        : RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT);
            }
            return operation.setState(RemoteProto.OperationState.UNRESOLVED).setError(unresolved);
        }
        return operation.setState(RemoteProto.OperationState.FAILED).setError(detail);
    }

    /** A session's events as a cursor is needed by the stream; exposed for the services. */
    static ByteString cursor(long next) {
        return Cursors.of(next);
    }
}
