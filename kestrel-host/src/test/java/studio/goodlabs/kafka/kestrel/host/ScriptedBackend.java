// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.LinkedHashMap;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * A backend for the host's tests: it records events when a test says so, with a gap-free sequence, and delivers them to
 * subscribers from another thread, ending a subscription with a normal completion only after the session closed and every
 * event was delivered, as the port promises. A double for the host's semantics, not a simulator.
 */
final class ScriptedBackend implements ClusterBackend, BackendProvider {
    /** The implementation version this double reports: unknown (empty) unless a test says what it is. */
    volatile java.util.Optional<String> implementationVersion = java.util.Optional.empty();

    @Override
    public java.util.Optional<String> implementationVersion() {
        return implementationVersion;
    }


    /**
     * The time this backend stamps its events with. Nothing the host does or a test asserts reads a stamp, so a fixed clock makes
     * every event stream identical from one run to the next; a test that needs stamps to move gives it a clock that does.
     */
    volatile java.time.Clock clock = java.time.Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), java.time.ZoneOffset.UTC);

    static final Set<CapabilityId> ADVERTISED =
            Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.REQUEST_OBSERVED);

    /** What a backend that honours faults advertises on top of observation (B5): the Produce rules the real sidecar proves. */
    static final Set<CapabilityId> FAULTS = Set.of(
            CoreCapabilities.FAULT_ARMING,
            ObservationCapabilities.RULE_ARMED,
            ObservationCapabilities.RULE_MATCHED,
            ObservationCapabilities.FAULT_APPLIED,
            ObservationCapabilities.RULE_ARMING,
            new CapabilityId("fault.before-apply.error.api-0.code-10"),
            new CapabilityId("fault.after-apply-before-response.disconnect.api-0"),
            new CapabilityId("fault.after-apply-before-response.error.api-0.code-20"),
            new CapabilityId("fault.before-apply.partial-error.api-0.code-10"),
            new CapabilityId("fault.before-send.patch.api-3.drop-broker"),
            new CapabilityId("fault.before-send.patch.api-3.truncate"),
            new CapabilityId("fault.before-send.patch.api-3.truncate.keep-bytes"),
            new CapabilityId("fault.before-send.patch.api-3.set-controller-id"),
            new CapabilityId("fault.before-send.patch.api-60.set-controller-id"),
            new CapabilityId("fault.before-send.patch.api-3.set-partition-replicas"),
            new CapabilityId("fault.before-send.patch.api-10.set-coordinator-error"),
            new CapabilityId("fault.before-send.patch.api-1.set-high-watermark"),
            new CapabilityId("fault.before-send.patch.api-1.set-last-stable-offset"),
            new CapabilityId("fault.before-send.patch.api-1.set-preferred-read-replica"),
            new CapabilityId("fault.before-send.patch.api-3.set-topic-error"),
            new CapabilityId("fault.before-send.patch.api-3.set-leader-epoch"),
            new CapabilityId("fault.before-send.patch.api-3.advance-leader-epoch"),
            new CapabilityId("fault.before-send.patch.api-3.append-partition-replicas"),
            new CapabilityId("fault.before-send.patch.api-3.set-offline-replicas"),
            new CapabilityId("fault.match.api-3.topic"),
            new CapabilityId("fault.before-send.patch.api-1.set-partition-error"),
            new CapabilityId("fault.before-send.patch.api-1.set-log-start-offset"),
            new CapabilityId("fault.before-send.patch.api-1.strip-records"),
            new CapabilityId("fault.before-send.patch.api-1.set-throttle"),
            new CapabilityId("fault.before-send.patch.api-0.set-partition-error"),
            new CapabilityId("fault.before-send.patch.api-19.set-throttle"),
            new CapabilityId("fault.before-send.patch.api-1.capture-response"),
            new CapabilityId("fault.before-send.patch.api-1.replay-response"),
            new CapabilityId("fault.before-apply.mutation.api-0.move-leader"),
            new CapabilityId("fault.before-apply.mutation.api-12.move-group-coordinator"),
            new CapabilityId("fault.match.api-12.group"),
            new CapabilityId("fault.match.api-0.broker"),
            new CapabilityId("fault.match.api-9.group"),
            new CapabilityId("fault.before-apply.partial-error.api-9.code-14"),
            new CapabilityId("fault.before-apply.partial-error.api-8.code-neg1"),
            new CapabilityId("fault.match.api-1.pending"),
            new CapabilityId("fault.before-apply.error.api-1.code-70"),
            // The unscoped NOT_CONTROLLER on CreateTopics, WITHOUT fault.match.api-19.topic: a backend of an earlier release.
            new CapabilityId("fault.before-apply.error.api-19.code-41"),
            new CapabilityId("fault.lifetime.counted"),
            new CapabilityId("fault.lifetime.persistent"),
            new CapabilityId("fault.before-apply.error.api-18.code-35"),
            new CapabilityId("fault.before-apply.reset.api-0"),
            new CapabilityId("fault.observe.api-0"));

    /** What a backend that honours holds advertises on top of the faults (C2b): Produce's request hold and response hold, and their events. */
    static final Set<CapabilityId> HOLDS = Set.of(
            new CapabilityId("fault.before-apply.hold.api-0.signal"),
            new CapabilityId("fault.before-send.withhold.api-0.signal"),
            new CapabilityId("fault.before-apply.hold.api-0.bound"),
            new CapabilityId("fault.before-apply.hold.api-0.answer-error"),
            new CapabilityId("fault.before-send.withhold.api-0.bound"),
            new CapabilityId("fault.before-send.withhold.api-0.survive-peer-close"),
            ObservationCapabilities.REQUEST_HOLD_RESOLVED,
            ObservationCapabilities.RESPONSE_WITHHELD,
            ObservationCapabilities.RESPONSE_RELEASED,
            ObservationCapabilities.RESPONSE_RELEASED_DELIVERY);

    /** What a backend that honours connection rules advertises on top of the faults (ADR-0017, connection rules): the five actions and the broker selector. */
    static final Set<CapabilityId> CONNECTION_FAULTS = Set.of(
            new CapabilityId("fault.connection.refuse"),
            new CapabilityId("fault.connection.stop-reading"),
            new CapabilityId("fault.connection.stall-input"),
            new CapabilityId("fault.connection.stall-output"),
            new CapabilityId("fault.connection.blackhole"),
            new CapabilityId("fault.connection.fragment-output"),
            new CapabilityId("fault.connection.throttle-output"),
            new CapabilityId("fault.connection.match.broker"),
            new CapabilityId("fault.connection.match.open"));

    /** What a backend that protects the data plane advertises (S7): TLS, the three SASL mechanisms and authorisation. */
    static final Set<CapabilityId> SECURITY = Set.of(
            CoreCapabilities.CLUSTER_TLS,
            studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.PLAIN.capability(),
            studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.SCRAM_SHA_256.capability(),
            studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.SCRAM_SHA_512.capability(),
            CoreCapabilities.CLUSTER_AUTHORISATION);

    /** Whether the backend also advertises the connection rules of {@link #CONNECTION_FAULTS} (implies the faults); set before a session opens. */
    volatile boolean connectionFaultsAdvertised;
    /** Whether the backend advertises {@link #SECURITY}; set before a session opens. */
    volatile boolean securityAdvertised;
    /** Whether the backend advertises that it records the responses it writes and the errors they report, which a count of responses reads; set before a session opens. */
    volatile boolean responsesAdvertised;
    /** The specification of every session this backend started, in order: what the host handed it, secrets included (a test double). */
    final List<ClusterSpecification> specifications = new java.util.concurrent.CopyOnWriteArrayList<>();

    final List<Session> sessions = new ArrayList<>();
    /**
     * A deliberate flaw for the bites-test of the isolation row (C73): when set before a session opens, every session shares one
     * ledger of rules, one event log, one list of holds and one lock, as a backend that kept its state in one place would.
     */
    volatile boolean sharesStateAcrossSessions;
    private final Map<String, Object> shared = new java.util.HashMap<>();

    @SuppressWarnings("unchecked")
    private synchronized <T> T sharedOrFresh(String name, java.util.function.Supplier<T> fresh) {
        return sharesStateAcrossSessions ? (T) shared.computeIfAbsent(name, k -> fresh.get()) : fresh.get();
    }
    final AtomicInteger closes = new AtomicInteger();
    /** Whether the backend advertises fault arming and the Produce rules of {@link #FAULTS}; set before a session opens. */
    volatile boolean faultsAdvertised;
    /** Whether the backend also advertises the holds of {@link #HOLDS} (implies the faults); set before a session opens. */
    volatile boolean holdsAdvertised;
    /** Releases that reached a session fault port, whatever they ended in. */
    final AtomicInteger releases = new AtomicInteger();
    /** When set, a release throws this after it was counted and (if {@link #releaseApplies}) resolved the holds. */
    volatile java.util.function.Supplier<RuntimeException> releaseFailure;
    volatile boolean releaseApplies;
    /** Arms that reached a session's fault port, and disarms, whatever they ended in. */
    final AtomicInteger arms = new AtomicInteger();
    final AtomicInteger disarms = new AtomicInteger();
    /** When set, an arm throws this after it has been counted and (if {@link #armApplies}) installed: a call that cannot say. */
    volatile java.util.function.Supplier<RuntimeException> armFailure;
    /** Whether a failing arm had installed the rule before it failed (the effect the caller cannot know). */
    volatile boolean armApplies;
    /** When set, a disarm throws this instead of removing the rule. */
    volatile java.util.function.Supplier<RuntimeException> disarmFailure;
    /** When set, an arm signals armEntered and blocks until this opens: an arm that is in flight. */
    volatile java.util.concurrent.CountDownLatch armGate;
    volatile java.util.concurrent.CountDownLatch armEntered;
    /** When set, only an arm of this rule id passes through the gate. */
    volatile String armGateRule;
    /** Observation subscriptions opened on any session, and those cancelled or completed: a leak is the difference. */
    /** Whether the latest subscription was made under a gRPC call context (not the root one): a stream made so dies with the call. */
    volatile boolean lastSubscribeUnderACallContext;
    final AtomicInteger subscriptionsOpened = new AtomicInteger();
    final AtomicInteger subscriptionsEnded = new AtomicInteger();
    /** Closing a session fails with a transport failure and leaves it open. */
    volatile boolean failClose;
    /** When set, a close signals closeEntered and then blocks until this opens: a close that is in flight. */
    volatile java.util.concurrent.CountDownLatch closeGate;
    volatile java.util.concurrent.CountDownLatch closeEntered;
    /** Starting a session throws, as a backend that broke would. */
    volatile boolean failStart;
    volatile java.util.concurrent.CountDownLatch startEntered;
    volatile java.util.concurrent.CountDownLatch startGate;
    /** Whether the backend advertises the mutation capability and creating a topic (the one kind this double applies). */
    volatile boolean mutationsAdvertised;
    /** With mutations: also advertise the result of add-broker and create-topic (the only kinds this double reports). */
    volatile boolean mutationResultsAdvertised;
    /** When set, a mutation throws this instead of being applied: a call that cannot say whether it took effect. */
    volatile java.util.function.Supplier<RuntimeException> mutationFailure;
    /** The mutations a session applied, in order. */
    final java.util.List<studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation> mutationsApplied =
            new java.util.concurrent.CopyOnWriteArrayList<>();
    /** Whether the backend advertises state inspection and the partition-offsets witness, which a scenario's witness step needs. */
    volatile boolean statesAdvertised;
    /** Whether the backend also advertises the log witness (a complete read of a partition's log), which the oracles that judge a log need. */
    volatile boolean logsAdvertised;
    /** The address of a listener no fault can reach, when the backend has one: empty is a backend with a single, interposed listener. */
    volatile java.util.List<String> witnessAddresses = java.util.List.of();
    /** The address of the controller, reachable without passing through the target's listener, when the backend presents one (the backend then advertises the capability); empty presents none. */
    volatile java.util.List<String> controllerAddresses = java.util.List.of();
    /** Capability ids to leave out of what the backend advertises, to show a backend that lacks them. */
    volatile Set<String> notAdvertised = Set.of();
    /** How a session answers a state read; null leaves state inspection unadvertised (the port refuses, never answers). */
    volatile Function<StateRequest, StateSnapshot> stateScript;
    /** State reads that reached a session. */
    final AtomicInteger stateReads = new AtomicInteger();

    /** Whether the backend presents the Kafka release it was asked for (ADR-0007), as a backend that reports compatibility does. */
    volatile boolean compatibilityPresented;

    @Override
    public studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution resolveCompatibility(
            ClusterSpecification spec, Set<studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement> brokerRequirements) {
        if (!compatibilityPresented) {
            return ClusterBackend.super.resolveCompatibility(spec, brokerRequirements);
        }
        return new studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution.Presents(presented(spec, promisedApis));
    }

    /** The API version ranges the backend promises before it starts (none: the release alone, as a real broker does until it runs). */
    volatile Map<studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey, studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange> promisedApis = Map.of();
    /** The API version ranges the started session reports as its effective profile. */
    volatile Map<studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey, studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange> effectiveApis = Map.of();

    private static studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility presented(ClusterSpecification spec,
            Map<studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey, studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange> apis) {
        return studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility.uniform(spec.brokers(),
                new studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile(spec.target().release(), apis, Map.of()));
    }

    private final String name;

    ScriptedBackend() {
        this("scripted");
    }

    /** Another backend under another name, with a capability set of its own (the same definition can then run on both). */
    ScriptedBackend(String name) {
        this.name = name;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        if (!config.isEmpty() && !config.containsKey("ok")) {
            throw new IllegalArgumentException("unknown option(s) " + config.keySet());
        }
        return this;
    }

    @Override
    public BackendCapabilities capabilities() {
        if (!faultsAdvertised && !holdsAdvertised && !statesAdvertised && !mutationsAdvertised && !connectionFaultsAdvertised
                && !securityAdvertised && !responsesAdvertised && controllerAddresses.isEmpty()) {
            return new BackendCapabilities(ADVERTISED);
        }
        Set<CapabilityId> all = new java.util.TreeSet<>(java.util.Comparator.comparing(CapabilityId::value));
        all.addAll(ADVERTISED);
        if (!controllerAddresses.isEmpty()) all.add(CoreCapabilities.CONTROLLER_ENDPOINT);
        if (mutationsAdvertised) {
            all.add(CoreCapabilities.CLUSTER_MUTATION);
            all.add(new CapabilityId("cluster.mutation.create-topic"));
            all.add(new CapabilityId("cluster.mutation.add-broker"));
            all.add(new CapabilityId("cluster.mutation.add-broker.new-endpoint"));
            all.add(new CapabilityId("cluster.mutation.set-broker-availability"));
            all.add(new CapabilityId("cluster.mutation.close-broker-connections"));
            all.add(new CapabilityId("cluster.mutation.set-api-version-ceiling"));
            all.add(new CapabilityId("cluster.mutation.set-advertised-host"));
            all.add(new CapabilityId("cluster.mutation.set-followers"));
            all.add(new CapabilityId("cluster.mutation.compact-logs"));
            all.add(new CapabilityId("cluster.mutation.set-controller"));
            all.add(new CapabilityId("cluster.mutation.acquire-response-snapshot"));
            all.add(new CapabilityId("observation.event.response-snapshot-acquired"));
            all.add(new CapabilityId("cluster.mutation.set-controller-forwarding"));
            all.add(new CapabilityId("cluster.mutation.change-scram-credential"));
            all.add(new CapabilityId("cluster.mutation.replace-tls-certificate"));
            all.add(studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.SCRAM_SHA_256.capability());
            all.add(CoreCapabilities.CLUSTER_TLS);
            all.add(new CapabilityId("observation.event.controller-request-delegated"));
            all.add(new CapabilityId("state.read.connection-stats"));
            all.add(new CapabilityId("state.read.transaction-state"));
            if (mutationResultsAdvertised) {
                all.add(new CapabilityId("cluster.mutation.result.add-broker"));
                all.add(new CapabilityId("cluster.mutation.result.create-topic"));
            }
        }
        if (statesAdvertised) {
            all.add(CoreCapabilities.STATE_INSPECTION);
            all.add(new CapabilityId("state.read.partition-offsets"));
            all.add(new CapabilityId("state.read.group-state"));
            all.add(new CapabilityId("state.read.topology"));
            all.add(new CapabilityId("state.read.transaction-state"));
            all.add(new CapabilityId("state.field.topology.transaction-coordinator"));
            all.add(new CapabilityId("state.guarantee.at-least-frontier"));
            all.add(new CapabilityId("state.field.partition-offsets.last-stable-offset"));
        }
        if (logsAdvertised) all.add(new CapabilityId("state.read.log"));
        all.addAll(FAULTS);
        if (responsesAdvertised) {
            all.add(ObservationCapabilities.RESPONSE_WRITTEN);
            all.add(ObservationCapabilities.RESPONSE_ERRORS);
        }
        if (holdsAdvertised) {
            all.addAll(HOLDS);
        }
        if (connectionFaultsAdvertised) {
            all.addAll(CONNECTION_FAULTS);
        }
        if (securityAdvertised) {
            all.addAll(SECURITY);
        }
        all.removeIf(id -> notAdvertised.contains(id.value()));
        return new BackendCapabilities(all);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        return missing.isEmpty() ? new PreflightResult.Supported() : new PreflightResult.Unsupported(missing, "missing " + missing);
    }

    @Override
    public synchronized ClusterSession start(ClusterSpecification spec) {
        var gate = startGate;
        if (gate != null) {
            startEntered.countDown();
            try {
                if (!gate.await(10, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("start gate watchdog");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted at start gate", e);
            }
        }
        if (failStart) {
            throw new IllegalStateException("the backend broke while starting");
        }
        specifications.add(spec);
        Session session = new Session("scripted-" + (sessions.size() + 1));
        if (compatibilityPresented) {
            session.compatibility = Optional.of(presented(spec, effectiveApis));
        }
        sessions.add(session);
        return session;
    }

    synchronized Session last() {
        return sessions.get(sessions.size() - 1);
    }

    synchronized int open() {
        return (int) sessions.stream().filter(s -> !s.isClosed()).count();
    }

    final class Session implements ClusterSession {
        private final ClusterSessionId id;
        private final Object lock = sharedOrFresh("lock", Object::new);
        private final List<ScenarioEvent> log = sharedOrFresh("log", ArrayList::new);
        private boolean closed;
        private int requests;
        /** The rules the backend holds, by id. Guarded by {@code lock}. */
        private final Map<RuleId, FaultRule> armed = sharedOrFresh("armed", LinkedHashMap::new);
        private final BackendCapabilities capabilities;
        /** When set, this session answers its own state reads with it, whatever the backend's script says. */
        volatile Function<StateRequest, StateSnapshot> ownStateScript;
        /** The connection rules the backend holds, by id, and the event that recorded each arming. Guarded by {@code lock}. */
        private final Map<RuleId, studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule> connectionArmed = new LinkedHashMap<>();
        private final Map<RuleId, EventId> connectionArmedEvents = new LinkedHashMap<>();
        /** The latest arming of each rule id, and the holds made so far: a hold belongs to the arming that made it. */
        private final Map<RuleId, Integer> armings = sharedOrFresh("armings", LinkedHashMap::new);

        /** The generation of the arming a rule-bound event of {@code rule} belongs to: this backend stamps every one. */
        private OptionalLong stamp(RuleId rule) {
            return stampArming(armings.getOrDefault(rule, 0));
        }

        private OptionalLong stampArming(int arming) {
            return arming > 0 ? OptionalLong.of(arming) : OptionalLong.empty();
        }
        private final List<Held> holds = sharedOrFresh("holds", ArrayList::new);
        private int holdsMade;

        /** One hold of the scripted backend: a request held before apply, or a response withheld. */
        private final class Held {
            final RuleId rule;
            final RequestId request;
            final HoldId id;
            final boolean response;
            final int arming;
            EventId cause;
            HoldOutcome outcome;
            /** What the scripted backend reports became of a retained response when it is released; null for a hold that is not retained. */
            studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery deliveryOnRelease;

            Held(RuleId rule, RequestId request, boolean response) {
                this.rule = rule;
                this.request = request;
                this.id = new HoldId("hold-" + (++holdsMade));
                this.response = response;
                this.arming = armings.getOrDefault(rule, 0);
            }
        }

        /** The workload's Produce is held before it is applied by the armed rule: observed, matched, held. Returns the request. */
        RequestId holdRequest(String rule) {
            synchronized (lock) {
                EventId matched = recordMatched(rule);
                RequestId request = new RequestId("r" + requests);
                long seq = log.size() + 1;
                EventId applied = new EventId("e" + seq);
                log.add(new ScenarioEvent.FaultApplied(
                        applied, seq, clock.instant(), new RuleId(rule), request, RequestPhase.BEFORE_APPLY, "hold-request",
                        Optional.of(matched), stamp(new RuleId(rule))));
                Held held = new Held(new RuleId(rule), request, false);
                held.cause = applied;
                holds.add(held);
                lock.notifyAll();
                return request;
            }
        }

        /** The workload's Produce was applied and its response is withheld by the armed rule. Returns the request. */
        RequestId withholdResponse(String rule) {
            synchronized (lock) {
                EventId matched = recordMatched(rule);
                RequestId request = new RequestId("r" + requests);
                long seq = log.size() + 1;
                EventId applied = new EventId("e" + seq);
                log.add(new ScenarioEvent.FaultApplied(
                        applied, seq, clock.instant(), new RuleId(rule), request, RequestPhase.BEFORE_SEND, "withhold-response",
                        Optional.of(matched), stamp(new RuleId(rule))));
                Held held = new Held(new RuleId(rule), request, true);
                EventId withheld = new EventId("e" + (seq + 1));
                log.add(new ScenarioEvent.ResponseWithheld(
                        withheld, seq + 1, clock.instant(), held.id, held.rule, request, Optional.of(applied), stamp(held.rule)));
                held.cause = withheld;
                holds.add(held);
                lock.notifyAll();
                return request;
            }
        }

        /**
         * The workload's Produce was applied and its response is retained across the peer's close: a release reports {@code onRelease}.
         * Returns the request.
         */
        RequestId retainResponse(String rule, studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery onRelease) {
            RequestId request = withholdResponse(rule);
            synchronized (lock) {
                for (Held held : holds) {
                    if (held.request.equals(request)) {
                        held.deliveryOnRelease = onRelease;
                    }
                }
            }
            return request;
        }

        /** The data-plane connection of every held request is lost: each unresolved hold is discarded, but a retained response is not. */
        void loseConnections() {
            synchronized (lock) {
                for (Held held : holds) {
                    if (held.deliveryOnRelease != null) {
                        continue; // a close of the peer resolves nothing for a retained response
                    }
                    resolve(held, HoldState.DISCARDED, HoldCause.CONNECTION_LOST);
                }
                lock.notifyAll();
            }
        }

        /** The retention bound of every retained response passes: each unresolved one is dropped. */
        void expireRetention() {
            synchronized (lock) {
                for (Held held : holds) {
                    if (held.deliveryOnRelease != null) {
                        resolve(held, HoldState.DISCARDED, HoldCause.RETENTION_EXPIRED);
                    }
                }
                lock.notifyAll();
            }
        }

        /** Resolves a hold once: the first resolution decides. Call with {@code lock} held. */
        private HoldOutcome resolve(Held held, HoldState state, HoldCause cause) {
            if (held.outcome != null) {
                return held.outcome;
            }
            Optional<studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery> delivery =
                    held.response && state == HoldState.RELEASED && held.deliveryOnRelease != null
                            ? Optional.of(held.deliveryOnRelease) : Optional.empty();
            held.outcome = new HoldOutcome(held.id, held.request, state, cause, delivery);
            long seq = log.size() + 1;
            if (held.response) {
                log.add(new ScenarioEvent.ResponseReleased(
                        new EventId("e" + seq), seq, clock.instant(), held.id, held.request, state, cause, Optional.of(held.cause), delivery));
            } else {
                log.add(new ScenarioEvent.RequestHoldResolved(
                        new EventId("e" + seq), seq, clock.instant(), held.id, held.rule, held.request,
                        new studio.goodlabs.kafka.kestrel.domain.event.ConnectionId("conn-1"), state, cause,
                        Optional.of(held.cause), stampArming(held.arming)));
            }
            return held.outcome;
        }

        Session(String id) {
            this.id = new ClusterSessionId(id);
            this.capabilities = ScriptedBackend.this.capabilities();
        }

        /** The ids of the rules the backend holds now. */
        Set<RuleId> armedRules() {
            synchronized (lock) {
                return new java.util.TreeSet<>(java.util.Comparator.comparing(RuleId::value)) {
                    {
                        addAll(armed.keySet());
                    }
                };
            }
        }

        /** The backend closes one admitted connection because of an availability transition: one close with the reason of the outage. */
        void outage(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason reason, String connection) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.ConnectionClosed(
                        new EventId("e" + seq), seq, clock.instant(), reason,
                        Optional.empty(), Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ConnectionId(connection)),
                        Optional.empty()));
                lock.notifyAll();
            }
        }

        /** The connection rule as the backend received it, or null. */
        studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule connectionRuleOf(String rule) {
            synchronized (lock) {
                return connectionArmed.get(new RuleId(rule));
            }
        }

        /** The backend refuses one connection at accept for the rule: a ConnectionClosed(REFUSED) caused by the arming. */
        void refused(String rule) {
            synchronized (lock) {
                EventId armedEvent = connectionArmedEvents.get(new RuleId(rule));
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.ConnectionClosed(
                        new EventId("e" + seq), seq, clock.instant(), studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.REFUSED,
                        Optional.empty(), Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ConnectionId("refused-" + seq)),
                        Optional.of(armedEvent)));
                lock.notifyAll();
            }
        }

        /** The backend stalls one connection for the rule: a ConnectionStalled caused by the arming. */
        void stalled(String rule) {
            synchronized (lock) {
                EventId armedEvent = connectionArmedEvents.get(new RuleId(rule));
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.ConnectionStalled(
                        new EventId("e" + seq), seq, clock.instant(), new RuleId(rule),
                        Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ConnectionId("stalled-" + seq)),
                        Optional.of(armedEvent)));
                lock.notifyAll();
            }
        }

        /** The rule as the backend received it, or null. */
        FaultRule ruleOf(String rule) {
            synchronized (lock) {
                return armed.get(new RuleId(rule));
            }
        }

        /** A Produce request reaches the cluster and the rule's trigger fires on it: a RequestObserved and a RuleMatched. */
        void matched(String rule) {
            synchronized (lock) {
                recordMatched(rule);
                lock.notifyAll();
            }
        }

        /** A Produce request matches the rule and the backend records that it executed the action. */
        void matchedAndApplied(String rule, RequestPhase phase, String actionKind) {
            synchronized (lock) {
                EventId matched = recordMatched(rule);
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.FaultApplied(
                        new EventId("e" + seq), seq, clock.instant(), new RuleId(rule), new RequestId("r" + requests), phase, actionKind,
                        Optional.of(matched), stamp(new RuleId(rule))));
                lock.notifyAll();
            }
        }

        private EventId recordMatched(String rule) {
            long seq = log.size() + 1;
            RequestId request = new RequestId("r" + (++requests));
            EventId observed = new EventId("e" + seq);
            // The request is bound to a connection, as a request a hold can hold must be (a resolution names it).
            log.add(new ScenarioEvent.RequestObserved(
                    observed, seq, clock.instant(), request, KafkaApiKey.of(0), (short) 9, 1, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                    Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ConnectionId("conn-1")), Optional.empty()));
            long matchedSeq = seq + 1;
            EventId matched = new EventId("e" + matchedSeq);
            log.add(new ScenarioEvent.RuleMatched(
                    matched, matchedSeq, clock.instant(), new RuleId(rule), request, "cluster", Optional.of(observed), stamp(new RuleId(rule))));
            return matched;
        }

        /** Events recorded so far, for a test that asserts what the backend saw. */
        List<ScenarioEvent> events() {
            synchronized (lock) {
                return List.copyOf(log);
            }
        }

        /** One request reaches the cluster and is observed, with no typed field reported. */
        void request() {
            record(false);
        }

        /** One request of {@code api} that reports {@code details}, so a detail is present on exactly this event. */
        void requestWithDetails(int api, int version, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails details) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, clock.instant(), new RequestId("r" + (++requests)), KafkaApiKey.of(api),
                        (short) version, 1, List.of(), false, Optional.empty(), Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.empty(), false, Optional.empty(), details, Optional.empty()));
                lock.notifyAll();
            }
        }

        /** One request of {@code api} that names the partitions (the attribution is complete unless {@code truncated}); the id it is answered by is returned. */
        String requestNaming(int api, List<studio.goodlabs.kafka.kestrel.domain.event.PartitionReference> partitions, boolean truncated) {
            synchronized (lock) {
                long seq = log.size() + 1;
                String id = "r" + (++requests);
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, clock.instant(), new RequestId(id), KafkaApiKey.of(api), (short) 9, 1, partitions, truncated,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false, Optional.empty()));
                lock.notifyAll();
                return id;
            }
        }

        /** The response to a request that reports its errors: the top-level code and one code per partition entity, the list cut when {@code truncated}. */
        void response(String request, int top, boolean truncated, studio.goodlabs.kafka.kestrel.domain.event.PartitionReference partition, int... entityCodes) {
            synchronized (lock) {
                long seq = log.size() + 1;
                List<studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors.EntityError> entities = new ArrayList<>();
                for (int code : entityCodes) {
                    entities.add(new studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors.EntityError(
                            new studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors.Entity.Partition(partition),
                            studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(code)));
                }
                var topLevel = Optional.of(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(top));
                log.add(new ScenarioEvent.ResponseWritten(new EventId("e" + seq), seq, clock.instant(), new RequestId(request), topLevel,
                        Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors(topLevel, entities, truncated)), Optional.of(new EventId("e1"))));
                lock.notifyAll();
            }
        }

        /** The response to a request whose errors the backend did not report at all. */
        void responseUnreported(String request) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.ResponseWritten(new EventId("e" + seq), seq, clock.instant(), new RequestId(request), Optional.empty(), Optional.empty(),
                        Optional.of(new EventId("e1"))));
                lock.notifyAll();
            }
        }

        /** One request that also carries a producer identity, so a typed field is present on exactly this event. */
        void requestWithProducer() {
            record(true);
        }

        /** One Produce that reports the acknowledgment mode the client sent. */
        void requestWithAcks(short acks) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, clock.instant(), new RequestId("acks" + seq), KafkaApiKey.of(0), (short) 9, 1,
                        List.of(), false, Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                        Optional.empty(), java.util.OptionalInt.of(acks), Optional.empty()));
                lock.notifyAll();
            }
        }

        /** One request whose observation is large: it names a partition of a topic with a long name. */
        void largeRequest(int bytes) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, clock.instant(), new RequestId("big" + seq), KafkaApiKey.of(0), (short) 9, 1,
                        List.of(new studio.goodlabs.kafka.kestrel.domain.event.PartitionReference(
                                new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("x".repeat(bytes)), 0)),
                        false, Optional.empty()));
                lock.notifyAll();
            }
        }

        private void record(boolean producer) {
            synchronized (lock) {
                long seq = log.size() + 1;
                RequestId request = new RequestId("r" + (++requests));
                Optional<studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity> identity = producer
                        ? Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity(
                                7L, (short) 1, Optional.empty(), List.of(), false))
                        : Optional.empty();
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, clock.instant(), request, KafkaApiKey.of(0), (short) 9, 1, List.of(), false,
                        identity, Optional.empty(), Optional.empty(), Optional.empty()));
                lock.notifyAll();
            }
        }

        boolean isClosed() {
            synchronized (lock) {
                return closed;
            }
        }

        /** What the session reports as its effective compatibility (the promise kept), or nothing. */
        volatile Optional<studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility> compatibility = Optional.empty();

        @Override
        public Optional<studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility> effectiveCompatibility() {
            return compatibility;
        }

        @Override
        public ClusterSessionId id() {
            return id;
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return new BootstrapEndpoints(List.of("127.0.0.1:9092"));
        }

        @Override
        public java.util.Optional<BootstrapEndpoints> witnessEndpoints() {
            java.util.List<String> witness = ScriptedBackend.this.witnessAddresses;
            return witness.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of(new BootstrapEndpoints(witness));
        }

        @Override
        public java.util.Optional<BootstrapEndpoints> controllerEndpoints() {
            java.util.List<String> controller = ScriptedBackend.this.controllerAddresses;
            return controller.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of(new BootstrapEndpoints(controller));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return capabilities;
        }

        @Override
        public FaultInjectionPort faults() {
            if (!capabilities.supports(CoreCapabilities.FAULT_ARMING)) {
                throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.FAULT_ARMING), "no faults");
            }
            return new FaultInjectionPort() {
                @Override
                public ArmedRule arm(FaultRule rule) {
                    arms.incrementAndGet();
                    java.util.concurrent.CountDownLatch gate = armGate;
                    if (gate != null && (armGateRule == null || armGateRule.equals(rule.id().value()))) {
                        armEntered.countDown();
                        try {
                            gate.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    synchronized (lock) {
                        if (closed) {
                            throw new BackendError.Closed("arming after the session closed");
                        }
                        if (armed.containsKey(rule.id())) {
                            throw new BackendError.AlreadyExists("rule " + rule.id() + " is armed");
                        }
                        java.util.function.Supplier<RuntimeException> failure = armFailure;
                        if (failure != null) {
                            if (armApplies) {
                                armed.put(rule.id(), rule);
                            }
                            throw failure.get();
                        }
                        armed.put(rule.id(), rule);
                        armings.merge(rule.id(), 1, Integer::sum);
                        long seq = log.size() + 1;
                        log.add(new ScenarioEvent.RuleArmed(new EventId("e" + seq), seq, clock.instant(), rule.id(), Optional.empty(), stamp(rule.id())));
                        lock.notifyAll();
                        return new ArmedRule(rule.id(), OptionalLong.of(seq));
                    }
                }

                @Override
                public ArmedRule armConnection(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                    arms.incrementAndGet();
                    Set<CapabilityId> missing = new java.util.TreeSet<>(java.util.Comparator.comparing(CapabilityId::value));
                    for (CapabilityId needed : rule.required()) {
                        if (!capabilities.supports(needed)) {
                            missing.add(needed);
                        }
                    }
                    if (!missing.isEmpty()) {
                        throw new BackendError.CapabilityMissing(missing, "no such connection rule");
                    }
                    synchronized (lock) {
                        if (closed) {
                            throw new BackendError.Closed("arming after the session closed");
                        }
                        if (armed.containsKey(rule.id()) || connectionArmed.containsKey(rule.id())) {
                            throw new BackendError.AlreadyExists("rule " + rule.id() + " is armed");
                        }
                        java.util.function.Supplier<RuntimeException> failure = armFailure;
                        if (failure != null) {
                            if (armApplies) {
                                connectionArmed.put(rule.id(), rule);
                            }
                            throw failure.get();
                        }
                        connectionArmed.put(rule.id(), rule);
                        long seq = log.size() + 1;
                        EventId event = new EventId("e" + seq);
                        connectionArmedEvents.put(rule.id(), event);
                        log.add(new ScenarioEvent.RuleArmed(event, seq, clock.instant(), rule.id(), Optional.empty(), OptionalLong.empty()));
                        lock.notifyAll();
                        return new ArmedRule(rule.id(), OptionalLong.of(seq));
                    }
                }

                @Override
                public List<HoldOutcome> release(RuleId rule) {
                    releases.incrementAndGet();
                    if (!capabilities.supports(new CapabilityId("fault.before-apply.hold.api-0.signal"))) {
                        throw new BackendError.CapabilityMissing(Set.of(), "this session offers no holds");
                    }
                    synchronized (lock) {
                        if (closed) {
                            throw new BackendError.Closed("releasing after the session closed");
                        }
                        List<Held> mine = holds.stream()
                                .filter(h -> h.rule.equals(rule) && h.arming == armings.getOrDefault(rule, 0))
                                .toList();
                        if (mine.isEmpty()) {
                            throw new BackendError.NotFound("rule " + rule + " holds nothing");
                        }
                        java.util.function.Supplier<RuntimeException> failure = releaseFailure;
                        if (failure != null && !releaseApplies) {
                            throw failure.get();
                        }
                        List<HoldOutcome> outcomes = new ArrayList<>();
                        for (Held held : mine) {
                            outcomes.add(resolve(held, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
                        }
                        lock.notifyAll();
                        if (failure != null) {
                            throw failure.get();
                        }
                        return outcomes;
                    }
                }

                @Override
                public void disarm(RuleId rule) {
                    disarms.incrementAndGet();
                    synchronized (lock) {
                        java.util.function.Supplier<RuntimeException> failure = disarmFailure;
                        if (failure != null) {
                            throw failure.get();
                        }
                        if (armed.remove(rule) == null && connectionArmed.remove(rule) == null) {
                            throw new BackendError.NotFound("no rule " + rule + " is armed");
                        }
                    }
                }
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            if (!capabilities.supports(CoreCapabilities.CLUSTER_MUTATION)) {
                throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.CLUSTER_MUTATION), "no mutations");
            }
            return new ClusterMutationPort() {
                @Override public void execute(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
                    if (!capabilities.supports(new CapabilityId("cluster.mutation." + mutation.kind()))) {
                        throw new BackendError.CapabilityMissing(mutation.requiredCapabilities(), "this double applies create-topic only");
                    }
                    java.util.function.Supplier<RuntimeException> failure = mutationFailure;
                    if (failure != null) {
                        throw failure.get();
                    }
                    mutationsApplied.add(mutation);
                }

                @Override public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult executeWithResult(
                        studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
                    CapabilityId needed = new CapabilityId("cluster.mutation.result." + mutation.kind());
                    if (!capabilities.supports(needed)) {
                        throw new BackendError.CapabilityMissing(Set.of(needed), "this double reports add-broker and create-topic only");
                    }
                    execute(mutation);
                    return mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AddBroker
                            ? new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult.BrokerAdded(
                                    new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0))
                            : new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult.Applied(mutation.kind());
                }
            };
        }

        @Override
        public StateInspectionPort state() {
            return request -> {
                Function<StateRequest, StateSnapshot> script = ownStateScript != null ? ownStateScript : stateScript;
                if (script == null) {
                    throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.STATE_INSPECTION), "no state");
                }
                stateReads.incrementAndGet();
                synchronized (lock) {
                    if (closed) {
                        throw new BackendError.Closed("state read after the session closed");
                    }
                }
                return script.apply(request);
            };
        }

        @Override
        public ClusterObservationPort observations() {
            return position -> subscriber -> subscribe(position, subscriber);
        }

        @Override
        public void close() {
            java.util.concurrent.CountDownLatch gate = closeGate;
            if (gate != null) {
                closeEntered.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            synchronized (lock) {
                if (closed) {
                    return;
                }
                if (failClose) {
                    throw new BackendError.TransportFailure("closing the session failed", null);
                }
                for (Held held : holds) {
                    resolve(held, HoldState.DISCARDED, HoldCause.SESSION_CLOSED);
                }
                closed = true;
                closes.incrementAndGet();
                lock.notifyAll();
            }
        }

        private void subscribe(ReplayPosition position, Flow.Subscriber<? super ScenarioEvent> subscriber) {
            lastSubscribeUnderACallContext = io.grpc.Context.current() != io.grpc.Context.ROOT;
            long first;
            synchronized (lock) {
                first = position instanceof ReplayPosition.From from ? from.sequence() : log.size() + 1L;
            }
            Delivery delivery = new Delivery(subscriber, first);
            subscriber.onSubscribe(delivery);
            Thread thread = new Thread(delivery::run, "scripted-delivery");
            thread.setDaemon(true);
            thread.start();
        }

        private final class Delivery implements Flow.Subscription {
            private final Flow.Subscriber<? super ScenarioEvent> subscriber;
            private long next;
            private long demand;
            private boolean cancelled;
            private boolean counted;

            Delivery(Flow.Subscriber<? super ScenarioEvent> subscriber, long first) {
                this.subscriber = subscriber;
                this.next = first;
                subscriptionsOpened.incrementAndGet();
            }

            /** Counts the end of this subscription once, however it ends. Called with {@code lock} held. */
            private void end() {
                if (!counted) {
                    counted = true;
                    subscriptionsEnded.incrementAndGet();
                }
            }

            @Override
            public void request(long n) {
                synchronized (lock) {
                    demand += n;
                    lock.notifyAll();
                }
            }

            @Override
            public void cancel() {
                synchronized (lock) {
                    cancelled = true;
                    end();
                    lock.notifyAll();
                }
            }

            void run() {
                try {
                    while (true) {
                        ScenarioEvent event;
                        synchronized (lock) {
                            while (true) {
                                if (cancelled) {
                                    return;
                                }
                                if (next <= log.size() && demand > 0) {
                                    event = log.get((int) (next - 1));
                                    next++;
                                    demand--;
                                    break;
                                }
                                if (closed && next > log.size()) {
                                    end();
                                    subscriber.onComplete();
                                    return;
                                }
                                lock.wait();
                            }
                        }
                        subscriber.onNext(event);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
