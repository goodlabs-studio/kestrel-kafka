package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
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
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.FetchSession;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A test double that implements the observation contract (ADR-0006) in memory: a count-bounded
 * recorder with a gap-free sequence, strict replay and per-subscription failure. It exists to show
 * that the contract can be passed and, with a {@link Flaw}, that each rule it states is really
 * checked. It is a double for the contract suite, not a simulator.
 */
public final class ObservingBackend implements ClusterBackend {

    private static final PartitionReference CONTRACT_PARTITION =
            new PartitionReference(new TopicReference.Resolved("contract-topic"), 0);

    /** One deliberate departure from the contract. */
    public enum Flaw {
        NONE,
        /** arm acknowledges but never returns the cursor. */
        NO_CURSOR,
        /** arm returns a cursor that is not its RuleArmed event. */
        WRONG_CURSOR,
        /** The sequence skips a number now and then. */
        GAPS,
        /** An evicted start position silently starts from the oldest retained event. */
        STARTS_AT_OLDEST,
        /** A subscriber whose next event was evicted is handed a later one. */
        SKIPS_AHEAD,
        /** A subscription lost to eviction fails every other subscription too. */
        LOSS_POISONS_ALL,
        /** A live subscription replays what was retained before it. */
        LIVE_REPLAYS_RETAINED,
        /** Closing completes subscriptions without delivering what they still need. */
        CLOSE_DROPS_RETAINED,
        /** Closing completes normally even when a needed event was evicted. */
        CLOSE_COMPLETES_OVER_GAP,
        /** ResponseWritten is advertised but never recorded. */
        OMITS_RESPONSE_WRITTEN,
        /** RuleMatched is recorded with no relation to its request. */
        MATCHED_WITHOUT_CAUSE_ORDER,
        /** ConnectionClosed is recorded before the request that caused it. */
        CLOSE_BEFORE_REQUEST,
        /** A close caused by a fault does not name the fault. */
        FAULT_CLOSE_WITHOUT_CAUSE,
        /** Subscribing fails once a session already has subscribers: the contract must fail, not hang. */
        SUBSCRIBE_FAILS_UNDER_LOAD,
        /** A producer that is not idempotent is reported with the identity 0/0 instead of -1/-1. */
        IDENTITY_ZEROED,
        /** Every Produce is reported under a new producer id. */
        IDENTITY_NEW_ID_PER_REQUEST,
        /** The base sequence never advances. */
        IDENTITY_STUCK_SEQUENCE,
        /** The session epoch of a Fetch never advances. */
        FETCH_EPOCH_STUCK,
        /** Every request, a Produce too, is reported with a fetch session. */
        FETCH_SESSION_ON_EVERY_REQUEST,
        /** A rule id that is already armed is refused as a transport failure instead of already-exists (#160). */
        DUPLICATE_ARM_UNTYPED,
        /** Disarming a rule that is not armed silently succeeds instead of being not-found (#160). */
        UNKNOWN_DISARM_SILENT,
        /** The member id assigned by the broker is reported as the empty id. */
        GROUP_MEMBER_ID_EMPTY,
        /** The static instance id is not reported. */
        GROUP_INSTANCE_DROPPED,
        /** A generation that was not on the wire is reported as 0 on a JoinGroup. */
        GROUP_GENERATION_ZERO_ON_JOIN,
        /** Every request, a Produce too, is reported with a group identity. */
        GROUP_ON_EVERY_REQUEST,
        /** The member epoch of a consumer-protocol heartbeat is not reported. */
        GROUP_MEMBER_EPOCH_MISSING,
        /** The member epoch is reported as the classic generation. */
        GROUP_EPOCH_AS_GENERATION,
        /** A Produce response is reported with a top-level code it does not have. */
        ERRORS_PRODUCE_TOP_LEVEL_ZERO,
        /** The partitions of a successful response are left out instead of reported as NONE. */
        ERRORS_ZERO_OMITTED,
        /** Only the top level of a response is reported: the partition errors are dropped. */
        ERRORS_TOP_LEVEL_ONLY,
        /** A failed partition is reported as NONE. */
        ERRORS_PARTITION_CODE_NONE,
        /** An OffsetFetch reports its groups but not the partitions under them. */
        ERRORS_OFFSET_FETCH_NESTED_DROPPED,
        /** The ambiguous commit value is reported as a classic generation. */
        GROUP_COMMIT_VALUE_AS_GENERATION,
        /** The request size is the same whatever the request carried. */
        BYTES_REQUEST_CONSTANT,
        /** A response is reported with a size of 0. */
        BYTES_RESPONSE_ZERO,
        /** Every request is reported on a connection of its own, so one connection's events do not share an identity. */
        CONNECTION_PER_REQUEST,
        /** Every client is reported on the same connection, so two clients are not told apart. */
        CONNECTION_SHARED_BY_CLIENTS,
        /** A response is reported on another connection than its request. */
        RESPONSE_ON_OTHER_CONNECTION,
        /** A closed connection is reported closed twice. */
        CLOSE_REPORTED_TWICE,
        /** A connection is named whether or not the capability is advertised (a default). */
        CONNECTION_NAMED_WITHOUT_CAPABILITY
    }

    /** One deliberate departure from the state witness contract (#62): each must be caught by {@link StateWitnessContract}. */
    public enum StateFlaw {
        NONE,
        /** A group that never committed is reported with offset 0 instead of no offset. */
        COMMIT_DEFAULTS_TO_ZERO,
        /** Every group sees the commit of the last one that committed. */
        COMMITS_SHARED_BETWEEN_GROUPS,
        /** The high watermark is one more than what was produced. */
        HIGH_WATERMARK_OFF_BY_ONE,
        /** A partition that does not exist is answered with zero offsets instead of not-found. */
        UNKNOWN_PARTITION_ZEROED,
        /** A log read that stopped at its bound says it is complete. */
        BOUNDED_LOG_SAYS_COMPLETE,
        /** A log read leaves out the first record. */
        LOG_DROPS_FIRST_RECORD,
        /** The frontier is one event behind what the witness reflects: events it claims to include are not there. */
        FRONTIER_BEHIND,
        /** A guarantee the backend does not advertise is answered with a weaker witness instead of refused. */
        GUARANTEE_WEAKENED_NOT_REFUSED,
        /** A witness kind the backend does not advertise is answered instead of refused. */
        UNADVERTISED_KIND_ANSWERED,
        /** The state of a closed session can still be read. */
        READ_AFTER_CLOSE_WORKS,
        /** A session reads the state of every session of the backend. */
        STATE_SHARED_BETWEEN_SESSIONS
    }

    /**
     * One deliberate departure from the OffsetCommit fault contract (#56): each must be caught by
     * {@link OffsetCommitFaultContract}.
     */
    public enum CommitFlaw {
        NONE,
        /** A commit that was answered with an error is applied all the same. */
        APPLIES_THE_FAILED_COMMIT,
        /** A rule for one group counts and matches the commits of every group. */
        IGNORES_THE_GROUP,
        /** Of two overlapping rules the later armed one is applied. */
        LATER_RULE_WINS,
        /** The fault is applied but never recorded as applied. */
        FAULT_NOT_RECORDED,
        /** The client is acknowledged although the commit was answered with an error. */
        CLIENT_TOLD_NOTHING,
        /** A rule the backend does not advertise a cell for is armed instead of refused. */
        UNADVERTISED_CELL_ARMED,
        /** Every armed rule is reported as matched by a commit, whether it selected it or not. */
        MATCHES_EVERY_RULE
    }

    private static final Set<Integer> CLIENT_RETRIED = Set.of(14, 15, 16);

    /** What the double can do to an OffsetCommit: the cells the offset-commit fault contract proves. */
    public static final Set<CapabilityId> OFFSET_COMMIT_FAULTS = Set.of(
            new CapabilityId("fault.before-apply.error.api-8.code-12"),
            new CapabilityId("fault.before-apply.error.api-8.code-15"),
            new CapabilityId("fault.before-apply.error.api-8.code-16"),
            new CapabilityId("fault.before-apply.error.api-8.code-29"),
            new CapabilityId("fault.before-apply.error.api-8.code-30"),
            new CapabilityId("fault.observe.api-8"),
            new CapabilityId("fault.match.api-8.group"));

    /** Everything the double can say about state: inspection, the three kinds and the at-least-frontier guarantee. */
    public static final Set<CapabilityId> ALL_STATE = Set.of(
            CoreCapabilities.STATE_INSPECTION,
            StateWitnessContract.COMMITTED,
            StateWitnessContract.PARTITION_OFFSETS,
            StateWitnessContract.LOG,
            StateWitnessContract.AT_LEAST);

    public static final Set<CapabilityId> ALL_OBSERVATION = Set.of(
            CoreCapabilities.FAULT_ARMING,
            CoreCapabilities.OBSERVATION,
            ObservationCapabilities.RULE_ARMED,
            ObservationCapabilities.REQUEST_OBSERVED,
            ObservationCapabilities.RULE_MATCHED,
            ObservationCapabilities.FAULT_APPLIED,
            ObservationCapabilities.RESPONSE_WRITTEN,
            ObservationCapabilities.CONNECTION_CLOSED,
            ObservationCapabilities.PRODUCER_IDENTITY,
            ObservationCapabilities.FETCH_SESSION,
            ObservationCapabilities.GROUP_MEMBER,
            ObservationCapabilities.RESPONSE_ERRORS,
            ObservationCapabilities.REQUEST_BYTES,
            ObservationCapabilities.RESPONSE_BYTES,
            ObservationCapabilities.REQUEST_CONNECTION,
            ObservationCapabilities.RESPONSE_CONNECTION,
            ObservationCapabilities.CONNECTION_CLOSED_CONNECTION);

    /** Everything the double can observe and everything it can say about state. */
    public static final Set<CapabilityId> ALL_OBSERVATION_AND_STATE = unionOf(ALL_OBSERVATION, ALL_STATE);

    private static Set<CapabilityId> unionOf(Set<CapabilityId> a, Set<CapabilityId> b) {
        Set<CapabilityId> all = new java.util.HashSet<>(a);
        all.addAll(b);
        return Set.copyOf(all);
    }

    /** Everything the double observes, says about state, and can do to an OffsetCommit. */
    public static final Set<CapabilityId> ALL_CAPABILITIES = unionOf(ALL_OBSERVATION_AND_STATE, OFFSET_COMMIT_FAULTS);

    private volatile CommitFlaw commitFlaw = CommitFlaw.NONE;

    /** This double, with this deliberate departure from the OffsetCommit fault contract. */
    public ObservingBackend withCommitFlaw(CommitFlaw commitFlaw) {
        this.commitFlaw = commitFlaw;
        return this;
    }

    private final Set<CapabilityId> advertised;
    private final int retention;
    private final Flaw flaw;
    private final boolean asynchronousDelivery;
    private final StateFlaw stateFlaw;
    /** The state every session shares when the double is flawed that way. */
    private final StateModel sharedState = new StateModel();
    private final AtomicLong sessions = new AtomicLong();
    private final List<Session> started = new ArrayList<>();

    public ObservingBackend(Set<CapabilityId> advertised, int retention, Flaw flaw) {
        this(advertised, retention, flaw, false);
    }

    /**
     * @param asynchronousDelivery deliver to subscribers from another thread after a short delay, as a
     *     backend behind a control protocol would, so the contracts cannot rely on synchronous delivery
     */
    public ObservingBackend(Set<CapabilityId> advertised, int retention, Flaw flaw, boolean asynchronousDelivery) {
        this(advertised, retention, flaw, asynchronousDelivery, StateFlaw.NONE);
    }

    private ObservingBackend(
            Set<CapabilityId> advertised, int retention, Flaw flaw, boolean asynchronousDelivery, StateFlaw stateFlaw) {
        this.advertised = Set.copyOf(advertised);
        this.retention = retention;
        this.flaw = flaw;
        this.asynchronousDelivery = asynchronousDelivery;
        this.stateFlaw = stateFlaw;
    }

    /** The same double, with this deliberate departure from the state witness contract. */
    public ObservingBackend withStateFlaw(StateFlaw stateFlaw) {
        return new ObservingBackend(advertised, retention, flaw, asynchronousDelivery, stateFlaw);
    }

    /** The log and the commits of one session: what a witness reads. */
    private static final class StateModel {
        final List<StateValue.LogRecord> log = new ArrayList<>();
        final Map<String, Long> commits = new HashMap<>();
    }

    private static final TopicPartition STATE_PARTITION = new TopicPartition("contract-topic", 0);

    /** What a backend's test class supplies so the double holds state a witness can read. */
    public StateTraffic stateTraffic() {
        return new StateTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public void produceKeyed(ClusterSession session, List<String> keys) {
                for (String key : keys) {
                    ((Session) session).produceRecord(key);
                }
            }

            @Override
            public void consumeAndCommit(ClusterSession session, String group, int records) {
                ((Session) session).commit(group, records);
            }
        };
    }

    /** What a backend's test class supplies so the double handles OffsetCommits the way an unmodified client's are. */
    public OffsetCommitTraffic offsetCommitTraffic() {
        return new OffsetCommitTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public CommitResult commit(ClusterSession session, String group, long offset) {
                return ((Session) session).commitOffset(group, offset);
            }
        };
    }

    @Override
    public BackendCapabilities capabilities() {
        return new BackendCapabilities(advertised);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        return missing.isEmpty()
                ? new PreflightResult.Supported()
                : new PreflightResult.Unsupported(missing, "observing double does not provide " + missing);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        Session session = new Session("observing-" + sessions.incrementAndGet());
        synchronized (started) {
            started.add(session);
        }
        return session;
    }

    /** What a backend's test class supplies: one request handled, with the events a real backend would record. */
    public ObservationTraffic traffic() {
        return new ObservationTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public void sendRequest(ClusterSession session) {
                ((Session) session).handleRequest(false);
            }

            @Override
            public void fetchBeyondTheEndOfTheLog(ClusterSession session) {
                ((Session) session).handleFetchBeyondTheEndOfTheLog();
            }

            @Override
            public void sendFetches(ClusterSession session, int count) {
                ((Session) session).handleFetches(count);
            }

            @Override
            public void sendRequestWithPayload(ClusterSession session, int payloadBytes) {
                ((Session) session).handleRequest(false, payloadBytes);
            }

            @Override
            public void runConsumerProtocolMember(ClusterSession session, String group) {
                ((Session) session).handleConsumerProtocolMember(group);
            }

            @Override
            public void runStaticGroupMember(ClusterSession session, String group, String instanceId) {
                ((Session) session).handleGroupMember(group, instanceId);
            }

            @Override
            public void sendIdempotentProduces(ClusterSession session, int count) {
                for (int i = 0; i < count; i++) {
                    ((Session) session).handleRequest(true);
                }
            }

            @Override
            public void sendProducesFromClient(ClusterSession session, int produces) {
                ((Session) session).handleClient(produces);
            }

            @Override
            public void closeConnection(ClusterSession session) {
                ((Session) session).closeClientConnection();
            }
        };
    }

    private final class Session implements ClusterSession {

        private final ClusterSessionId id;
        private final Object lock = new Object();
        private final List<ScenarioEvent> retained = new ArrayList<>();
        private final List<Subscription> subscriptions = new ArrayList<>();
        private long nextSequence = 1;
        private long requests;
        private long connections; // the last connection number given out
        private long current; // the connection the next request arrives on, 0 when there is none
        private int nextSequenceOfProducer;
        private long lastSequence;
        private boolean closed;
        private final List<FaultRule> armedRules = new ArrayList<>();

        Session(String id) {
            this.id = new ClusterSessionId(id);
        }

        @Override
        public ClusterSessionId id() {
            return id;
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return new BootstrapEndpoints(List.of(id.value() + ":9092"));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return capabilities();
        }

        @Override
        public FaultInjectionPort faults() {
            return new FaultInjectionPort() {
                @Override
                public ArmedRule arm(FaultRule rule) {
                    if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                        throw missing(CoreCapabilities.FAULT_ARMING);
                    }
                    if (rule.selector().api().equals(KnownKafkaIds.OFFSET_COMMIT) || rule.selector().group().isPresent()) {
                        // Only what this double has a cell for is armed; the rest is refused with the ids it lacks.
                        Set<CapabilityId> lacking = new java.util.HashSet<>(FaultCapabilities.required(rule));
                        lacking.removeAll(advertised);
                        if (!lacking.isEmpty() && commitFlaw != CommitFlaw.UNADVERTISED_CELL_ARMED) {
                            throw new BackendError.CapabilityMissing(lacking, "observing double does not provide " + lacking);
                        }
                    }
                    synchronized (lock) {
                        if (armedRules.stream().anyMatch(r -> r.id().equals(rule.id()))) {
                            throw flaw == Flaw.DUPLICATE_ARM_UNTYPED
                                    ? new BackendError.TransportFailure("rule " + rule.id() + " is already armed", null)
                                    : new BackendError.AlreadyExists("rule " + rule.id() + " is already armed");
                        }
                        armedRules.add(rule);
                    }
                    if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    long sequence = record(seq -> new ScenarioEvent.RuleArmed(
                            eventId(seq), seq, Instant.now(), rule.id(), Optional.empty()));
                    if (flaw == Flaw.NO_CURSOR) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    return new ArmedRule(rule.id(), OptionalLong.of(flaw == Flaw.WRONG_CURSOR ? sequence + 1 : sequence));
                }

                @Override
                public void disarm(RuleId ruleId) {
                    if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                        throw missing(CoreCapabilities.FAULT_ARMING);
                    }
                    synchronized (lock) {
                        if (!armedRules.removeIf(r -> r.id().equals(ruleId)) && flaw != Flaw.UNKNOWN_DISARM_SILENT) {
                            throw new BackendError.NotFound("no rule " + ruleId + " is armed");
                        }
                    }
                }
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            return mutation -> {
                throw missing(CoreCapabilities.CLUSTER_MUTATION);
            };
        }

        @Override
        public ClusterObservationPort observations() {
            if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                return position -> {
                    throw missing(CoreCapabilities.OBSERVATION);
                };
            }
            return this::publisher;
        }

        private final StateModel ownState = new StateModel();

        private StateModel stateModel() {
            return stateFlaw == StateFlaw.STATE_SHARED_BETWEEN_SESSIONS ? sharedState : ownState;
        }

        /** One acknowledged Produce of a record keyed by {@code key}: the request is observed and the record is in the log. */
        void produceRecord(String key) {
            handleRequest(false);
            StateModel model = stateModel();
            synchronized (model) {
                model.log.add(new StateValue.LogRecord(
                        model.log.size(), key.getBytes(StandardCharsets.UTF_8), new byte[] {1}));
            }
        }

        void commit(String group, long offset) {
            StateModel model = stateModel();
            synchronized (model) {
                model.commits.put(group, offset);
            }
        }

        private final Map<RuleId, Integer> commitCounts = new HashMap<>();

        /**
         * One commit call of a consumer that is not a member of {@code group}: the request, and, if the broker
         * answered with an error a client retries, the retry (a client does it by itself).
         */
        OffsetCommitTraffic.CommitResult commitOffset(String group, long offset) {
            for (int attempt = 0; attempt < 5; attempt++) {
                Optional<Integer> error = handleCommit(group, offset);
                if (error.isEmpty() || commitFlaw == CommitFlaw.CLIENT_TOLD_NOTHING) {
                    return OffsetCommitTraffic.CommitResult.ok();
                }
                if (!CLIENT_RETRIED.contains(error.get())) {
                    return OffsetCommitTraffic.CommitResult.error(error.get());
                }
            }
            throw new AssertionError("the double was asked to fail the same commit five times");
        }

        /** One OffsetCommit request; returns the error it was answered with, if any. */
        private Optional<Integer> handleCommit(String group, long offset) {
            long requestNumber;
            List<FaultRule> rules;
            long connection;
            List<FaultRule> matching = new ArrayList<>();
            synchronized (lock) {
                requestNumber = ++requests;
                rules = List.copyOf(armedRules);
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
                for (FaultRule rule : rules) {
                    var selector = rule.selector();
                    boolean selects = selector.api().equals(KnownKafkaIds.OFFSET_COMMIT)
                            && selector.topic().map("contract-topic"::equals).orElse(true)
                            && selector.partition().map(p -> p == 0).orElse(true)
                            && (selector.group().isEmpty()
                                    || selector.group().get().equals(group)
                                    || commitFlaw == CommitFlaw.IGNORES_THE_GROUP);
                    if (selects && commitCounts.merge(rule.id(), 1, Integer::sum) == selector.occurrence().nth()) {
                        matching.add(rule);
                    }
                }
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = null;
            if (has(ObservationCapabilities.REQUEST_OBSERVED)) {
                observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, Instant.now(), request, KnownKafkaIds.OFFSET_COMMIT, (short) 9, 0,
                        List.of(CONTRACT_PARTITION), false, Optional.empty(), Optional.empty(),
                        has(ObservationCapabilities.GROUP_MEMBER)
                                ? Optional.of(new GroupMember(group, Optional.of(""), Optional.empty(),
                                        java.util.OptionalInt.empty(), java.util.OptionalInt.empty(),
                                        java.util.OptionalInt.of(-1)))
                                : Optional.empty(),
                        java.util.OptionalInt.empty(), false,
                        named(ObservationCapabilities.REQUEST_CONNECTION, connection),
                        Optional.empty())));
            }
            EventId last = observed;
            FaultRule applied = null;
            EventId appliedCause = null;
            if (observed != null && has(ObservationCapabilities.RULE_MATCHED)) {
                if (commitFlaw == CommitFlaw.MATCHES_EVERY_RULE) {
                    matching = new ArrayList<>(rules);
                }
                for (FaultRule rule : matching) {
                    EventId requestEvent = observed;
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, Instant.now(), rule.id(), request, "cluster", Optional.of(requestEvent))));
                    boolean acts = rule.action() instanceof RuleAction.ReturnError;
                    boolean wins = commitFlaw == CommitFlaw.LATER_RULE_WINS || applied == null;
                    if (acts && wins && has(ObservationCapabilities.FAULT_APPLIED)) {
                        applied = rule;
                        appliedCause = matched;
                    }
                    last = matched;
                }
                if (applied != null && commitFlaw != CommitFlaw.FAULT_NOT_RECORDED) {
                    FaultRule decided = applied;
                    EventId cause = appliedCause;
                    last = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, Instant.now(), decided.id(), request, decided.phase(), "return-error",
                            Optional.of(cause))));
                }
            }
            Optional<Integer> error = applied != null && applied.action() instanceof RuleAction.ReturnError e
                    ? Optional.of((int) e.error().value())
                    : Optional.empty();
            if (last != null && has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                EventId cause = last;
                KafkaErrorCode code = KafkaErrorCode.of(error.orElse(0));
                ResponseErrors errors = new ResponseErrors(
                        Optional.empty(),
                        List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), code)),
                        false);
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, Instant.now(), request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_BYTES) ? java.util.OptionalInt.of(40) : java.util.OptionalInt.empty(),
                        named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                        Optional.of(cause)));
            }
            if (error.isEmpty() || commitFlaw == CommitFlaw.APPLIES_THE_FAILED_COMMIT) {
                commit(group, offset);
            }
            return error;
        }

        @Override
        public StateInspectionPort state() {
            return this::readState;
        }

        private StateSnapshot readState(StateRequest request) {
            synchronized (lock) {
                if (closed && stateFlaw != StateFlaw.READ_AFTER_CLOSE_WORKS) {
                    throw new BackendError.Closed("the session is closed");
                }
            }
            for (CapabilityId needed : request.requiredCapabilities()) {
                if (advertised.contains(needed)) {
                    continue;
                }
                boolean leniently = (stateFlaw == StateFlaw.UNADVERTISED_KIND_ANSWERED
                                && needed.equals(request.query().capability()))
                        || (stateFlaw == StateFlaw.GUARANTEE_WEAKENED_NOT_REFUSED
                                && needed.equals(request.minimum().capability()));
                if (!leniently) {
                    throw missing(needed);
                }
            }
            boolean ordered = advertised.contains(StateWitnessContract.AT_LEAST);
            long frontier = stateFlaw == StateFlaw.FRONTIER_BEHIND ? Math.max(0, lastRecorded() - 1) : lastRecorded();
            StateAnswer answer = new StateAnswer.Present(valueFor(request.query()));
            return new StateSnapshot(
                    request.query(),
                    answer,
                    ordered ? OptionalLong.of(frontier) : OptionalLong.empty(),
                    ordered ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED,
                    "observing double (in-memory model)");
        }

        private StateValue valueFor(StateQuery query) {
            StateModel model = stateModel();
            synchronized (model) {
                if (query instanceof StateQuery.CommittedOffsets committed) {
                    Map<TopicPartition, Long> offsets = new HashMap<>();
                    boolean asked = committed.partitions().isEmpty() || committed.partitions().contains(STATE_PARTITION);
                    Long offset = model.commits.get(committed.group());
                    if (stateFlaw == StateFlaw.COMMITS_SHARED_BETWEEN_GROUPS && offset == null && !model.commits.isEmpty()) {
                        offset = model.commits.values().iterator().next();
                    }
                    if (stateFlaw == StateFlaw.COMMIT_DEFAULTS_TO_ZERO && offset == null) {
                        offset = 0L;
                    }
                    if (asked && offset != null) {
                        offsets.put(STATE_PARTITION, offset);
                    }
                    return new StateValue.CommittedOffsetsValue(offsets);
                }
                if (query instanceof StateQuery.PartitionOffsets partitions) {
                    Map<TopicPartition, StateValue.PartitionOffset> offsets = new HashMap<>();
                    for (TopicPartition partition : partitions.partitions()) {
                        if (!partition.equals(STATE_PARTITION)) {
                            if (stateFlaw == StateFlaw.UNKNOWN_PARTITION_ZEROED) {
                                offsets.put(partition, new StateValue.PartitionOffset(0, 0, OptionalLong.empty()));
                                continue;
                            }
                            throw new BackendError.NotFound("no partition " + partition);
                        }
                        long end = model.log.size() + (stateFlaw == StateFlaw.HIGH_WATERMARK_OFF_BY_ONE ? 1 : 0);
                        offsets.put(partition, new StateValue.PartitionOffset(0, end, OptionalLong.of(end)));
                    }
                    return new StateValue.PartitionOffsetsValue(offsets);
                }
                StateQuery.LogRead read = (StateQuery.LogRead) query;
                if (!read.partition().equals(STATE_PARTITION)) {
                    throw new BackendError.NotFound("no partition " + read.partition());
                }
                int size = model.log.size();
                int take = Math.min(size, read.maxRecords());
                List<StateValue.LogRecord> records = new ArrayList<>(model.log.subList(0, take));
                if (stateFlaw == StateFlaw.LOG_DROPS_FIRST_RECORD && !records.isEmpty()) {
                    records.remove(0);
                }
                boolean complete = take == size || stateFlaw == StateFlaw.BOUNDED_LOG_SAYS_COMPLETE;
                return new StateValue.LogValue(0, size, records, complete);
            }
        }

        @Override
        public void close() {
            synchronized (lock) {
                if (closed) {
                    return;
                }
                closed = true;
                for (Subscription subscription : List.copyOf(subscriptions)) {
                    subscription.drain();
                }
                if (delivery != null) {
                    delivery.shutdown();
                }
            }
        }

        // --- the recorder ---

        private EventId eventId(long sequence) {
            return new EventId("e" + sequence);
        }

        /** Records one event: assigns the sequence and appends atomically, evicts past the retention, wakes subscribers. */
        long record(java.util.function.LongFunction<ScenarioEvent> event) {
            synchronized (lock) {
                long sequence = nextSequence++;
                if (flaw == Flaw.GAPS && sequence % 3 == 0) {
                    sequence = nextSequence++;
                }
                retained.add(event.apply(sequence));
                lastSequence = sequence;
                while (retained.size() > retention) {
                    retained.remove(0);
                }
                if (delivery != null) {
                    delivery.execute(this::deliverLater);
                } else {
                    for (Subscription subscription : List.copyOf(subscriptions)) {
                        subscription.drain();
                    }
                }
                return sequence;
            }
        }

        private final java.util.concurrent.ExecutorService delivery = asynchronousDelivery
                ? java.util.concurrent.Executors.newSingleThreadExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "observing-double-delivery");
                    thread.setDaemon(true);
                    return thread;
                })
                : null;

        private void deliverLater() {
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            synchronized (lock) {
                for (Subscription subscription : List.copyOf(subscriptions)) {
                    subscription.drain();
                }
            }
        }

        long lastRecorded() {
            synchronized (lock) {
                return lastSequence;
            }
        }

        private long oldest() {
            return retained.isEmpty() ? nextSequence : retained.get(0).sequence();
        }

        private Optional<ScenarioEvent> find(long sequence) {
            return retained.stream().filter(e -> e.sequence() == sequence).findFirst();
        }

        private Flow.Publisher<ScenarioEvent> publisher(ReplayPosition position) {
            return subscriber -> {
                synchronized (lock) {
                    if (flaw == Flaw.SUBSCRIBE_FAILS_UNDER_LOAD && subscriptions.size() >= 2) {
                        throw new BackendError.TransportFailure("subscription refused", null);
                    }
                    long start;
                    if (position instanceof ReplayPosition.From from) {
                        start = from.sequence();
                    } else {
                        start = flaw == Flaw.LIVE_REPLAYS_RETAINED ? oldest() : nextSequence;
                    }
                    if (flaw == Flaw.STARTS_AT_OLDEST && start < oldest()) {
                        start = oldest();
                    }
                    Subscription subscription = new Subscription(subscriber, start);
                    subscriptions.add(subscription);
                    subscriber.onSubscribe(subscription);
                    subscription.drain();
                }
            };
        }

        private final class Subscription implements Flow.Subscription {
            private final Flow.Subscriber<? super ScenarioEvent> subscriber;
            private long needed;
            private long demand;
            private boolean ended;
            private boolean draining;

            Subscription(Flow.Subscriber<? super ScenarioEvent> subscriber, long needed) {
                this.subscriber = subscriber;
                this.needed = needed;
            }

            @Override
            public void request(long n) {
                synchronized (lock) {
                    demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
                    drain();
                }
            }

            @Override
            public void cancel() {
                synchronized (lock) {
                    ended = true;
                    subscriptions.remove(this);
                }
            }

            /**
             * Delivers what is needed and available; fails at an evicted event; completes after close once
             * drained. A subscriber may request more from inside {@code onNext} (the reactive-streams
             * rules allow it): the state is updated before delivering, and a nested call only adds demand
             * for the loop already running, so recursion is bounded.
             */
            void drain() {
                if (draining) {
                    return;
                }
                draining = true;
                try {
                    drainLoop();
                } finally {
                    draining = false;
                }
            }

            private void drainLoop() {
                if (ended) {
                    return;
                }
                if (closed && flaw == Flaw.CLOSE_DROPS_RETAINED) {
                    finish(null);
                    return;
                }
                // A subscriber fails where it needs an evicted event: when it asks for one, or when the session closes under it.
                while (!ended && (demand > 0 || closed) && needed < nextSequence && find(needed).isEmpty()
                        && needed < oldest()) {
                    if (flaw == Flaw.SKIPS_AHEAD) {
                        needed = oldest();
                        continue;
                    }
                    if (closed && flaw == Flaw.CLOSE_COMPLETES_OVER_GAP) {
                        finish(null);
                        return;
                    }
                    lose(new BackendError.ObservationLost(needed, oldest()));
                    return;
                }
                while (!ended && demand > 0) {
                    Optional<ScenarioEvent> next = find(needed);
                    if (next.isEmpty()) {
                        break;
                    }
                    needed = next.get().sequence() + 1;
                    if (demand != Long.MAX_VALUE) {
                        demand--;
                    }
                    subscriber.onNext(next.get());
                }
                if (!ended && closed && find(needed).isEmpty() && needed >= oldest() && !hasLater()) {
                    finish(null);
                }
            }

            private boolean hasLater() {
                return retained.stream().anyMatch(e -> e.sequence() >= needed);
            }

            private void lose(BackendError.ObservationLost lost) {
                if (flaw == Flaw.LOSS_POISONS_ALL) {
                    for (Subscription other : List.copyOf(subscriptions)) {
                        other.finish(lost);
                    }
                    return;
                }
                finish(lost);
            }

            private void finish(Throwable error) {
                if (ended) {
                    return;
                }
                ended = true;
                subscriptions.remove(this);
                if (error == null) {
                    subscriber.onComplete();
                } else {
                    subscriber.onError(error);
                }
            }
        }

        // --- traffic ---

        private boolean has(CapabilityId type) {
            return advertised.contains(type);
        }

        private boolean executes(FaultRule rule) {
            return rule.action() instanceof RuleAction.ReturnError || rule.action() instanceof RuleAction.DisconnectConnection;
        }

        /**
         * One ordinary request, with every armed rule that selects it: the events a backend would
         * record, each only if the backend advertises that type (an event type is never recorded, or
         * advertised, without its cause). Rules are matched in arming order, and the first that
         * executes is applied, so a later rule's match can follow the first rule's fault.
         */
        void handleRequest(boolean idempotent) {
            handleRequest(idempotent, 5);
        }

        /** A Produce of one record with a value of {@code payload} bytes: a 100-byte frame plus the payload. */
        void handleRequest(boolean idempotent, int payload) {
            long requestNumber;
            List<FaultRule> rules;
            ProducerIdentity identity;
            long connection;
            synchronized (lock) {
                requestNumber = ++requests;
                rules = List.copyOf(armedRules);
                identity = producerIdentity(idempotent, requestNumber);
                if (current == 0 || flaw == Flaw.CONNECTION_PER_REQUEST) {
                    current = ++connections;
                }
                connection = current;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            boolean disconnects = rules.stream().anyMatch(r -> r.action() instanceof RuleAction.DisconnectConnection);
            if (flaw == Flaw.CLOSE_BEFORE_REQUEST && disconnects && has(ObservationCapabilities.CONNECTION_CLOSED)) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, Instant.now(), ConnectionCloseReason.FAULT, Optional.of(request),
                        named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, connection), Optional.empty()));
            }
            EventId observed = null;
            if (has(ObservationCapabilities.REQUEST_OBSERVED)) {
                observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, Instant.now(), request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        has(ObservationCapabilities.PRODUCER_IDENTITY) ? Optional.of(identity) : Optional.empty(),
                        has(ObservationCapabilities.FETCH_SESSION) && flaw == Flaw.FETCH_SESSION_ON_EVERY_REQUEST
                                ? Optional.of(new FetchSession(0, 0, 0))
                                : Optional.empty(),
                        has(ObservationCapabilities.GROUP_MEMBER) && flaw == Flaw.GROUP_ON_EVERY_REQUEST
                                ? Optional.of(new GroupMember("g", Optional.of("m"), Optional.empty(), java.util.OptionalInt.of(1)))
                                : Optional.empty(),
                        has(ObservationCapabilities.REQUEST_BYTES)
                                ? java.util.OptionalInt.of(flaw == Flaw.BYTES_REQUEST_CONSTANT ? 200 : 100 + payload)
                                : java.util.OptionalInt.empty(),
                        false,
                        named(ObservationCapabilities.REQUEST_CONNECTION, connection),
                        Optional.empty())));
            }
            EventId last = observed;
            FaultRule applied = null;
            if (observed != null && has(ObservationCapabilities.RULE_MATCHED)) {
                for (FaultRule rule : rules) {
                    EventId requestEvent = observed;
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, Instant.now(), rule.id(), request, "scope",
                            Optional.of(flaw == Flaw.MATCHED_WITHOUT_CAUSE_ORDER ? eventId(seq + 100) : requestEvent))));
                    if (applied == null && executes(rule) && has(ObservationCapabilities.FAULT_APPLIED)) {
                        applied = rule;
                        last = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                                eventId(seq), seq, Instant.now(), rule.id(), request, rule.phase(),
                                rule.action().getClass().getSimpleName(), Optional.of(matched))));
                    }
                }
            }
            if (last == null) {
                return;
            }
            EventId cause = last;
            if (applied != null && applied.action() instanceof RuleAction.DisconnectConnection) {
                if (has(ObservationCapabilities.CONNECTION_CLOSED) && flaw != Flaw.CLOSE_BEFORE_REQUEST) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, Instant.now(), ConnectionCloseReason.FAULT, Optional.of(request),
                            named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, connection),
                            flaw == Flaw.FAULT_CLOSE_WITHOUT_CAUSE ? Optional.empty() : Optional.of(cause)));
                }
                synchronized (lock) {
                    current = 0; // the connection is gone; the next request arrives on a new one
                }
            } else if (has(ObservationCapabilities.RESPONSE_WRITTEN) && flaw != Flaw.OMITS_RESPONSE_WRITTEN) {
                Optional<KafkaErrorCode> error = applied != null && applied.action() instanceof RuleAction.ReturnError e
                        ? Optional.of(e.error())
                        : Optional.empty();
                ResponseErrors errors = produceErrors(error);
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, Instant.now(), request, error,
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_BYTES)
                                ? java.util.OptionalInt.of(flaw == Flaw.BYTES_RESPONSE_ZERO ? 0 : 60)
                                : java.util.OptionalInt.empty(),
                        named(ObservationCapabilities.RESPONSE_CONNECTION,
                                flaw == Flaw.RESPONSE_ON_OTHER_CONNECTION ? connection + 1000 : connection),
                        Optional.of(cause)));
            }
        }

        /**
         * The connection {@code number} as an event names it: only for a backend that advertises
         * {@code capability} (absent stays absent), or for the flaw that names one regardless.
         */
        private Optional<ConnectionId> named(CapabilityId capability, long number) {
            return has(capability) || flaw == Flaw.CONNECTION_NAMED_WITHOUT_CAPABILITY
                    ? Optional.of(new ConnectionId("conn-" + number))
                    : Optional.empty();
        }

        /** A new client: connections of its own, which it closes when it is done. */
        void handleClient(int produces) {
            synchronized (lock) {
                current = flaw == Flaw.CONNECTION_SHARED_BY_CLIENTS ? Math.max(1, connections) : ++connections;
                connections = Math.max(connections, current);
            }
            for (int i = 0; i < produces; i++) {
                handleRequest(false);
            }
            long connection;
            synchronized (lock) {
                connection = current;
                current = 0;
            }
            if (has(ObservationCapabilities.CONNECTION_CLOSED)) {
                int closes = flaw == Flaw.CLOSE_REPORTED_TWICE ? 2 : 1;
                for (int i = 0; i < closes; i++) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, Instant.now(), ConnectionCloseReason.PEER, Optional.empty(),
                            named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, connection), Optional.empty()));
                }
            }
        }

        private ResponseErrors produceErrors(Optional<KafkaErrorCode> error) {
            KafkaErrorCode code = error.orElse(KafkaErrorCode.of(0));
            boolean omitted = flaw == Flaw.ERRORS_ZERO_OMITTED && code.value() == 0;
            return new ResponseErrors(
                    flaw == Flaw.ERRORS_PRODUCE_TOP_LEVEL_ZERO ? Optional.of(KafkaErrorCode.of(0)) : Optional.empty(),
                    omitted
                            ? List.of()
                            : List.of(new ResponseErrors.EntityError(
                                    new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), code)),
                    false);
        }

        /** A consumer asking beyond the end of the log: the Fetch is answered NONE at the top and OFFSET_OUT_OF_RANGE for the partition. */
        void handleFetchBeyondTheEndOfTheLog() {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            if (!has(ObservationCapabilities.REQUEST_OBSERVED)) {
                return;
            }
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, Instant.now(), request, KafkaApiKey.of(1), (short) 12, 0, List.of(), false,
                    Optional.empty())));
            if (has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                KafkaErrorCode partitionCode = KafkaErrorCode.of(flaw == Flaw.ERRORS_PARTITION_CODE_NONE ? 0 : 1);
                ResponseErrors errors = new ResponseErrors(
                        Optional.of(KafkaErrorCode.of(0)),
                        flaw == Flaw.ERRORS_TOP_LEVEL_ONLY
                                ? List.of()
                                : List.of(new ResponseErrors.EntityError(
                                        new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), partitionCode)),
                        false);
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, Instant.now(), request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        Optional.of(observed)));
            }
        }

        /**
         * What the Produce carried: the one idempotent producer of the double (id 7, epoch 0, a base
         * sequence that advances by one record per Produce) or the identity of a producer that is not
         * idempotent. Called with the lock held.
         */
        private ProducerIdentity producerIdentity(boolean idempotent, long requestNumber) {
            PartitionReference partition = new PartitionReference(new TopicReference.Resolved("contract-topic"), 0);
            if (!idempotent) {
                long id = flaw == Flaw.IDENTITY_ZEROED ? 0 : -1;
                short epoch = (short) (flaw == Flaw.IDENTITY_ZEROED ? 0 : -1);
                return new ProducerIdentity(
                        id, epoch, Optional.empty(), List.of(new ProducerIdentity.ProducedBatch(partition, 0)), false);
            }
            int sequence = flaw == Flaw.IDENTITY_STUCK_SEQUENCE ? 0 : nextSequenceOfProducer++;
            long id = flaw == Flaw.IDENTITY_NEW_ID_PER_REQUEST ? 100 + requestNumber : 7;
            return new ProducerIdentity(
                    id, (short) 0, Optional.empty(), List.of(new ProducerIdentity.ProducedBatch(partition, sequence)), false);
        }

        /**
         * Observed requests of other kinds than a Produce, with the typed fields the double's one
         * consumer would send: a session that is granted after the first Fetch (id 55, epochs 1, 2, ...).
         */
        void handleFetches(int count) {
            for (int i = 0; i < count; i++) {
                FetchSession fetchSession = i == 0
                        ? new FetchSession(0, 0, 0)
                        : new FetchSession(55, flaw == Flaw.FETCH_EPOCH_STUCK ? 1 : i, 0);
                observe(KafkaApiKey.of(1), (short) 12, Optional.of(fetchSession), Optional.empty());
            }
        }

        /** A static member's JoinGroup without an id, the JoinGroup that carries the assigned id, then Sync and Heartbeat. */
        void handleGroupMember(String group, String instance) {
            Optional<String> instanceId = flaw == Flaw.GROUP_INSTANCE_DROPPED ? Optional.empty() : Optional.of(instance);
            Optional<String> assigned = Optional.of(flaw == Flaw.GROUP_MEMBER_ID_EMPTY ? "" : "member-1");
            java.util.OptionalInt joinGeneration =
                    flaw == Flaw.GROUP_GENERATION_ZERO_ON_JOIN ? java.util.OptionalInt.of(0) : java.util.OptionalInt.empty();
            observe(KafkaApiKey.of(11), (short) 9, Optional.empty(),
                    Optional.of(new GroupMember(group, Optional.of(""), instanceId, joinGeneration)));
            observe(KafkaApiKey.of(11), (short) 9, Optional.empty(),
                    Optional.of(new GroupMember(group, assigned, instanceId, joinGeneration)));
            observe(KafkaApiKey.of(14), (short) 5, Optional.empty(),
                    Optional.of(new GroupMember(group, assigned, instanceId, java.util.OptionalInt.of(1))));
            observe(KafkaApiKey.of(12), (short) 4, Optional.empty(),
                    Optional.of(new GroupMember(group, assigned, instanceId, java.util.OptionalInt.of(1))));
            // The commit's field is a generation or a member epoch depending on the group's protocol, which
            // the request does not say: it is carried as that ambiguous value.
            boolean classified = flaw == Flaw.GROUP_COMMIT_VALUE_AS_GENERATION;
            observe(KafkaApiKey.of(8), (short) 9, Optional.empty(),
                    Optional.of(new GroupMember(
                            group, assigned, instanceId,
                            classified ? java.util.OptionalInt.of(1) : java.util.OptionalInt.empty(),
                            java.util.OptionalInt.empty(),
                            classified ? java.util.OptionalInt.empty() : java.util.OptionalInt.of(1))));
            // The group asks for its committed offsets, and the response reports the group and, under it, the partition.
            ResponseErrors committed = new ResponseErrors(
                    Optional.empty(),
                    flaw == Flaw.ERRORS_OFFSET_FETCH_NESTED_DROPPED
                            ? List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Group(group), KafkaErrorCode.of(0)))
                            : List.of(
                                    new ResponseErrors.EntityError(new ResponseErrors.Entity.Group(group), KafkaErrorCode.of(0)),
                                    new ResponseErrors.EntityError(
                                            new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), KafkaErrorCode.of(0), Optional.of(group))),
                    false);
            answered(KafkaApiKey.of(9), (short) 9, committed);
        }

        /** A request of some other API and the response written for it, with the errors that response reported. */
        private void answered(KafkaApiKey api, short version, ResponseErrors errors) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            if (!has(ObservationCapabilities.REQUEST_OBSERVED)) {
                return;
            }
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, Instant.now(), request, api, version, 0, List.of(), false, Optional.empty())));
            if (has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, Instant.now(), request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        Optional.of(observed)));
            }
        }

        /** Heartbeats of a consumer-protocol member: epoch 0 to join, then 1 once it is assigned. */
        void handleConsumerProtocolMember(String group) {
            for (int epoch = 0; epoch <= 2; epoch++) {
                int held = Math.min(epoch, 1);
                java.util.OptionalInt memberEpoch = flaw == Flaw.GROUP_MEMBER_EPOCH_MISSING || flaw == Flaw.GROUP_EPOCH_AS_GENERATION
                        ? java.util.OptionalInt.empty()
                        : java.util.OptionalInt.of(held);
                java.util.OptionalInt generation =
                        flaw == Flaw.GROUP_EPOCH_AS_GENERATION ? java.util.OptionalInt.of(held) : java.util.OptionalInt.empty();
                observe(KafkaApiKey.of(68), (short) 0, Optional.empty(),
                        Optional.of(new GroupMember(group, Optional.of("client-chosen-id"), Optional.empty(), generation, memberEpoch)));
            }
        }

        private void observe(
                KafkaApiKey api, short version, Optional<FetchSession> fetchSession, Optional<GroupMember> groupMember) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            if (has(ObservationCapabilities.REQUEST_OBSERVED)) {
                record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, Instant.now(), request, api, version, 0, List.of(), false, Optional.empty(),
                        has(ObservationCapabilities.FETCH_SESSION) ? fetchSession : Optional.empty(),
                        has(ObservationCapabilities.GROUP_MEMBER) ? groupMember : Optional.empty(),
                        Optional.empty()));
            }
        }

        /** The client closes a connection with no fault involved. */
        void closeClientConnection() {
            if (has(ObservationCapabilities.CONNECTION_CLOSED)) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, Instant.now(), ConnectionCloseReason.PEER, Optional.empty(), Optional.empty()));
            }
        }

        private BackendError.CapabilityMissing missing(CapabilityId capability) {
            return new BackendError.CapabilityMissing(Set.of(capability), "observing double does not support " + capability);
        }
    }
}
