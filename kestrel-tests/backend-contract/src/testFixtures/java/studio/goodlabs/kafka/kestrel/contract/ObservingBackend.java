// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
import studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.FetchSession;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.RequestGroups;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestTopics;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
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

    /** A double states no implementation version: unknown, explicitly. */
    @Override
    public java.util.Optional<String> implementationVersion() {
        return java.util.Optional.empty();
    }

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
        /** The top-level code of a SaslHandshake and of a PushTelemetry is not reported. */
        ERRORS_HAND_TOP_LEVEL_DROPPED,
        /** A SaslHandshake answered UNSUPPORTED_SASL_MECHANISM is reported as the NONE the cluster would have answered. */
        ERRORS_SASL_ANSWER_NONE,
        /** A SaslHandshake answered UNSUPPORTED_SASL_MECHANISM is reported on a request that is not the one it answered. */
        ERRORS_SASL_WRONG_REQUEST,
        /** The resources of a DescribeConfigs are all reported under the name of the first. */
        ERRORS_RESOURCE_IDENTITY_LOST,
        /** A DescribeConfigs and an OffsetForLeaderEpoch are reported with a top-level code they do not have. */
        ERRORS_HAND_TOP_LEVEL_INVENTED,
        /** The failed partition of an OffsetForLeaderEpoch is reported as NONE. */
        ERRORS_EPOCH_PARTITION_CODE_NONE,
        /** The ambiguous commit value is reported as a classic generation. */
        GROUP_COMMIT_VALUE_AS_GENERATION,
        /** The request size is the same whatever the request carried. */
        BYTES_REQUEST_CONSTANT,
        /** A response is reported with a size of 0. */
        BYTES_RESPONSE_ZERO,
        /** Every Produce reports acks=1, whatever it carried. */
        ACKS_CONSTANT,
        /** A Produce with acks=0 reports no acknowledgment mode, as if 0 meant absent. */
        ACKS_ZERO_IS_ABSENT,
        /** A Produce reports acks=-1 as 1 (the sign is lost). */
        ACKS_NEGATIVE_AS_LEADER,
        /** The acknowledgment mode is reported although the backend does not advertise it. */
        ACKS_NAMED_WITHOUT_CAPABILITY,
        /** Every request is reported on a connection of its own, so one connection's events do not share an identity. */
        CONNECTION_PER_REQUEST,
        /** Every client is reported on the same connection, so two clients are not told apart. */
        CONNECTION_SHARED_BY_CLIENTS,
        /** A response is reported on another connection than its request. */
        RESPONSE_ON_OTHER_CONNECTION,
        /** A closed connection is reported closed twice. */
        CLOSE_REPORTED_TWICE,
        /** A connection is named whether or not the capability is advertised (a default). */
        CONNECTION_NAMED_WITHOUT_CAPABILITY,
        /** A FindCoordinator reports key type 0 whether or not the wire carried one, and for a transaction lookup too. */
        DETAILS_KEY_TYPE_DEFAULTED,
        /** Only the first key of a batched FindCoordinator is reported. */
        DETAILS_KEYS_FIRST_ONLY,
        /** The keys of a FindCoordinator are reported sorted, not in the order the wire named them. */
        DETAILS_KEYS_SORTED,
        /** A list that is cut to the bound is reported as complete. */
        DETAILS_CUT_UNMARKED,
        /** A list is never cut: a request naming thousands of entries produces an event with all of them. */
        DETAILS_UNBOUNDED,
        /** Every request is reported with a group, and a Produce with a commit flag. */
        DETAILS_ON_EVERY_REQUEST,
        /** A LeaveGroup from version 3 reports no group. */
        DETAILS_LEAVE_GROUP_V3_NO_GROUP,
        /** An OffsetFetch of several groups reports only the first. */
        DETAILS_GROUPS_FIRST_ONLY,
        /** A Metadata for every topic is reported as one for no topic. */
        DETAILS_ALL_TOPICS_AS_NONE,
        /** The partitions of a ListOffsets are dropped, leaving the topics only. */
        DETAILS_PARTITIONS_DROPPED,
        /** Only the first batch of a Produce is reported for its codec. */
        DETAILS_COMPRESSION_FIRST_BATCH_ONLY,
        /** Every batch is reported as uncompressed. */
        DETAILS_COMPRESSION_ALWAYS_NONE,
        /** An EndTxn is always reported as a commit. */
        DETAILS_END_TXN_ALWAYS_COMMIT,
        /** An abort is reported as no commit flag at all. */
        DETAILS_END_TXN_ABORT_ABSENT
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

    /**
     * One deliberate departure from the hold contract (#125, #58): each must be caught by {@link HoldContract}.
     */
    public enum HoldFlaw {
        NONE,
        /** A request held before apply is applied at once, while it is held. */
        APPLIES_WHILE_HELD,
        /** The client is answered while its request is held. */
        CLIENT_ANSWERED_WHILE_HELD,
        /** A repeated release records a second resolution. */
        RELEASE_RECORDS_AGAIN,
        /** A request discarded by a lost connection is applied all the same. */
        DISCARD_STILL_APPLIES,
        /** A release after a discard turns the discard into a release and processes the request. */
        RELEASE_AFTER_DISCARD_PROCESSES,
        /** Closing the session leaves an unresolved hold unresolved and unrecorded. */
        CLOSE_DOES_NOT_DISCARD,
        /** While a request is held, no other request is served. */
        BLOCKS_OTHER_REQUESTS,
        /** The effect of a request whose response is withheld is applied only when the response is released. */
        RESPONSE_HOLD_WITHHOLDS_THE_EFFECT,
        /** The loss of the connection of a withheld response undoes the effect. */
        LOSS_UNDOES_THE_EFFECT,
        /** A resolution is caused by the match, not by the fault that established the hold. */
        RESOLUTION_CAUSED_BY_THE_MATCH,
        /** The response of a released request is recorded before its resolution. */
        RESPONSE_BEFORE_RESOLUTION,
        /** A discarded request still has a response recorded, including a late write of a discarded response hold. */
        RESPONSE_AFTER_DISCARD,
        /** A discarded response hold has been observed, but its observation stream fails at drain completion. */
        RESPONSE_LOSS_DRAIN_FAILS,
        /** Releasing a rule that holds nothing succeeds with no outcome instead of being not-found. */
        UNKNOWN_RELEASE_IS_SILENT,
        /** A hold on a cell the backend does not advertise is armed instead of refused. */
        UNADVERTISED_CELL_ARMED,
        /** A release through a new arming of a rule id also releases the holds an earlier arming made. */
        RELEASE_CROSSES_ARMINGS,
        /** The release bound of a timed hold never passes: nothing releases it. */
        BOUND_NEVER_EXPIRES,
        /** A timed hold is released at once, not after its bound. */
        BOUND_EXPIRES_IMMEDIATELY,
        /** A release by the bound is recorded as an explicit release request. */
        BOUND_CAUSE_IS_A_REQUEST,
        /** The bound passing after the hold was resolved records a second resolution. */
        BOUND_RECORDS_AFTER_RESOLUTION,
        /** The bound passing after a discard processes the discarded request. */
        BOUND_RELEASES_A_DISCARD,
        /** A hold that answers with an error is, once released, processed all the same: the effect of the request is applied. */
        ANSWER_PROCESSES_THE_REQUEST,
        /** A hold that answers with an error acknowledges the request on release, as a hold that does not answer would. */
        ANSWER_IS_THE_GENUINE_ACKNOWLEDGEMENT,
        /** A hold that answers with an error never tells the client: the connection is lost instead. */
        ANSWER_NEVER_SENT,
        /** The response written for the answer is attributed to the request, not to the hold that produced it. */
        ANSWER_NOT_ATTRIBUTED_TO_THE_HOLD
    }

    /** The cells of the hold that answers on release, for the two APIs the contract drives it on (Produce with code 10, OffsetCommit with 12). */
    public static final Set<CapabilityId> ALL_HOLD_ANSWERS = Set.of(
            new CapabilityId("fault.before-apply.hold.api-0.answer-error"),
            new CapabilityId("fault.before-apply.hold.api-8.answer-error"),
            new CapabilityId("fault.before-apply.error.api-0.code-10"),
            new CapabilityId("fault.before-apply.error.api-8.code-12"));

    /** What the double can do about holds: the hold cells of Produce and OffsetCommit and the events that record them. */
    public static final Set<CapabilityId> ALL_HOLDS = Set.of(
            new CapabilityId("fault.before-apply.hold.api-0.signal"),
            new CapabilityId("fault.before-apply.hold.api-8.signal"),
            new CapabilityId("fault.before-send.withhold.api-0.signal"),
            new CapabilityId("fault.before-send.withhold.api-8.signal"),
            new CapabilityId("fault.before-apply.hold.api-0.bound"),
            new CapabilityId("fault.before-apply.hold.api-8.bound"),
            new CapabilityId("fault.before-send.withhold.api-0.bound"),
            new CapabilityId("fault.before-send.withhold.api-8.bound"),
            new CapabilityId("fault.before-apply.hold.api-26.signal"),
            new CapabilityId("fault.before-send.withhold.api-26.signal"),
            new CapabilityId("fault.before-apply.hold.api-26.bound"),
            new CapabilityId("fault.before-send.withhold.api-26.bound"),
            ObservationCapabilities.REQUEST_HOLD_RESOLVED,
            ObservationCapabilities.RESPONSE_WITHHELD,
            ObservationCapabilities.RESPONSE_RELEASED);

    private static boolean retains(FaultRule rule) {
        return rule.action() instanceof RuleAction.WithholdResponse w && w.retainOnPeerClose().isPresent();
    }

    private volatile HoldFlaw holdFlaw = HoldFlaw.NONE;

    /**
     * One deliberate departure from the retention contract (ADR-0015 amendment, "retention across a peer close"): each must be
     * caught by {@link RetainedResponseContract}.
     */
    public enum RetentionFlaw {
        NONE,
        /** A close of the peer resolves a retained hold at once, discarded for the lost connection: the default policy, not the explicit one. */
        PEER_CLOSE_DISCARDS,
        /** The close of the peer is not recorded when it is seen. */
        PEER_CLOSE_NOT_RECORDED,
        /** A release after a close is recorded as WRITTEN, and the response is recorded as written after the close of its connection. */
        CLAIMS_WRITTEN_AFTER_CLOSE,
        /** After a FIN nothing is attempted. */
        FIN_NOT_ATTEMPTED,
        /** After an RST the write is attempted and accepted. */
        RST_IS_ATTEMPTED,
        /** The backend's own failing socket is reported as written. */
        WRITE_FAILURE_IS_WRITTEN,
        /** The backend's own failing socket is reported as a peer close. */
        WRITE_FAILURE_IS_PEER_CLOSED,
        /** The retention bound never passes. */
        RETENTION_NEVER_EXPIRES,
        /** An expired retention is recorded as a lost connection. */
        RETENTION_EXPIRY_IS_CONNECTION_LOST,
        /** An expired retention writes the response instead of dropping it. */
        RETENTION_EXPIRY_RELEASES,
        /** The limit of retained responses is not enforced. */
        LIMIT_NOT_ENFORCED,
        /** A repeated release returns the outcome without its delivery. */
        REPEATED_RELEASE_DROPS_DELIVERY,
        /** The release event carries no delivery. */
        EVENT_WITHOUT_DELIVERY,
        /** Closing the session releases and writes a retained response instead of discarding it. */
        SESSION_CLOSE_WRITES,
        /** A retention on a cell the backend does not advertise is armed instead of refused. */
        ARMS_UNADVERTISED_RETENTION
    }

    /** What the double can do about retention: the cells of Produce and OffsetCommit and the delivery field. */
    public static final Set<CapabilityId> ALL_RETENTION = Set.of(
            new CapabilityId("fault.before-send.withhold.api-0.survive-peer-close"),
            new CapabilityId("fault.before-send.withhold.api-8.survive-peer-close"),
            ObservationCapabilities.RESPONSE_RELEASED_DELIVERY);

    private volatile RetentionFlaw retentionFlaw = RetentionFlaw.NONE;

    /** This double, with this deliberate departure from the retention contract. */
    public ObservingBackend withRetentionFlaw(RetentionFlaw retentionFlaw) {
        this.retentionFlaw = retentionFlaw;
        return this;
    }

    /** What a backend's test class supplies so the double retains responses across a peer close. */
    public RetentionTraffic retentionTraffic() {
        return new RetentionTraffic() {
            @Override
            public RetainedPeer start(ClusterSession session, int api) {
                return ((Session) session).startRetained(api);
            }

            @Override
            public long nanoTime() {
                return clockNanos();
            }

            @Override
            public Instant now() {
                return wallNow();
            }

            @Override
            public void elapse(java.time.Duration duration) {
                try {
                    ObservingBackend.this.elapse(duration.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }

            @Override
            public void letPass(java.time.Duration duration) {
                studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
                if (time != null) {
                    time.advance(duration);
                }
            }
        };
    }

    /** One deliberate departure from the connection fault contract (D2-01): each must be caught by {@link ConnectionFaultContract}. */
    public enum ConnectionFlaw {
        NONE,
        /** A stalled connection leaves no record: silence is the only trace. */
        STALL_NOT_RECORDED,
        /** The stall is recorded without the arming of its rule as its cause. */
        STALL_WITHOUT_CAUSE,
        /** The stall is recorded under another rule's id. */
        STALL_NAMES_ANOTHER_RULE,
        /** The connection is served although a refusal was recorded. */
        SERVES_THE_REFUSED_CONNECTION,
        /** The rule never runs out: every later connection is refused too. */
        NEVER_SPENT,
        /** A refusal is not recorded. */
        REFUSAL_NOT_RECORDED,
        /** A refusal is recorded as a close by the peer. */
        RECORDED_AS_PEER_CLOSE,
        /** A refusal is recorded with no cause. */
        REFUSAL_WITHOUT_CAUSE,
        /** A refusal reuses the connection id of the previous one. */
        REFUSAL_REUSES_THE_CONNECTION_ID,
        /** A disarmed rule keeps refusing. */
        DISARM_IS_IGNORED,
        /** Arming a connection rule disturbs the connections that were already open. */
        ARMING_CLOSES_OPEN_CONNECTIONS,
        /** A broker-scoped rule is armed although the double has no cell for it. */
        UNADVERTISED_SCOPE_ARMED,
        /** A rule id already armed is armed again. */
        DUPLICATE_ID_ARMED,
        /** A stall is released long before its bound. */
        STALL_RELEASED_EARLY,
        /** A stall is never released by its bound. */
        STALL_NEVER_RELEASED,
        /** A stalled connection is closed instead of held. */
        STALL_CLOSES_THE_CONNECTION,
        /** A broker told to stop reading goes on processing. */
        STOP_READING_STILL_PROCESSES,
        /** A few bytes past the output boundary leak out long before the release bound; the rest is released on time. */
        STALL_OUTPUT_LEAKS_EARLY,
        /** The output boundary is ignored: nothing is written before it. */
        OUTPUT_BOUNDARY_IGNORED,
        /** A response held back is recorded as written while it is held. */
        RESPONSE_RECORDED_WHILE_HELD,
        /** The input boundary is ignored: the first request is held too. */
        INPUT_BOUNDARY_IGNORED,
        /** A blackhole holds input only. */
        BLACKHOLE_DELIVERS_OUTPUT,
        /** The close of the session leaves no record of a stalled connection. */
        CLOSE_DOES_NOT_RECORD_STALLED_CONNECTION,
        /** Pacing is ignored: the whole answer arrives at once. */
        PACE_IGNORED,
        /** A paced answer arrives one byte short. */
        PACE_LOSES_A_BYTE
    }

    /** One deliberate departure from the broker availability contract: each must be caught by {@link BrokerAvailabilityContract}. */
    public enum AvailabilityFlaw {
        NONE,
        /** An unavailable broker still serves new connections. */
        SERVES_WHILE_UNAVAILABLE,
        /** The connections the broker had admitted survive the transition. */
        OPEN_CONNECTIONS_SURVIVE,
        /** The close an outage caused is recorded as a close by the peer. */
        CLOSE_RECORDED_AS_PEER,
        /** The close an outage caused is recorded as a removal of the broker. */
        CLOSE_RECORDED_AS_REMOVED,
        /** A crash is recorded as an orderly unavailability. */
        CRASH_RECORDED_AS_UNAVAILABLE,
        /** A connection the outage closed reports two closes. */
        CLOSE_RECORDED_TWICE,
        /** A connection the gate refused is counted as accepted too. */
        REJECTED_COUNTED_AS_ACCEPTED,
        /** Restoring the broker resets the cumulative counters. */
        RESTORE_RESETS_COUNTERS,
        /** The closed connections stay counted as open. */
        OPEN_NOT_DECREMENTED,
        /** A broker the cluster does not have is accepted as if it were there. */
        UNKNOWN_BROKER_ACCEPTED,
        /** A restored broker stays unavailable. */
        RESTORE_DOES_NOT_ADMIT,
        /** A crash is executed although the double does not advertise it. */
        UNADVERTISED_CRASH_EXECUTED
    }

    /** One deliberate departure from the close-broker-connections contract: each must be caught by {@link CloseBrokerConnectionsContract}. */
    public enum CloseFlaw {
        NONE,
        /** The connections the broker had admitted survive the mutation. */
        CONNECTIONS_SURVIVE,
        /** The close is recorded as an availability outage. */
        RECORDED_AS_UNAVAILABLE,
        /** The close is recorded as a close by the peer. */
        RECORDED_AS_PEER,
        /** A closed connection reports two closes. */
        RECORDED_TWICE,
        /** The broker stops admitting connections afterwards, as if it were unavailable. */
        BROKER_REFUSES_AFTERWARDS,
        /** The connections of the other brokers are closed too. */
        CLOSES_OTHER_BROKERS,
        /** A broker the cluster does not have is accepted as if it were there. */
        UNKNOWN_BROKER_ACCEPTED,
        /** The closed connections stay counted as open. */
        OPEN_NOT_DECREMENTED,
        /** The closed connections are counted as rejected. */
        COUNTED_AS_REJECTED,
        /** The mutation is executed although the double does not advertise it. */
        UNADVERTISED_EXECUTED
    }

    /** One deliberate departure from the API version ceiling contract: each must be caught by {@link ApiCeilingContract}. */
    public enum CeilingFlaw {
        NONE,
        /** A ceiling above the native maximum raises it. */
        RAISES_ABOVE_NATIVE,
        /** A ceiling is enforced: a request above it is refused. */
        ENFORCES_THE_CEILING,
        /** Setting a ceiling closes the connections that were open. */
        CLOSES_CONNECTIONS,
        /** Removing a ceiling leaves it in place. */
        REMOVAL_KEEPS_THE_CEILING,
        /** A ceiling for one broker is applied to every broker. */
        BROKER_CEILING_LEAKS,
        /** The cluster's ceiling overrides the broker's own. */
        CLUSTER_OVERRIDES_THE_BROKER,
        /** A broker the cluster does not have is accepted. */
        UNKNOWN_BROKER_ACCEPTED
    }

    /** What the double can do to the versions its two brokers advertise. */
    public static final Set<CapabilityId> ALL_CEILINGS = Set.of(
            CoreCapabilities.CLUSTER_MUTATION, ApiCeilingContract.SET_CEILING);

    private volatile CeilingFlaw ceilingFlaw = CeilingFlaw.NONE;

    /** This double, with this deliberate departure from the API version ceiling contract. */
    public ObservingBackend withCeilingFlaw(CeilingFlaw ceilingFlaw) {
        this.ceilingFlaw = ceilingFlaw;
        return this;
    }

    /** What a backend's test class supplies so a client can read what a broker advertises. */
    public ApiCeilingContract.ApiVersionsTraffic apiVersionsTraffic() {
        return new ApiCeilingContract.ApiVersionsTraffic() {
            @Override
            public java.util.OptionalInt advertisedMax(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker, int api) {
                return ((Session) session).advertisedMax(broker, api);
            }

            @Override
            public int apiVersionsErrorCode(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return 0;
            }

            @Override
            public boolean answersMetadataVersion5(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return ((Session) session).answersMetadataVersion5(broker);
            }

            @Override
            public boolean liveConnectionStillServes(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return ((Session) session).liveConnectionStillServes();
            }
        };
    }

    /** What a simulated TLS client tells the double: a connection of its session made a handshake that completed or did not. */
    public void recordTlsHandshake(ClusterSession session, boolean completed) {
        ((Session) session).recordTlsHandshake(completed, true);
    }

    /** A handshake counted again for a connection already counted: the departure of a backend that counts one connection twice. */
    public void recordTlsHandshakeAgain(ClusterSession session, boolean completed) {
        ((Session) session).recordTlsHandshake(completed, false);
    }

    /** One deliberate departure from the response patch contract: each must be caught by {@link ResponsePatchContract}. */
    public enum PatchFlaw {
        NONE,
        /** The answer is not patched. */
        IGNORES_THE_PATCH,
        /** The patch stays in force: the next answer is patched too, as if the cluster had changed. */
        PATCH_PERSISTS,
        /** The fault is applied but never recorded. */
        NO_FAULT_APPLIED,
        /** The fault is recorded at the phase before the request is applied. */
        WRONG_PHASE,
        /** The response is recorded without the fault as its cause. */
        RESPONSE_NOT_ATTRIBUTED,
        /** A Metadata rule that names a topic matches the requests that name another, or none. */
        TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST,
        /** A patch changes the cluster, not only the answer: what a later answer reports stays patched (here, the throttle and the replicas). */
        PATCH_CHANGES_THE_CLUSTER,
        /** A persistent rule is spent by its first answer, as a rule that fires once is. */
        PERSISTENT_RULE_FIRES_ONCE,
        /** A disarmed persistent rule goes on patching. */
        DISARMED_RULE_GOES_ON_PATCHING
    }

    /** What the double can patch in a response: its two brokers' metadata and the throttle of a produce. */
    public static final Set<CapabilityId> ALL_PATCHES = Set.of(
            new CapabilityId("fault.before-send.patch.api-3.drop-broker"),
            new CapabilityId("fault.before-send.patch.api-3.rewrite-broker"),
            new CapabilityId("fault.before-send.patch.api-3.set-leader"),
            new CapabilityId("fault.before-send.patch.api-3.set-partition-error"),
            new CapabilityId("fault.before-send.patch.api-3.set-partition-replicas"),
            new CapabilityId("fault.before-send.patch.api-0.set-throttle"),
            new CapabilityId("fault.before-send.patch.api-10.set-coordinator-error"),
            new CapabilityId("fault.before-send.patch.api-1.set-high-watermark"),
            new CapabilityId("fault.before-send.patch.api-1.set-last-stable-offset"),
            new CapabilityId("fault.before-send.patch.api-1.set-preferred-read-replica"),
            new CapabilityId("fault.before-send.patch.api-3.set-topic-error"),
            new CapabilityId("fault.before-send.patch.api-3.set-leader-epoch"),
            new CapabilityId("fault.before-send.patch.api-3.advance-leader-epoch"),
            new CapabilityId("fault.before-send.patch.api-3.append-partition-replicas"),
            new CapabilityId("fault.before-send.patch.api-3.set-offline-replicas"),
            new CapabilityId("fault.before-send.patch.api-3.set-throttle"),
            new CapabilityId("fault.before-send.patch.api-1.set-partition-error"),
            new CapabilityId("fault.before-send.patch.api-1.set-log-start-offset"),
            new CapabilityId("fault.before-send.patch.api-1.strip-records"),
            new CapabilityId("fault.before-send.patch.api-1.set-throttle"),
            new CapabilityId("fault.before-send.patch.api-0.set-partition-error"),
            new CapabilityId("fault.before-send.patch.api-19.set-throttle"));

    /** What a rule that selects a Metadata request by topic, or patches every answer, needs besides the patch cells. */
    public static final Set<CapabilityId> PATCH_RULE_SELECTION = Set.of(
            new CapabilityId("fault.match.api-3.topic"), new CapabilityId("fault.lifetime.persistent"));

    private volatile PatchFlaw patchFlaw = PatchFlaw.NONE;

    /** One deliberate departure from the response snapshot contract: each must be caught by {@link ResponseSnapshotContract}. */
    public enum SnapshotFlaw {
        NONE,
        /** A replay answers with the cluster's current answer, not the snapshot: nothing is stale. */
        REPLAY_ANSWERS_FRESH,
        /** Every answer replaces the snapshot, so the one captured is lost to whatever was answered after it. */
        EVERY_ANSWER_IS_CAPTURED,
        /** A capture does not deliver the genuine answer: the client is told the log is empty. */
        CAPTURE_SWALLOWS_THE_ANSWER,
        /** A replay holds the cluster still: the log stops growing, so the next answer is stale too. */
        REPLAY_FREEZES_THE_CLUSTER,
        /** An acquisition is not recorded: nothing says a snapshot was taken, or when. */
        ACQUISITION_NOT_RECORDED,
        /** The acquired snapshot is taken when it is used, not when it was acquired: it is never stale. */
        ACQUISITION_TAKES_THE_LATER_ANSWER,
        /** A request whose response is withheld is answered at once: the requester is not held in flight. */
        HELD_REQUEST_ANSWERED_AT_ONCE
    }

    /** How a client asks the double who coordinates a group: through FindCoordinator, which a patch can capture and replay. */
    public CoordinatorRehashContract.CoordinatorView coordinatorView() {
        return (session, group) -> ((Session) session).coordinatorOf(group);
    }

    /** What the double can capture and replay: the answer of a Fetch. */
    public static final Set<CapabilityId> ALL_SNAPSHOTS = Set.of(
            new CapabilityId("fault.before-send.patch.api-1.capture-response"),
            new CapabilityId("fault.before-send.patch.api-1.replay-response"),
            new CapabilityId("fault.before-send.patch.api-3.capture-response"),
            new CapabilityId("fault.before-send.patch.api-3.replay-response"),
            new CapabilityId("cluster.mutation.acquire-response-snapshot"),
            ObservationCapabilities.RESPONSE_SNAPSHOT_ACQUIRED,
            new CapabilityId("fault.before-send.withhold.api-3.signal"),
            new CapabilityId("fault.before-send.patch.api-10.capture-response"),
            new CapabilityId("fault.before-send.patch.api-10.replay-response"));

    /** One deliberate departure from the controller delegation contract: each must be caught by {@link ControllerContract}. */
    public enum DelegationFlaw {
        NONE,
        /** A delegation is not recorded: nothing says the controller executed it. */
        NOT_RECORDED,
        /** The controller's own requests are recorded as delegations too. */
        RECORDED_FOR_THE_CONTROLLER_TOO,
        /** The switch is ignored: a broker that is not the controller still answers NOT_CONTROLLER. */
        FORWARDING_IGNORED,
        /** The switch cannot be turned off again. */
        CANNOT_BE_TURNED_OFF,
        /** The event names the wrong brokers. */
        NAMES_THE_WRONG_BROKERS,
        /** The delegation is recorded twice. */
        RECORDED_TWICE,
        /** The controller answers but nothing is created: the topic does not exist afterwards. */
        THE_CONTROLLER_DOES_NOT_EXECUTE_IT
    }

    /** What the double can delegate: the switch and the event that records a delegation. */
    public static final Set<CapabilityId> ALL_CONTROLLER_DELEGATION = Set.of(
            ControllerContract.SET_FORWARDING, ObservationCapabilities.CONTROLLER_REQUEST_DELEGATED);

    private volatile DelegationFlaw delegationFlaw = DelegationFlaw.NONE;

    /** This double, with this deliberate departure from the controller delegation contract. */
    public ObservingBackend withDelegationFlaw(DelegationFlaw delegationFlaw) {
        this.delegationFlaw = delegationFlaw;
        return this;
    }

    /** What a backend's test class supplies so the double has brokers, a controller and topic creation to delegate. */
    public ControllerContract.ControllerTraffic controllerTraffic() {
        return new ControllerContract.ControllerTraffic() {
            @Override
            public int controllerReportedBy(ClusterSession session, int broker) {
                return ((Session) session).controllerNode();
            }

            @Override
            public int createTopicError(ClusterSession session, int broker, String topic) {
                return ((Session) session).createTopicAt(broker, topic);
            }
        };
    }

    private volatile SnapshotFlaw snapshotFlaw = SnapshotFlaw.NONE;

    /** One deliberate departure from the mutation trigger contract: each must be caught by {@link MutationTriggerContract}. */
    public enum TriggerFlaw {
        NONE,
        /** The trigger is claimed and recorded, but the leader is never moved. */
        NEVER_MOVES,
        /** The trigger is not spent: every later request claims it again. */
        CLAIMED_MORE_THAN_ONCE,
        /** The completion is recorded after the response that concluded the request, so it is no barrier. */
        BARRIER_AFTER_THE_RESPONSE,
        /** The move happens, but the trigger's completion is never recorded. */
        NO_BARRIER,
        /** The request after the claim loses its connection instead of being answered. */
        CONNECTION_LOST_AFTER_THE_MOVE
    }

    /** What the double can trigger: a leader move on a Produce, before it is applied. */
    public static final Set<CapabilityId> ALL_TRIGGERS = Set.of(
            new CapabilityId("fault.before-apply.mutation.api-0.move-leader"));

    private volatile TriggerFlaw triggerFlaw = TriggerFlaw.NONE;

    /**
     * The time this double simulates, when a test controls it: the stall simulation, event timestamps and the client's waiting all
     * read it, and "waiting" for a reply moves it forward. Without it the double runs on the system's time, as before.
     */
    private volatile studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource virtualTime;

    private volatile boolean logicalObservation;
    /** The run this double is driven for, when its observation deadlines are logical: the only threads that may stimulate it are the run's. */
    private volatile RunWaits ownerRun;
    /** The threads that deliver this double's recordings to its subscribers: known by identity, never by name. */
    private final java.util.Set<Thread> deliveryThreads = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /** Recordings handed to a delivery thread that it has not yet finished: while any is in flight, the double is not idle. */
    private final java.util.concurrent.atomic.AtomicInteger deliveriesInFlight = new java.util.concurrent.atomic.AtomicInteger();

    /**
     * The bounds of the observation waits of a probe on this double's sessions are measured on its controlled clock (the one of
     * {@link #withVirtualTime}), so a wait for an event the double never records ends when that clock reaches its deadline. The
     * caller owns advancing it (see {@code LogicalDeadlineDriver}); without a driver such a wait is stopped only by the real-time
     * watchdog of the probe, which reports an infrastructure failure.
     */
    public ObservingBackend withLogicalObservationDeadlines() {
        if (virtualTime == null) {
            throw new IllegalStateException("logical observation deadlines need a clock the test controls: call withVirtualTime first");
        }
        this.logicalObservation = true;
        return this;
    }

    /**
     * Binds this double, on logical observation deadlines, to the run it is driven for. A stimulus from a thread that is not of THAT run
     * (membership of some other run is no better than none) is refused where it enters: the run's driver cannot know what such a thread is
     * about to do. A double on logical deadlines that is not bound to a run refuses every stimulus.
     */
    public ObservingBackend bindToRun(RunWaits run) {
        this.ownerRun = run;
        return this;
    }

    private void changeDeliveryCount(int delta) {
        RunWaits run = ownerRun;
        if (run == null) deliveriesInFlight.addAndGet(delta);
        else run.changeReadiness(() -> deliveriesInFlight.addAndGet(delta));
    }

    /** Whether {@code thread} is one of the threads that deliver this double's recordings to subscribers. */
    public boolean isDeliveryThread(Thread thread) {
        return deliveryThreads.contains(thread);
    }

    /** True while a recording is on its way to a subscriber on a delivery thread: the double is not idle, whatever the threads' states. */
    public boolean deliveryInFlight() {
        return deliveriesInFlight.get() > 0;
    }

    /** This double on time the test controls: nothing in it waits for the system clock. */
    public ObservingBackend withVirtualTime(studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time) {
        this.virtualTime = time;
        return this;
    }

    /** Fails if this double, on a clock a test controls, left work scheduled or a thread waiting after its sessions were closed. */
    /**
     * Waits until, on {@code session} of this double, an event is recorded that a subscriber could be given and is held back only
     * because it has asked for no more: the state in which demand, not time, is what limits delivery. False after
     * {@code watchdog} (a bound on the test, not a measure of anything).
     */
    public boolean awaitEventsWaitingOnDemand(ClusterSession session, java.time.Duration watchdog) throws InterruptedException {
        Session own = (Session) session;
        long deadline = System.nanoTime() + watchdog.toNanos();
        synchronized (own.lock) {
            while (own.subscriptions.stream().noneMatch(Session.Subscription::hasDeliverableEventWaitingForDemand)) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    return false;
                }
                java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(own.lock, left);
            }
            return true;
        }
    }

    public void assertNoOutstandingVirtualWork() {
        studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
        if (time != null) {
            time.assertNoOutstandingWork();
        }
    }

    private long clockNanos() {
        studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
        return time != null ? time.nanoTime() : System.nanoTime();
    }

    private Instant wallNow() {
        studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
        return time != null ? time.clock().instant() : Instant.now();
    }

    private long clockMillis() {
        return wallNow().toEpochMilli();
    }

    /** A client waits {@code millis}: real time passes on the system's clock; on a controlled one it is advanced. */
    private void elapse(long millis) throws InterruptedException {
        studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
        if (time != null) {
            time.advance(java.time.Duration.ofMillis(millis));
        } else {
            Thread.sleep(millis);
        }
    }

    private volatile boolean viewReadsRecorded;

    /**
     * This double, whose view reads (the leader of a partition) are requests a client makes on the wire: each is observed when it
     * is read and its response is recorded only after the client has the answer. That is conforming behaviour, not a flaw; it is
     * what makes a request that began before a rule was armed able to conclude after it.
     */
    public ObservingBackend withRecordedViewReads() {
        this.viewReadsRecorded = true;
        return this;
    }

    /** This double, with this deliberate departure from the mutation trigger contract. */
    public ObservingBackend withTriggerFlaw(TriggerFlaw triggerFlaw) {
        this.triggerFlaw = triggerFlaw;
        return this;
    }

    /** How a client asks the double who leads a partition: broker 0 until a leader move says otherwise. */
    public ClusterMutationContract.LeaderView leaderView() {
        return (session, partition) -> ((Session) session).leaderOf(partition);
    }

    /** This double, with this deliberate departure from the response snapshot contract. */
    public ObservingBackend withSnapshotFlaw(SnapshotFlaw snapshotFlaw) {
        this.snapshotFlaw = snapshotFlaw;
        return this;
    }

    /** This double, with this deliberate departure from the response patch contract. */
    public ObservingBackend withPatchFlaw(PatchFlaw patchFlaw) {
        this.patchFlaw = patchFlaw;
        return this;
    }

    /** What a backend's test class supplies so a client can read a patched answer. */
    public ResponsePatchContract.PatchTraffic patchTraffic() {
        return new ResponsePatchContract.PatchTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public ResponsePatchContract.MetadataAnswer metadata(ClusterSession session, int broker) {
                return ((Session) session).metadata();
            }

            @Override
            public int produceThrottleMillis(ClusterSession session) {
                return ((Session) session).produceThrottle();
            }

            @Override
            public int findCoordinatorError(ClusterSession session) {
                return ((Session) session).findCoordinatorError();
            }

            @Override
            public String findCoordinatorEntry(ClusterSession session) {
                int error = ((Session) session).findCoordinatorError();
                return error == 0 ? "0:0:localhost:9092" : error + ":-1::-1";
            }

            @Override
            public long[] fetchOffsets(ClusterSession session) {
                return ((Session) session).fetchOffsets();
            }

            @Override
            public java.util.Map<String, String> reported(ClusterSession session, int api, String topic) {
                return ((Session) session).reported(api, topic);
            }
        };
    }

    /**
     * One deliberate departure from the frame corruption contract, besides the patch flaws that apply to a corruption as to any
     * patch: each must be caught by {@link FrameCorruptionContract}.
     */
    public enum CorruptionFlaw {
        NONE,
        /** A truncated frame is recorded as the response of its request, though no whole frame was written. */
        TRUNCATION_RECORDED_AS_A_RESPONSE,
        /** The loss of the connection after a truncated frame is recorded without the fault as its cause. */
        TRUNCATION_CLOSE_UNATTRIBUTED,
        /** A whole spoiled frame is written but never recorded as the response of its request. */
        WHOLE_FRAME_NOT_RECORDED
    }

    /** What the double can spoil: the encoded answer of a Metadata and of a Produce. */
    public static final Set<CapabilityId> ALL_CORRUPTIONS = Set.of(
            new CapabilityId("fault.before-send.patch.api-3.wrong-correlation-id"),
            new CapabilityId("fault.before-send.patch.api-3.garbage-body"),
            new CapabilityId("fault.before-send.patch.api-3.truncate"),
            new CapabilityId("fault.before-send.patch.api-0.wrong-correlation-id"),
            new CapabilityId("fault.before-send.patch.api-0.garbage-body"),
            new CapabilityId("fault.before-send.patch.api-0.truncate"));

    private volatile CorruptionFlaw corruptionFlaw = CorruptionFlaw.NONE;

    /** This double, with this deliberate departure from the frame corruption contract. */
    public ObservingBackend withCorruptionFlaw(CorruptionFlaw corruptionFlaw) {
        this.corruptionFlaw = corruptionFlaw;
        return this;
    }

    /** What a backend's test class supplies so a client can read a spoiled frame. */
    public FrameCorruptionContract.CorruptionTraffic corruptionTraffic() {
        return new FrameCorruptionContract.CorruptionTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public FrameCorruptionContract.Answer request(ClusterSession session, int api) {
                return ((Session) session).corruptionAnswer(api);
            }
        };
    }

    /** One deliberate departure from the advertised host contract: each must be caught by {@link AdvertisedHostContract}. */
    public enum HostFlaw {
        NONE,
        /** The change is accepted and nothing is reported differently. */
        IGNORES_THE_CHANGE,
        /** The new host is reported for every broker, not the one that was named. */
        CHANGES_EVERY_BROKER,
        /** The new host is reported without the port the broker has. */
        DROPS_THE_PORT,
        /** Restoring leaves the changed host in place. */
        RESTORE_IS_A_NO_OP,
        /** A broker the cluster does not have is accepted. */
        UNKNOWN_BROKER_ACCEPTED,
        /** Changing the host closes the connections that were open. */
        CLOSES_CONNECTIONS
    }

    /** What the double can do to the host it reports for a live broker. */
    public static final Set<CapabilityId> ALL_ADVERTISED_HOSTS = Set.of(
            CoreCapabilities.CLUSTER_MUTATION, AdvertisedHostContract.SET_ADVERTISED_HOST);

    private volatile HostFlaw hostFlaw = HostFlaw.NONE;

    /** This double, with this deliberate departure from the advertised host contract. */
    public ObservingBackend withHostFlaw(HostFlaw hostFlaw) {
        this.hostFlaw = hostFlaw;
        return this;
    }

    /** One deliberate departure from the topic limit contract: each must be caught by {@link TopicLimitContract}. */
    public enum LimitFlaw {
        NONE,
        /** A batch over the limit is acknowledged: the setting is stored and not enforced. */
        IGNORES_THE_LIMIT,
        /** A batch over the limit is refused, and applied all the same. */
        APPLIES_THE_REFUSED,
        /** A batch within the limit is refused too. */
        REFUSES_WITHIN_THE_LIMIT,
        /** A batch over the limit is refused with another error than MESSAGE_TOO_LARGE. */
        WRONG_ERROR
    }

    /** What the double enforces on a topic: the maximum message size. */
    public static final Set<CapabilityId> ALL_LIMITS = Set.of(CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES);

    private volatile LimitFlaw limitFlaw = LimitFlaw.NONE;

    /** This double, with this deliberate departure from the topic limit contract. */
    public ObservingBackend withLimitFlaw(LimitFlaw limitFlaw) {
        this.limitFlaw = limitFlaw;
        return this;
    }

    /** What a backend's test class supplies to produce a payload of a given size and to count what the log holds. */
    public ObservationTraffic limitTraffic() {
        ObservationTraffic base = traffic();
        return new ObservationTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return base.lastRecordedSequence(session);
            }

            @Override
            public void sendRequest(ClusterSession session) {
                base.sendRequest(session);
            }

            @Override
            public ProduceResult produceWithPayload(ClusterSession session, int payloadBytes) {
                return ((Session) session).produceWithLimit(payloadBytes);
            }

            @Override
            public long recordsInLog(ClusterSession session) {
                return ((Session) session).recordsInTheLog();
            }
        };
    }

    /** One deliberate departure from the administration fault contract: each must be caught by {@link AdminFaultContract}. */
    public enum AdminFlaw {
        NONE,
        /** The rule is armed and never acts: the request is answered as if no rule existed. */
        IGNORES_THE_RULE,
        /** The rule answers every request from its occurrence on, not only that one. */
        FIRES_EVERY_TIME,
        /** The fault is recorded at the phase after the request was applied. */
        WRONG_PHASE,
        /** The answer is written without the error it carried. */
        RESPONSE_ERRORS_OMITTED,
        /** The rule acts on the first request, whatever occurrence it was armed for. */
        IGNORES_THE_OCCURRENCE,
        /** A rule that names a topic acts on requests that name another one. */
        IGNORES_THE_TOPIC
    }

    /** What the double answers on the topic administration APIs: NOT_CONTROLLER before the request is applied. */
    public static final Set<CapabilityId> ALL_ADMIN = Set.of(
            new CapabilityId("fault.before-apply.error.api-19.code-41"),
            new CapabilityId("fault.before-apply.error.api-20.code-41"),
            new CapabilityId("fault.before-apply.error.api-37.code-41"),
            new CapabilityId("fault.before-apply.error.api-19.code-89"),
            new CapabilityId("fault.before-apply.error.api-72.code-89"),
            new CapabilityId("fault.match.api-19.topic"),
            new CapabilityId("fault.match.api-20.topic"),
            new CapabilityId("fault.match.api-37.topic"));

    /** What the double answers on Fetch before it is applied: the errors a consumer retries and two it is told. */
    public static final Set<CapabilityId> ALL_FETCH = Set.of(
            new CapabilityId("fault.before-apply.error.api-1.code-6"),
            new CapabilityId("fault.before-apply.error.api-1.code-1"),
            new CapabilityId("fault.before-apply.error.api-1.code-29"));

    /** What a backend's test class supplies so the double handles Fetch as a consumer that retries what it retries would. */
    public FetchFaultContract.FetchTraffic fetchTraffic() {
        return new FetchFaultContract.FetchTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public void seed(ClusterSession session, int records) {
                // the records are not modelled: a read of them is the Fetch requests the consumer makes
            }

            @Override
            public FetchFaultContract.Read readAll(ClusterSession session, int records) {
                AdminFaultContract.Outcome outcome = ((Session) session).adminRun(1);
                return outcome.errorCode().isPresent()
                        ? FetchFaultContract.Read.error(0, outcome.errorCode().getAsInt())
                        : FetchFaultContract.Read.complete(records);
            }
        };
    }

    /** One deliberate departure from the partial error contract: each must be caught by {@link PartialErrorContract}. */
    public enum PartialFlaw {
        NONE,
        /** The error is given to both partitions of the request, not only the selected one. */
        FAILS_BOTH_PARTITIONS,
        /** The partition that was answered with the error is applied all the same. */
        APPLIES_THE_FAILED_PARTITION,
        /** The partition that was not selected is not applied: the whole request is lost. */
        DROPS_THE_OTHER_PARTITION,
        /** The rule answers every request from its occurrence on, not only that one. */
        FIRES_EVERY_TIME,
        /** The recorded answer reports one partition only. */
        RESPONSE_REPORTS_ONE_ENTITY,
        /** The recorded answer is attributed to the request, not to the fault. */
        RESPONSE_NOT_ATTRIBUTED_TO_THE_FAULT,
        /** The fault is recorded at the phase after the request was applied. */
        WRONG_PHASE,
        /** A rule that selects a group does not match a request that names several (the defect measured at pin 18). */
        MATCHES_NO_BATCHED_GROUP
    }

    /** What the double answers with an error for one partition of a Produce and of an OffsetCommit. */
    public static final Set<CapabilityId> ALL_PARTIAL = Set.of(
            new CapabilityId("fault.before-apply.partial-error.api-0.code-10"),
            new CapabilityId("fault.before-apply.partial-error.api-8.code-12"),
            new CapabilityId("fault.before-apply.partial-error.api-9.code-14"),
            new CapabilityId("fault.match.api-9.group"));

    private volatile PartialFlaw partialFlaw = PartialFlaw.NONE;

    /** This double, with this deliberate departure from the partial error contract. */
    public ObservingBackend withPartialFlaw(PartialFlaw partialFlaw) {
        this.partialFlaw = partialFlaw;
        return this;
    }

    /** What a backend's test class supplies so the double handles one request that addresses two partitions. */
    public PartialErrorContract.PartialErrorTraffic partialErrorTraffic() {
        return new PartialErrorContract.PartialErrorTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public Map<Integer, Integer> produceBoth(ClusterSession session) {
                return ((Session) session).partialRun(0, null, 0, 0);
            }

            @Override
            public Map<Integer, Integer> commitBoth(ClusterSession session, String group, long offset0, long offset1) {
                return ((Session) session).partialRun(8, group, offset0, offset1);
            }

            @Override
            public Map<String, GroupEntry> fetchGroups(ClusterSession session, List<String> groups) {
                return ((Session) session).groupRun(groups);
            }
        };
    }

    private volatile AdminFlaw adminFlaw = AdminFlaw.NONE;

    /** This double, with this deliberate departure from the administration fault contract. */
    public ObservingBackend withAdminFlaw(AdminFlaw adminFlaw) {
        this.adminFlaw = adminFlaw;
        return this;
    }

    /** What a backend's test class supplies to run an administration operation as a client that retries NOT_CONTROLLER would. */
    public AdminFaultContract.AdminTraffic adminTraffic() {
        return new AdminFaultContract.AdminTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public AdminFaultContract.Outcome run(ClusterSession session, int api) {
                return ((Session) session).adminRun(api);
            }
        };
    }

    /** One deliberate departure from the rule lifetime contract: each must be caught by {@link RuleLifetimeContract}. */
    public enum LifetimeFlaw {
        NONE,
        /** A counted rule fires once, however many requests it was told to. */
        COUNTED_FIRES_ONCE,
        /** A counted rule never stops. */
        COUNTED_NEVER_STOPS,
        /** A rule fires from the first matching request, not from its nth. */
        IGNORES_THE_NTH,
        /** A persistent rule stops after one request. */
        PERSISTENT_STOPS_AFTER_ONE
    }

    /** What the double can do to the lifetime of a rule, and the Produce error it tells a client. */
    public static final Set<CapabilityId> ALL_LIFETIMES = Set.of(
            RuleLifetimeContract.COUNTED, RuleLifetimeContract.PERSISTENT,
            new CapabilityId("fault.before-apply.error.api-0.code-7"));

    private volatile LifetimeFlaw lifetimeFlaw = LifetimeFlaw.NONE;

    /** This double, with this deliberate departure from the rule lifetime contract. */
    public ObservingBackend withLifetimeFlaw(LifetimeFlaw lifetimeFlaw) {
        this.lifetimeFlaw = lifetimeFlaw;
        return this;
    }

    /** What a backend's test class supplies to read what a client is told by a Produce. */
    public ObservationTraffic lifetimeTraffic() {
        ObservationTraffic base = traffic();
        return new ObservationTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return base.lastRecordedSequence(session);
            }

            @Override
            public void sendRequest(ClusterSession session) {
                base.sendRequest(session);
            }

            @Override
            public ProduceResult produce(ClusterSession session) {
                return ((Session) session).produceResult();
            }
        };
    }

    /** What the double can do to the availability of its one broker, and the accounting it keeps. */
    public static final Set<CapabilityId> ALL_AVAILABILITY = Set.of(
            CoreCapabilities.CLUSTER_MUTATION,
            BrokerAvailabilityContract.SET_AVAILABILITY,
            BrokerAvailabilityContract.CRASHED,
            BrokerAvailabilityContract.CONNECTION_STATS);

    private volatile AvailabilityFlaw availabilityFlaw = AvailabilityFlaw.NONE;

    /** What the double can do to the connections of a broker without changing its availability. */
    public static final Set<CapabilityId> ALL_CLOSE_CONNECTIONS = Set.of(
            CoreCapabilities.CLUSTER_MUTATION, CloseBrokerConnectionsContract.CLOSE_CONNECTIONS);

    private volatile CloseFlaw closeFlaw = CloseFlaw.NONE;

    /** This double, with this deliberate departure from the close-broker-connections contract. */
    public ObservingBackend withCloseFlaw(CloseFlaw closeFlaw) {
        this.closeFlaw = closeFlaw;
        return this;
    }

    /** The brokers of a session of this double: 0 to n-1, broker i at the port 9092 + i, the controller 0. */
    public BrokerLifecycleContract.MembershipView membershipView() {
        return new BrokerLifecycleContract.MembershipView() {
            @Override
            public BrokerLifecycleContract.Membership membership(ClusterSession session) {
                int count = ((Session) session).brokerCount;
                Set<Integer> brokers = new java.util.TreeSet<>();
                Map<Integer, String> addresses = new java.util.TreeMap<>();
                for (int i = 0; i < count; i++) {
                    brokers.add(i);
                    addresses.put(i, session.id().value() + ":" + (9092 + i));
                }
                return new BrokerLifecycleContract.Membership(brokers, 0, addresses);
            }

            @Override
            public void answers(String hostAndPort) {
                // the double serves every address it advertises
            }
        };
    }

    /** This double, with this deliberate departure from the broker availability contract. */
    public ObservingBackend withAvailabilityFlaw(AvailabilityFlaw availabilityFlaw) {
        this.availabilityFlaw = availabilityFlaw;
        return this;
    }

    /** What the double can do to a connection. */
    public static final Set<CapabilityId> ALL_CONNECTION_FAULTS = Set.of(
            new CapabilityId("fault.connection.refuse"),
            new CapabilityId("fault.connection.stop-reading"),
            new CapabilityId("fault.connection.stall-input"),
            new CapabilityId("fault.connection.stall-output"),
            new CapabilityId("fault.connection.blackhole"),
            new CapabilityId("fault.connection.fragment-output"),
            new CapabilityId("fault.connection.throttle-output"),
            ObservationCapabilities.CONNECTION_STALLED);

    private volatile ConnectionFlaw connectionFlaw = ConnectionFlaw.NONE;

    /** This double, with this deliberate departure from the connection fault contract. */
    public ObservingBackend withConnectionFlaw(ConnectionFlaw connectionFlaw) {
        this.connectionFlaw = connectionFlaw;
        return this;
    }

    /** What a backend's test class supplies so a client can connect the way an unmodified one does. */
    public ConnectionTraffic connectionTraffic() {
        return new ConnectionTraffic() {
            @Override
            public long nanoTime() {
                return clockNanos();
            }

            @Override
            public Instant now() {
                return wallNow();
            }

            @Override
            public Connection connect(ClusterSession session) {
                return ((Session) session).connectClient(0);
            }

            @Override
            public Connection connect(String hostAndPort) {
                int colon = hostAndPort.lastIndexOf(':');
                Session owner;
                synchronized (started) {
                    owner = started.stream()
                            .filter(s -> hostAndPort.startsWith(s.id.value() + ":"))
                            .findFirst()
                            .orElseThrow(() -> new AssertionError("no session of this double serves " + hostAndPort));
                }
                return owner.connectClient(Integer.parseInt(hostAndPort.substring(colon + 1)) - 9092);
            }
        };
    }

    /** The cell of the pending-request predicate for Fetch, with the error cells the pending contract arms. */
    public static final Set<CapabilityId> ALL_PENDING = Set.of(
            new CapabilityId("fault.match.api-1.pending"),
            new CapabilityId("fault.before-apply.error.api-1.code-70"),
            new CapabilityId("fault.before-apply.error.api-1.code-71"));

    /** One deliberate departure from the pending-request contract: each must be caught by {@link PendingRequestContract}. */
    public enum PendingFlaw {
        NONE,
        /** A rule that did not ask for pending requests acts on the parked Fetch when it completes. */
        ADOPTS_EVERY_RULE,
        /** A rule that asked is never given the parked Fetch: the answer is the genuine one. */
        NEVER_ADOPTS,
        /** The parked Fetch is observed a second time when it completes. */
        OBSERVED_AGAIN_ON_WAKE,
        /** The faulted Fetch is answered with its data as well: a second response is written for it. */
        ANSWERED_TWICE,
        /** The faulted Fetch's answer still carries the records. */
        ANSWER_CARRIES_RECORDS,
        /** The response written for the faulted Fetch is attributed to the request, not to the fault. */
        ANSWER_NOT_ATTRIBUTED_TO_THE_FAULT,
        /** A rule that asked acts on the next Fetch as well (it is not spent by the parked one). */
        RULE_NOT_SPENT_BY_THE_PARKED_FETCH
    }

    private volatile PendingFlaw pendingFlaw = PendingFlaw.NONE;

    /** This double, with this deliberate departure from the pending-request contract. */
    public ObservingBackend withPendingFlaw(PendingFlaw pendingFlaw) {
        this.pendingFlaw = pendingFlaw;
        return this;
    }

    /** What a backend's test class supplies so the double parks a Fetch the way an unmodified client's would be parked. */
    public PendingRequestContract.PendingTraffic pendingTraffic() {
        return new PendingRequestContract.PendingTraffic() {
            @Override
            public PendingRequestContract.PendingFetch startFetch(ClusterSession session) {
                return ((Session) session).startParkedFetch();
            }

            @Override
            public void produceOne(ClusterSession session) {
                ((Session) session).dataArrivesForParkedFetches();
            }
        };
    }

    /** This double, with this deliberate departure from the hold contract. */
    public ObservingBackend withHoldFlaw(HoldFlaw holdFlaw) {
        this.holdFlaw = holdFlaw;
        return this;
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
            ObservationCapabilities.COORDINATOR_KEYS,
            ObservationCapabilities.GROUPS,
            ObservationCapabilities.TOPICS,
            ObservationCapabilities.PRODUCE_ACKS,
            ObservationCapabilities.PRODUCE_COMPRESSION,
            ObservationCapabilities.END_TXN_COMMIT,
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

    /** What the double says about transaction visibility. */
    public static final Set<CapabilityId> ALL_TRANSACTION_VISIBILITY = Set.of(
            TransactionVisibilityContract.LAST_STABLE_OFFSET, TransactionVisibilityContract.ISOLATION);

    /** Everything the double observes, says about state, and can do to an OffsetCommit. */
    public static final Set<CapabilityId> ALL_CAPABILITIES =
            unionOf(unionOf(unionOf(unionOf(unionOf(ALL_OBSERVATION_AND_STATE, OFFSET_COMMIT_FAULTS), ALL_HOLDS), ALL_CONNECTION_FAULTS), ALL_TRANSACTION_VISIBILITY),
                    Set.of(ObservationCapabilities.RULE_ARMING));

    private volatile CommitFlaw commitFlaw = CommitFlaw.NONE;
    private volatile boolean armingNotRenewed;

    /** This double, with the deliberate flaw that every event of a rule carries generation 1, however often it was armed again. */
    public ObservingBackend withArmingNotRenewed() {
        this.armingNotRenewed = true;
        return this;
    }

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
        /** First offsets of the open transactions, oldest first: the smallest pins the last stable offset. */
        final List<Integer> open = new ArrayList<>();
        int lastCommittedStart;
        /** Commit and abort markers in the log, and the data records of open and aborted transactions. */
        int markers;
        int openData;
        int abortedData;
    }

    /** One deliberate departure from the transaction visibility contract (D5b-03, D3-13, D5b-10). */
    public enum TxnFlaw {
        NONE,
        /** The last stable offset ignores open transactions. */
        LSO_IGNORES_OPEN_TRANSACTION,
        /** The last stable offset is reported past the high watermark. */
        LSO_ABOVE_HIGH_WATERMARK,
        /** Ending a transaction does not release the last stable offset. */
        ENDED_TRANSACTION_STAYS_PINNED,
        /** Ending a transaction appends no marker. */
        NO_MARKER_APPENDED,
        /** read_committed is told the high watermark as its end. */
        READ_COMMITTED_ENDS_AT_HIGH_WATERMARK,
        /** read_committed is delivered the records of open transactions. */
        OPEN_VISIBLE_TO_READ_COMMITTED,
        /** read_committed is delivered the records of aborted transactions. */
        ABORTED_VISIBLE_TO_READ_COMMITTED,
        /** read_uncommitted does not see open transactions. */
        READ_UNCOMMITTED_HIDES_OPEN
    }

    private volatile TxnFlaw txnFlaw = TxnFlaw.NONE;

    /** This double, with this deliberate departure from the transaction visibility contract. */
    public ObservingBackend withTxnFlaw(TxnFlaw txnFlaw) {
        this.txnFlaw = txnFlaw;
        return this;
    }

    /** One deliberate departure from the transaction state contract: each must be caught by {@link TransactionStateContract}. */
    public enum TxnStateFlaw {
        NONE,
        /** An id the cluster never saw is reported as a producer with no transaction open. */
        UNKNOWN_ID_EXISTS,
        /** An open transaction is reported as one that is not open: no partition, no start, the idle state. */
        OPEN_REPORTED_AS_IDLE,
        /** A transaction that ended still reports the partitions it had added. */
        PARTITIONS_KEPT_AFTER_END,
        /** A transaction that ended still reports a start, an invented one. */
        START_INVENTED_AFTER_END,
        /** The timeout reported is a default, not the one the producer asked for. */
        TIMEOUT_DEFAULTED,
        /** Every transactional id is reported as the same producer. */
        PRODUCER_SHARED_BETWEEN_IDS,
        /** Reading the state ends the transaction it reads. */
        READ_ENDS_THE_TRANSACTION,
        /** The read is observed as a request of the system under test. */
        READ_OBSERVED_AS_CLIENT_TRAFFIC,
        /** A transaction left open past its timeout is never aborted: it stays open for ever. */
        EXPIRED_TRANSACTION_STAYS_OPEN
    }

    /** The capability the double advertises to be held to {@link TransactionStateContract}; apart from the rest, so a test class that does not implement it is not asked to. */
    public static final Set<CapabilityId> ALL_TRANSACTION_STATE = Set.of(TransactionStateContract.TRANSACTION_STATE);

    /** Every transaction state flaw, for the bites test. */
    public static final List<TxnStateFlaw> ALL_TXN_STATE_FLAWS =java.util.Arrays.stream(TxnStateFlaw.values())
            .filter(f -> f != TxnStateFlaw.NONE).toList();

    private volatile TxnStateFlaw txnStateFlaw = TxnStateFlaw.NONE;

    /** This double, with this deliberate departure from the transaction state contract. */
    public ObservingBackend withTxnStateFlaw(TxnStateFlaw txnStateFlaw) {
        this.txnStateFlaw = txnStateFlaw;
        return this;
    }

    /** What a backend's test class supplies so the double has named transactions whose state a witness reads. */
    public TransactionStateContract.TransactionStateTraffic transactionStateTraffic() {
        return new TransactionStateContract.TransactionStateTraffic() {
            @Override
            public TransactionVisibilityContract.OpenTransaction begin(
                    ClusterSession session, String transactionalId, java.time.Duration timeout, int records) {
                return ((Session) session).beginNamedTransaction(transactionalId, timeout, records);
            }

            @Override
            public long nanoTime() {
                return clockNanos();
            }

            @Override
            public Instant now() {
                return wallNow();
            }

            @Override
            public void elapse(java.time.Duration duration) {
                try {
                    ObservingBackend.this.elapse(duration.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }

            @Override
            public void letPass(java.time.Duration duration) {
                studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
                if (time != null) {
                    time.advance(duration);
                }
            }
        };
    }

    /** The holds on the read-only APIs, released on signal only: what the double advertises to be held to {@link ReadHoldContract}. */
    public static final Set<CapabilityId> ALL_READ_HOLDS = ReadHoldContract.READ_APIS.stream()
            .flatMap(api -> java.util.stream.Stream.of(
                    new CapabilityId("fault.before-apply.hold.api-" + api + ".signal"),
                    new CapabilityId("fault.before-send.withhold.api-" + api + ".signal"),
                    new CapabilityId("fault.before-apply.hold.api-" + api + ".bound"),
                    new CapabilityId("fault.before-send.withhold.api-" + api + ".bound")))
            .collect(java.util.stream.Collectors.toUnmodifiableSet());

    /** What a backend's test class supplies so the double holds reads. */
    public ReadHoldContract.ReadHoldTraffic readHoldTraffic() {
        return new ReadHoldContract.ReadHoldTraffic() {
            @Override
            public long nanoTime() {
                return clockNanos();
            }

            @Override
            public Instant now() {
                return wallNow();
            }

            @Override
            public void elapse(java.time.Duration duration) {
                try {
                    ObservingBackend.this.elapse(duration.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }

            @Override
            public void letPass(java.time.Duration duration) {
                studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
                if (time != null) {
                    time.advance(duration);
                }
            }

            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public ReadHoldContract.PendingRead start(ClusterSession session, int api) {
                return ((Session) session).startRead(api);
            }
        };
    }

    /** What a backend's test class supplies so the double has transactions and readers of both isolation levels. */
    public TransactionVisibilityContract.TransactionVisibilityTraffic transactionVisibilityTraffic() {
        return new TransactionVisibilityContract.TransactionVisibilityTraffic() {
            @Override
            public TransactionVisibilityContract.OpenTransaction begin(ClusterSession session, int records) {
                return ((Session) session).beginTransaction(records);
            }

            @Override
            public void produce(ClusterSession session, int records) {
                for (int i = 0; i < records; i++) {
                    ((Session) session).produceRecord("k" + i);
                }
            }

            @Override
            public TransactionVisibilityContract.IsolationView view(ClusterSession session, boolean readCommitted) {
                return ((Session) session).isolationView(readCommitted);
            }
        };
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

    /** What a backend's test class supplies so a request can be held, released and lost the way an unmodified client's is. */
    public HoldTraffic holdTraffic() {
        return new HoldTraffic() {
            @Override
            public long nanoTime() {
                return clockNanos();
            }

            @Override
            public Instant now() {
                return wallNow();
            }

            @Override
            public void elapse(java.time.Duration duration) {
                try {
                    ObservingBackend.this.elapse(duration.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }

            @Override
            public void letPass(java.time.Duration duration) {
                studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
                if (time != null) {
                    time.advance(duration);
                }
            }

            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return ((Session) session).lastRecorded();
            }

            @Override
            public PendingRequest start(ClusterSession session, Api api) {
                return ((Session) session).startHoldable(api);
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
        session.brokerCount = spec.brokers();
        spec.topics().stream()
                .map(t -> t.configs().get("max.message.bytes"))
                .filter(java.util.Objects::nonNull)
                .findFirst()
                .ifPresent(limit -> session.maxMessageBytes = Integer.parseInt(limit));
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
            public ResponseErrors askByHand(ClusterSession session, HandRequest request) {
                return ((Session) session).handleHandRequest(request);
            }

            @Override
            public void sendByHand(ClusterSession session, DetailRequest request) {
                ((Session) session).handleDetailRequest(request);
            }

            @Override
            public void sendRequestWithPayload(ClusterSession session, int payloadBytes) {
                ((Session) session).handleRequest(false, payloadBytes);
            }

            @Override
            public void sendProduceWithAcks(ClusterSession session, short acks) {
                ((Session) session).handleRequest(false, 5, acks);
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

    /**
     * What a test double that models its own requests (a cluster of brokers with coordinators, a request-scope rule engine) needs of this
     * one: the rules armed on the session and the recorder, so the events it writes are delivered, replayed and stamped exactly as this
     * double's own. It decides nothing: matching, counting and answering stay with the double that models them.
     */
    public final class Scribe {

        private final Session session;

        private Scribe(Session session) {
            this.session = session;
        }

        /** The rules armed now, in arming order. */
        public List<FaultRule> armed() {
            synchronized (session.lock) {
                return List.copyOf(session.armedRules);
            }
        }

        /** The number of the next request of the session (1, 2, ...). */
        public long nextRequest() {
            synchronized (session.lock) {
                return ++session.requests;
            }
        }

        public EventId observed(RequestId request, KafkaApiKey api, int broker, long connection) {
            return session.eventId(session.record(seq -> new ScenarioEvent.RequestObserved(
                    session.eventId(seq), seq, wallNow(), request, api, (short) 5, broker, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    session.named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
        }

        public EventId matched(FaultRule rule, RequestId request, EventId cause) {
            return session.eventId(session.record(seq -> new ScenarioEvent.RuleMatched(
                    session.eventId(seq), seq, wallNow(), rule.id(), request, "scope", Optional.of(cause), session.stamp(rule.id()))));
        }

        public EventId applied(FaultRule rule, RequestId request, RequestPhase phase, EventId cause) {
            return session.eventId(session.record(seq -> new ScenarioEvent.FaultApplied(
                    session.eventId(seq), seq, wallNow(), rule.id(), request, phase,
                    rule.action().getClass().getSimpleName(), Optional.of(cause), session.stamp(rule.id()))));
        }

        public void written(RequestId request, long connection, EventId cause) {
            session.record(seq -> new ScenarioEvent.ResponseWritten(
                    session.eventId(seq), seq, wallNow(), request, Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(60), session.named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                    Optional.of(cause)));
        }

        /** As {@link #written(RequestId, long, EventId)}, for a response that carries an error code (0 is none). */
        public void written(RequestId request, long connection, EventId cause, int errorCode) {
            session.record(seq -> new ScenarioEvent.ResponseWritten(
                    session.eventId(seq), seq, wallNow(), request,
                    errorCode == 0 ? Optional.empty() : Optional.of(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(errorCode)),
                    Optional.empty(), java.util.OptionalInt.of(60), session.named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                    Optional.of(cause)));
        }
        public long lastRecorded() {
            return session.lastRecorded();
        }
    }

    /** The recorder and armed rules of a session this double started. */
    public Scribe scribe(ClusterSession session) {
        return new Scribe((Session) session);
    }

    private final class Session implements ClusterSession, ObservationClock {

        @Override
        public studio.goodlabs.kafka.kestrel.application.service.TimeSource observationTime() {
            studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
            return logicalObservation && time != null
                    ? time
                    : studio.goodlabs.kafka.kestrel.application.service.TimeSource.system();
        }

        private final ClusterSessionId id;
        private final Object lock = new Object();
        private final List<ScenarioEvent> retained = new ArrayList<>();
        private final List<Subscription> subscriptions = new ArrayList<>();
        private long nextSequence = 1;
        private long requests;
        private long connections; // the last connection number given out
        private long current; // the connection the next request arrives on, 0 when there is none
        private int nextSequenceOfProducer;
        private volatile long lastSequence;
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
                    if (Set.of(19, 20, 37).contains((int) rule.selector().api().value()) && rule.selector().topic().isPresent()
                            && rule.selector().partition().isPresent()) {
                        throw new BackendError.InvalidArgument("a topic administration request names no partition");
                    }
                    if (rule.selector().api().value() == 3 && (rule.selector().partition().isPresent()
                            || rule.selector().occurrence().scope() == studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.TOPIC_PARTITION)) {
                        throw new BackendError.InvalidArgument("a Metadata request names no partition and is not counted per partition");
                    }
                    boolean hold = rule.action() instanceof RuleAction.HoldRequest
                            || rule.action() instanceof RuleAction.WithholdResponse;
                    boolean admin = Set.of(1, 19, 20, 37, 72).contains((int) rule.selector().api().value())
                            || rule.action() instanceof RuleAction.ReturnPartitionError;
                    if (rule.selector().api().equals(KnownKafkaIds.OFFSET_COMMIT) || rule.selector().group().isPresent() || hold
                            || admin || rule.action() instanceof RuleAction.PatchResponse) {
                        // Only what this double has a cell for is armed; the rest is refused with the ids it lacks.
                        Set<CapabilityId> lacking = new java.util.HashSet<>(FaultCapabilities.required(rule));
                        lacking.removeAll(advertised);
                        boolean armedAnyway = hold
                                ? holdFlaw == HoldFlaw.UNADVERTISED_CELL_ARMED || retentionFlaw == RetentionFlaw.ARMS_UNADVERTISED_RETENTION
                                : commitFlaw == CommitFlaw.UNADVERTISED_CELL_ARMED;
                        if (!lacking.isEmpty() && !armedAnyway) {
                            throw new BackendError.CapabilityMissing(lacking, "observing double does not provide " + lacking);
                        }
                    }
                    synchronized (lock) {
                        if (retains(rule) && retentionFlaw != RetentionFlaw.LIMIT_NOT_ENFORCED) {
                            long retaining = armedRules.stream().filter(ObservingBackend::retains).count()
                                    + holds.stream().filter(h -> h.retain.isPresent() && h.outcome == null
                                            && armedRules.stream().noneMatch(r -> r.id().equals(h.rule.id()))).count();
                            if (retaining >= 64) {
                                throw new BackendError.ResourceExhausted("at most 64 responses are retained per session");
                            }
                        }
                        if (armedRules.stream().anyMatch(r -> r.id().equals(rule.id()))) {
                            throw flaw == Flaw.DUPLICATE_ARM_UNTYPED
                                    ? new BackendError.TransportFailure("rule " + rule.id() + " is already armed", null)
                                    : new BackendError.AlreadyExists("rule " + rule.id() + " is already armed");
                        }
                        armedRules.add(rule);
                        armings.merge(rule.id(), 1, Integer::sum);
                        holdCounts.remove(rule.id()); // a new arming counts from nothing
                    }
                    if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    long sequence = record(seq -> new ScenarioEvent.RuleArmed(
                            eventId(seq), seq, wallNow(), rule.id(), Optional.empty(), stamp(rule.id())));
                    if (flaw == Flaw.NO_CURSOR) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    return new ArmedRule(rule.id(), OptionalLong.of(flaw == Flaw.WRONG_CURSOR ? sequence + 1 : sequence));
                }

                @Override
                public List<HoldOutcome> release(RuleId rule) {
                    return releaseHolds(rule);
                }

                @Override
                public ArmedRule armConnection(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                    return armConnectionRule(rule);
                }

                @Override
                public void disarm(RuleId ruleId) {
                    if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                        throw missing(CoreCapabilities.FAULT_ARMING);
                    }
                    synchronized (lock) {
                        if (connectionRules.containsKey(ruleId)) {
                            if (connectionFlaw != ConnectionFlaw.DISARM_IS_IGNORED) {
                                connectionRules.remove(ruleId);
                            }
                            return;
                        }
                        if (patchFlaw == PatchFlaw.DISARMED_RULE_GOES_ON_PATCHING && armedRules.stream().anyMatch(x -> x.id().equals(ruleId))) {
                            return; // the rule is reported disarmed and stays in force
                        }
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
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling set
                        && advertised.contains(ApiCeilingContract.SET_CEILING)) {
                    setCeiling(set);
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetBrokerAvailability set
                        && advertised.contains(BrokerAvailabilityContract.SET_AVAILABILITY)) {
                    setAvailability(set);
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections close
                        && (advertised.contains(CloseBrokerConnectionsContract.CLOSE_CONNECTIONS)
                                || closeFlaw == CloseFlaw.UNADVERTISED_EXECUTED)) {
                    closeConnections(close);
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections) {
                    throw missing(CloseBrokerConnectionsContract.CLOSE_CONNECTIONS);
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetControllerForwarding set
                        && advertised.contains(ControllerContract.SET_FORWARDING)) {
                    synchronized (lock) {
                        forwarding = set.enabled() || delegationFlaw == DelegationFlaw.CANNOT_BE_TURNED_OFF && forwarding;
                    }
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot acquire
                        && advertised.contains(ResponseSnapshotContract.ACQUIRE)) {
                    acquireSnapshot(acquire);
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.RehashCoordinators
                        && advertised.contains(CoordinatorRehashContract.REHASH_COORDINATORS)) {
                    synchronized (lock) {
                        if (!frozen) {
                            coordinatorEpoch++;
                        }
                    }
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader move
                        && advertised.contains(new CapabilityId("cluster.mutation.move-leader"))) {
                    synchronized (lock) {
                        if (!frozen) {
                            leaders.put(move.partition(), move.newLeader().value());
                        }
                    }
                    return;
                }
                if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost set
                        && advertised.contains(AdvertisedHostContract.SET_ADVERTISED_HOST)) {
                    setHost(set);
                    return;
                }
                throw missing(CoreCapabilities.CLUSTER_MUTATION);
            };
        }

        private static final Map<Integer, Integer> NATIVE_MAXIMA = Map.of(0, 9, 3, 12);

        /** The host reported for a broker that was given one; a broker with none reports the one it has. */
        private final Map<Integer, String> advertisedHosts = new HashMap<>();

        private void setHost(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost set) {
            synchronized (lock) {
                if (closed) {
                    throw new BackendError.Closed("the session is closed");
                }
                if (set.broker().value() > 1 && hostFlaw != HostFlaw.UNKNOWN_BROKER_ACCEPTED) {
                    throw new BackendError.NotFound("no broker " + set.broker().value());
                }
                if (hostFlaw == HostFlaw.IGNORES_THE_CHANGE) {
                    return;
                }
                if (set.host().isEmpty()) {
                    if (hostFlaw != HostFlaw.RESTORE_IS_A_NO_OP) {
                        advertisedHosts.remove(set.broker().value());
                    }
                } else if (hostFlaw == HostFlaw.CHANGES_EVERY_BROKER) {
                    advertisedHosts.put(0, set.host().get());
                    advertisedHosts.put(1, set.host().get());
                } else {
                    advertisedHosts.put(set.broker().value(), set.host().get());
                }
                if (hostFlaw == HostFlaw.CLOSES_CONNECTIONS) {
                    ceilingClosedTheConnection = true;
                }
            }
        }

        /** The brokers' addresses as they are reported, with the changed hosts in place. */
        private Map<Integer, String> reportedBrokers() {
            Map<Integer, String> brokers = new java.util.TreeMap<>(Map.of(0, "localhost:9092", 1, "localhost:9093"));
            synchronized (lock) {
                advertisedHosts.forEach((id, host) -> {
                    String port = brokers.get(id).substring(brokers.get(id).lastIndexOf(':') + 1);
                    brokers.put(id, hostFlaw == HostFlaw.DROPS_THE_PORT ? host : host + ":" + port);
                });
            }
            return brokers;
        }

        private void setCeiling(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling set) {
            synchronized (lock) {
                if (closed) {
                    throw new BackendError.Closed("the session is closed");
                }
                if (set.broker().isPresent() && set.broker().get().value() > 1
                        && ceilingFlaw != CeilingFlaw.UNKNOWN_BROKER_ACCEPTED) {
                    throw new BackendError.NotFound("no broker " + set.broker().get().value());
                }
                Integer scope = set.broker().isPresent() && ceilingFlaw != CeilingFlaw.BROKER_CEILING_LEAKS
                        ? set.broker().get().value() : null;
                // A null key is every broker.
                Map<Integer, Integer> forScope = ceilings.computeIfAbsent(scope == null ? -1 : scope, k -> new HashMap<>());
                if (set.maxVersion().isEmpty()) {
                    if (ceilingFlaw != CeilingFlaw.REMOVAL_KEEPS_THE_CEILING) {
                        forScope.remove((int) set.api().value());
                    }
                } else {
                    forScope.put((int) set.api().value(), set.maxVersion().getAsInt());
                }
                if (ceilingFlaw == CeilingFlaw.CLOSES_CONNECTIONS) {
                    ceilingClosedTheConnection = true;
                }
            }
        }

        java.util.OptionalInt advertisedMax(int broker, int api) {
            synchronized (lock) {
                Integer nativeMax = NATIVE_MAXIMA.get(api);
                if (nativeMax == null) {
                    return java.util.OptionalInt.empty();
                }
                Integer own = ceilings.getOrDefault(broker, Map.of()).get(api);
                Integer all = ceilings.getOrDefault(-1, Map.of()).get(api);
                Integer ceiling = ceilingFlaw == CeilingFlaw.CLUSTER_OVERRIDES_THE_BROKER && all != null ? all : own != null ? own : all;
                if (ceiling == null) {
                    return java.util.OptionalInt.of(nativeMax);
                }
                return java.util.OptionalInt.of(ceilingFlaw == CeilingFlaw.RAISES_ABOVE_NATIVE ? ceiling : Math.min(nativeMax, ceiling));
            }
        }

        boolean answersMetadataVersion5(int broker) {
            synchronized (lock) {
                if (ceilingFlaw == CeilingFlaw.ENFORCES_THE_CEILING) {
                    return advertisedMax(broker, 3).orElse(0) >= 5;
                }
                return true;
            }
        }

        boolean liveConnectionStillServes() {
            synchronized (lock) {
                return !ceilingClosedTheConnection;
            }
        }

        private void setAvailability(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetBrokerAvailability set) {
            var to = set.availability();
            synchronized (lock) {
                if (closed) {
                    throw new BackendError.Closed("the session is closed");
                }
                if (set.brokerId().value() != 0 && availabilityFlaw != AvailabilityFlaw.UNKNOWN_BROKER_ACCEPTED) {
                    throw new BackendError.NotFound("no broker " + set.brokerId().value());
                }
                if (to == studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.CRASHED
                        && !advertised.contains(BrokerAvailabilityContract.CRASHED)
                        && availabilityFlaw != AvailabilityFlaw.UNADVERTISED_CRASH_EXECUTED) {
                    throw missing(BrokerAvailabilityContract.CRASHED);
                }
                brokerAvailability = to;
                if (to == studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.AVAILABLE) {
                    if (availabilityFlaw == AvailabilityFlaw.RESTORE_RESETS_COUNTERS) {
                        acceptedConnections = 0;
                        rejectedConnections = 0;
                    }
                    if (availabilityFlaw == AvailabilityFlaw.RESTORE_DOES_NOT_ADMIT) {
                        brokerAvailability = studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE;
                    }
                    return;
                }
                if (availabilityFlaw == AvailabilityFlaw.OPEN_CONNECTIONS_SURVIVE) {
                    return;
                }
                ConnectionCloseReason reason = availabilityFlaw == AvailabilityFlaw.CLOSE_RECORDED_AS_PEER
                        ? ConnectionCloseReason.PEER
                        : availabilityFlaw == AvailabilityFlaw.CLOSE_RECORDED_AS_REMOVED
                                ? ConnectionCloseReason.BROKER_REMOVED
                                : to == studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.CRASHED
                                                && availabilityFlaw != AvailabilityFlaw.CRASH_RECORDED_AS_UNAVAILABLE
                                        ? ConnectionCloseReason.BROKER_CRASHED
                                        : ConnectionCloseReason.BROKER_UNAVAILABLE;
                for (Client client : List.copyOf(openClients)) {
                    if (client.id == null || client.broken) {
                        continue;
                    }
                    client.broken = true;
                    if (advertised.contains(ObservationCapabilities.CONNECTION_CLOSED)) {
                        String id = client.id;
                        int times = availabilityFlaw == AvailabilityFlaw.CLOSE_RECORDED_TWICE ? 2 : 1;
                        for (int i = 0; i < times; i++) {
                            record(seq -> new ScenarioEvent.ConnectionClosed(
                                    eventId(seq), seq, wallNow(), reason,
                                    Optional.empty(), Optional.of(new ConnectionId(id)), Optional.empty()));
                        }
                    }
                }
            }
        }

        private void closeConnections(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections close) {
            synchronized (lock) {
                if (closed) {
                    throw new BackendError.Closed("the session is closed");
                }
                int broker = close.brokerId().value();
                if ((broker < 0 || broker >= brokerCount) && closeFlaw != CloseFlaw.UNKNOWN_BROKER_ACCEPTED) {
                    throw new BackendError.NotFound("no broker " + broker);
                }
                if (closeFlaw == CloseFlaw.CONNECTIONS_SURVIVE) {
                    return;
                }
                if (closeFlaw == CloseFlaw.BROKER_REFUSES_AFTERWARDS) {
                    brokerAvailability = studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE;
                }
                ConnectionCloseReason reason = closeFlaw == CloseFlaw.RECORDED_AS_UNAVAILABLE
                        ? ConnectionCloseReason.BROKER_UNAVAILABLE
                        : closeFlaw == CloseFlaw.RECORDED_AS_PEER
                                ? ConnectionCloseReason.PEER
                                : ConnectionCloseReason.CONNECTIONS_CLOSED;
                for (Client client : List.copyOf(openClients)) {
                    if (client.id == null || client.broken
                            || (client.broker != broker && closeFlaw != CloseFlaw.CLOSES_OTHER_BROKERS)) {
                        continue;
                    }
                    client.broken = true;
                    if (closeFlaw == CloseFlaw.COUNTED_AS_REJECTED) {
                        rejectedConnections++;
                    }
                    if (advertised.contains(ObservationCapabilities.CONNECTION_CLOSED)) {
                        String id = client.id;
                        int times = closeFlaw == CloseFlaw.RECORDED_TWICE ? 2 : 1;
                        for (int i = 0; i < times; i++) {
                            record(seq -> new ScenarioEvent.ConnectionClosed(
                                    eventId(seq), seq, wallNow(), reason,
                                    Optional.empty(), Optional.of(new ConnectionId(id)), Optional.empty()));
                        }
                    }
                }
            }
        }

        private StateValue connectionStats(StateQuery.ConnectionStats asked) {
            synchronized (lock) {
                if (!asked.brokers().isEmpty() && !asked.brokers().equals(Set.of(0))) {
                    throw new BackendError.NotFound("no broker in " + asked.brokers());
                }
                long open = openClients.stream()
                        .filter(c -> c.id != null && (!c.broken || availabilityFlaw == AvailabilityFlaw.OPEN_NOT_DECREMENTED
                                || closeFlaw == CloseFlaw.OPEN_NOT_DECREMENTED))
                        .count();
                boolean tls = advertised.contains(TlsContract.TLS_HANDSHAKES);
                return new StateValue.ConnectionStatsValue(Map.of(
                        0, new StateValue.ConnectionCounts(acceptedConnections, rejectedConnections, open,
                                tls ? java.util.OptionalLong.of(tlsCompleted) : java.util.OptionalLong.empty(),
                                tls ? java.util.OptionalLong.of(tlsFailed) : java.util.OptionalLong.empty())));
            }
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

        /** What the double knows of one transactional id. */
        private final class NamedTransaction {
            final long producerId;
            final int timeoutMs;
            final long startMs;
            boolean open = true;

            NamedTransaction(long producerId, int timeoutMs, long startMs) {
                this.producerId = producerId;
                this.timeoutMs = timeoutMs;
                this.startMs = startMs;
            }
        }

        private final Map<String, NamedTransaction> namedTransactions = new java.util.LinkedHashMap<>();
        private long nextProducerId = 4000;

        /** One request of the system under test, observed as {@code api}. */
        private void observeClientRequest(short api) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, new KafkaApiKey(api), (short) 0, 0, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, 1), Optional.empty()));
        }

        /** A transactional producer with an id and a timeout begins a transaction and has records acknowledged. */
        TransactionVisibilityContract.OpenTransaction beginNamedTransaction(
                String transactionalId, java.time.Duration timeout, int records) {
            TransactionVisibilityContract.OpenTransaction inner = beginTransaction(records);
            synchronized (lock) {
                namedTransactions.put(transactionalId, new NamedTransaction(
                        nextProducerId++, (int) timeout.toMillis(), clockMillis()));
            }
            return new TransactionVisibilityContract.OpenTransaction() {
                @Override
                public void commit() {
                    observeClientRequest(TransactionStateContract.END_TXN);
                    inner.commit();
                    ended();
                }

                @Override
                public void abort() {
                    observeClientRequest(TransactionStateContract.END_TXN);
                    inner.abort();
                    ended();
                }

                private void ended() {
                    synchronized (lock) {
                        namedTransactions.get(transactionalId).open = false;
                    }
                }

                @Override
                public void close() {
                    inner.close();
                }
            };
        }

        /** The state of one transactional id, as the double holds it. */
        private StateValue transactionState(StateQuery.TransactionState asked) {
            if (txnStateFlaw == TxnStateFlaw.READ_OBSERVED_AS_CLIENT_TRAFFIC) {
                observeClientRequest(TransactionStateContract.DESCRIBE_TRANSACTIONS);
            }
            synchronized (lock) {
                NamedTransaction txn = namedTransactions.get(asked.transactionalId());
                if (txn == null) {
                    return txnStateFlaw == TxnStateFlaw.UNKNOWN_ID_EXISTS
                            ? new StateValue.TransactionStateValue(asked.transactionalId(), true, "Empty", 1, 0, 0, OptionalLong.empty(), List.of())
                            : new StateValue.TransactionStateValue(asked.transactionalId(), false, "", 0, 0, 0, OptionalLong.empty(), List.of());
                }
                if (txn.open && txnStateFlaw != TxnStateFlaw.EXPIRED_TRANSACTION_STAYS_OPEN
                        && clockMillis() >= txn.startMs + txn.timeoutMs) {
                    txn.open = false; // the cluster aborts a transaction left open past its timeout
                }
                boolean open = txn.open && txnStateFlaw != TxnStateFlaw.OPEN_REPORTED_AS_IDLE;
                boolean partitions = open || (!txn.open && txnStateFlaw == TxnStateFlaw.PARTITIONS_KEPT_AFTER_END);
                boolean start = open || (!txn.open && txnStateFlaw == TxnStateFlaw.START_INVENTED_AFTER_END);
                StateValue.TransactionStateValue value = new StateValue.TransactionStateValue(
                        asked.transactionalId(), true, open ? "Ongoing" : "Empty",
                        txnStateFlaw == TxnStateFlaw.PRODUCER_SHARED_BETWEEN_IDS ? 4000 : txn.producerId, 0,
                        txnStateFlaw == TxnStateFlaw.TIMEOUT_DEFAULTED ? 60_000 : txn.timeoutMs,
                        start ? OptionalLong.of(txn.startMs) : OptionalLong.empty(),
                        partitions ? List.of(STATE_PARTITION) : List.of());
                if (txnStateFlaw == TxnStateFlaw.READ_ENDS_THE_TRANSACTION) {
                    txn.open = false;
                }
                return value;
            }
        }

        /** A transactional producer's transaction of {@code records} records, begun and not ended. */
        TransactionVisibilityContract.OpenTransaction beginTransaction(int records) {
            StateModel model = stateModel();
            int start;
            synchronized (model) {
                start = model.log.size();
                model.open.add(start);
                for (int i = 0; i < records; i++) {
                    model.log.add(new StateValue.LogRecord(model.log.size(), new byte[] {1}, new byte[] {1}));
                }
                model.openData += records;
            }
            return new TransactionVisibilityContract.OpenTransaction() {
                @Override
                public void commit() {
                    end(false);
                }

                @Override
                public void abort() {
                    end(true);
                }

                private void end(boolean aborted) {
                    synchronized (model) {
                        if (txnFlaw != TxnFlaw.NO_MARKER_APPENDED) {
                            model.log.add(new StateValue.LogRecord(model.log.size(), new byte[] {2}, new byte[] {2}));
                            model.markers++;
                        }
                        if (txnFlaw != TxnFlaw.ENDED_TRANSACTION_STAYS_PINNED) {
                            model.open.remove(Integer.valueOf(start));
                        }
                        model.openData -= records;
                        if (aborted) {
                            model.abortedData += records;
                        }
                    }
                }

                @Override
                public void close() {
                    // the producer's own close is not modelled
                }
            };
        }

        /** A consumer of one isolation level, told the end and delivered the records its level shows. */
        TransactionVisibilityContract.IsolationView isolationView(boolean readCommitted) {
            return new TransactionVisibilityContract.IsolationView() {
                @Override
                public long endOffset() {
                    StateModel model = stateModel();
                    synchronized (model) {
                        long end = model.log.size();
                        if (!readCommitted || txnFlaw == TxnFlaw.READ_COMMITTED_ENDS_AT_HIGH_WATERMARK || model.open.isEmpty()) {
                            return end;
                        }
                        return model.open.get(0);
                    }
                }

                @Override
                public int visibleRecords() {
                    StateModel model = stateModel();
                    synchronized (model) {
                        int data = model.log.size() - model.markers;
                        if (!readCommitted) {
                            return txnFlaw == TxnFlaw.READ_UNCOMMITTED_HIDES_OPEN ? data - model.openData : data;
                        }
                        int visible = data - model.openData - model.abortedData;
                        if (txnFlaw == TxnFlaw.OPEN_VISIBLE_TO_READ_COMMITTED) {
                            visible += model.openData;
                        }
                        if (txnFlaw == TxnFlaw.ABORTED_VISIBLE_TO_READ_COMMITTED) {
                            visible += model.abortedData;
                        }
                        return visible;
                    }
                }
            };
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
                        eventId(seq), seq, wallNow(), request, KnownKafkaIds.OFFSET_COMMIT, (short) 9, 0,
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
                            eventId(seq), seq, wallNow(), rule.id(), request, "cluster", Optional.of(requestEvent), stamp(rule.id()))));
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
                            eventId(seq), seq, wallNow(), decided.id(), request, decided.phase(), "return-error",
                            Optional.of(cause), stamp(decided.id()))));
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
                        eventId(seq), seq, wallNow(), request, Optional.empty(),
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
            if (query instanceof StateQuery.ConnectionStats stats) {
                return connectionStats(stats);
            }
            if (query instanceof StateQuery.TransactionState transaction) {
                return transactionState(transaction);
            }
            if (partialUsed && query instanceof StateQuery.PartitionOffsets partitions) {
                synchronized (lock) {
                    return partialOffsets(partitions);
                }
            }
            if (partialUsed && query instanceof StateQuery.CommittedOffsets committed) {
                synchronized (lock) {
                    return partialCommitted(committed);
                }
            }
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
                        long stable = model.open.isEmpty() || txnFlaw == TxnFlaw.LSO_IGNORES_OPEN_TRANSACTION ? end : model.open.get(0);
                        offsets.put(partition, new StateValue.PartitionOffset(
                                0, end, OptionalLong.of(txnFlaw == TxnFlaw.LSO_ABOVE_HIGH_WATERMARK ? end + 1 : stable)));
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
                if (holdFlaw == HoldFlaw.RESPONSE_AFTER_DISCARD) {
                    // Deliberately record the forbidden response at the close boundary: a
                    // consumer judging only the live prefix cannot possibly see this flaw.
                    for (Held held : List.copyOf(holds)) {
                        if (held.response && held.outcome != null && held.outcome.state() == HoldState.DISCARDED
                                && held.outcome.cause() == HoldCause.CONNECTION_LOST) {
                            respond(held, held.observed);
                        }
                    }
                }
                if (holdFlaw != HoldFlaw.CLOSE_DOES_NOT_DISCARD) {
                    for (Held held : List.copyOf(holds)) {
                        if (retentionFlaw == RetentionFlaw.SESSION_CLOSE_WRITES && held.retain.isPresent()) {
                            resolve(held, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED);
                        } else {
                            resolve(held, HoldState.DISCARDED, HoldCause.SESSION_CLOSED);
                        }
                    }
                }
                for (StallClient stalled : List.copyOf(stallClients)) {
                    stalled.sessionClosed();
                }
                closed = true;
                if (boundTimer != null) {
                    boundTimer.cancel();
                }
                scheduledWork.forEach(studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource.Handle::cancel);
                scheduledWork.clear();
                for (Subscription subscription : List.copyOf(subscriptions)) {
                    subscription.drain();
                }
                if (delivery != null) {
                    delivery.shutdown();
                }
            }
            awaitDeliveryTerminated();
        }

        /**
         * The delivery executor of an asynchronous double has ended when the session is closed: a thread that outlives its session
         * would deliver into the next test. Awaited outside the session's lock, which a delivery in progress needs; the bound is
         * a watchdog, and a delivery that does not end is a failure naming it.
         */
        private void awaitDeliveryTerminated() {
            if (delivery == null) {
                return;
            }
            try {
                if (!delivery.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
                    delivery.shutdownNow();
                    throw new ObservationProbe.WatchdogExpired("the delivery executor of session " + id.value() + " did not terminate when it was closed");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while the delivery executor of session " + id.value() + " ended", e);
            }
        }

        // --- the recorder ---

        private EventId eventId(long sequence) {
            return new EventId("e" + sequence);
        }

        /** Records one event: assigns the sequence and appends atomically, evicts past the retention, wakes subscribers. */
        long record(java.util.function.LongFunction<ScenarioEvent> event) {
            // The execution model of a double whose observation deadlines are logical: everything that can make something happen in it is a
            // thread of the run it is driven for (or the clock). A recording from any other thread is a stimulus that the driver cannot see
            // coming, so it could move the clock while that thread is about to act; it is refused, loudly, where it enters.
            if (logicalObservation) {
                RunWaits owner = ownerRun;
                if (owner == null || !owner.owns(Thread.currentThread())) {
                    IllegalStateException failure = new IllegalStateException("an event was recorded on thread '" + Thread.currentThread().getName()
                            + (owner == null ? "', and this double on logical deadlines is not bound to a run"
                                    : "', which is not a thread of the run this double is driven for")
                            + ": the logical-deadline driver cannot know what such a thread is about to do, so a double on logical"
                            + " deadlines accepts stimuli only from the threads of its run");
                    if (owner != null) owner.noteInfrastructureFailure(failure);
                    throw failure;
                }
            }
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
                    changeDeliveryCount(1);
                    try {
                        delivery.execute(this::deliverLater);
                    } catch (java.util.concurrent.RejectedExecutionException closed) {
                        // The session has closed and its delivery thread is gone: nothing is in flight, and a counter that stayed
                        // raised would tell the logical-deadline driver forever that the double is busy.
                        changeDeliveryCount(-1);
                    }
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
                    deliveryThreads.add(thread);
                    if (ownerRun != null) ownerRun.register(thread);
                    return thread;
                })
                : null;

        /**
         * Delivery on a thread of its own, after the recording: the record is visible to a client that asks before the
         * subscribers have it, which is what an asynchronous backend does. No time is waited to make that so; the hand-off to
         * another thread is the asynchrony, and what a test needs of the interleaving it establishes with the evidence it awaits.
         */
        private void deliverLater() {
            try {
                synchronized (lock) {
                    for (Subscription subscription : List.copyOf(subscriptions)) {
                        subscription.drain();
                    }
                }
            } finally {
                changeDeliveryCount(-1);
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

            /** An event this subscriber could be given is waiting only for it to ask: it will arrive when it does. */
            boolean hasDeliverableEventWaitingForDemand() {
                return !ended && demand == 0 && find(needed).isPresent();
            }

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
                    if (Thread.holdsLock(lock)) {
                        lock.notifyAll(); // wakes a test waiting for events to be withheld by demand
                    }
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
                    boolean failedDrain = holdFlaw == HoldFlaw.RESPONSE_LOSS_DRAIN_FAILS && holds.stream().anyMatch(
                            held -> held.response && held.outcome != null && held.outcome.state() == HoldState.DISCARDED
                                    && held.outcome.cause() == HoldCause.CONNECTION_LOST);
                    finish(failedDrain ? new BackendError.TransportFailure("deliberately failed observation drain", null) : null);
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

        // --- connection rules (D2-01) ---

        /** A connection rule, how many connections it may still refuse, and the arming that caused its refusals. */
        private final class Refusal {
            final studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule;
            int remaining;
            EventId armedEvent;

            Refusal(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                this.rule = rule;
                this.remaining = rule.selector().count();
            }
        }

        private final Map<RuleId, Refusal> connectionRules = new java.util.LinkedHashMap<>();
        private int connectionNumber;
        private studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability brokerAvailability =
                studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.AVAILABLE;
        private long acceptedConnections;
        private long rejectedConnections;
        private long tlsCompleted;
        private long tlsFailed;

        /** A connection that made a TLS handshake, which completed or did not: admitted, and counted once. */
        void recordTlsHandshake(boolean completed, boolean admitted) {
            synchronized (lock) {
                if (admitted) {
                    acceptedConnections++;
                }
                if (completed) {
                    tlsCompleted++;
                } else {
                    tlsFailed++;
                }
            }
        }
        private int availabilityConnectionNumber;
        private int brokerCount = 1;
        /** The ceilings by broker (null for every broker) and API; the double's two brokers advertise Produce 9 and Metadata 12. */
        private final Map<Integer, Map<Integer, Integer>> ceilings = new HashMap<>();
        private boolean ceilingClosedTheConnection;
        private String lastRefusedConnection;

        ArmedRule armConnectionRule(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
            if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                throw missing(CoreCapabilities.FAULT_ARMING);
            }
            Set<CapabilityId> lacking = new java.util.HashSet<>(rule.required());
            lacking.removeAll(advertised);
            if (!lacking.isEmpty() && connectionFlaw != ConnectionFlaw.UNADVERTISED_SCOPE_ARMED) {
                throw new BackendError.CapabilityMissing(lacking, "observing double does not provide " + lacking);
            }
            Refusal refusal = new Refusal(rule);
            synchronized (lock) {
                boolean taken = connectionRules.containsKey(rule.id())
                        || armedRules.stream().anyMatch(r -> r.id().equals(rule.id()));
                if (taken && connectionFlaw != ConnectionFlaw.DUPLICATE_ID_ARMED) {
                    throw new BackendError.AlreadyExists("rule " + rule.id() + " is already armed");
                }
                connectionRules.put(rule.id(), refusal);
                if (connectionFlaw == ConnectionFlaw.ARMING_CLOSES_OPEN_CONNECTIONS) {
                    openClients.forEach(c -> c.broken = true);
                }
            }
            if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                return ArmedRule.acknowledged(rule.id());
            }
            long sequence = record(seq -> new ScenarioEvent.RuleArmed(
                    eventId(seq), seq, wallNow(), rule.id(), Optional.empty(), stamp(rule.id())));
            synchronized (lock) {
                refusal.armedEvent = eventId(sequence);
            }
            return new ArmedRule(rule.id(), OptionalLong.of(sequence));
        }

        private final List<Client> openClients = new ArrayList<>();

        /** One client connection of the double: refused at accept or served, and later broken or not. */
        private final class Client implements ConnectionTraffic.Connection {
            final boolean refused;
            volatile boolean broken;
            /** The connection id of a connection the broker admitted, for the close an outage records. */
            volatile String id;
            /** The broker the connection is to. */
            volatile int broker;

            Client(boolean refused) {
                this.refused = refused;
            }

            @Override
            public boolean answered() {
                if (refused || broken) {
                    return false;
                }
                handleRequest(false);
                return true;
            }

            private StallClient plain;

            private StallClient plain() {
                synchronized (lock) {
                    if (plain == null) {
                        plain = new StallClient(++connections, null);
                    }
                    return plain;
                }
            }

            /** Whether the connection was opened only to learn the size of a request: it carries nothing and is closed. */
            private volatile boolean sized;

            @Override
            public int requestBytes() {
                sized = true;
                return StallClient.REQUEST;
            }

            @Override
            public void send() {
                plain().send();
            }

            @Override
            public ConnectionTraffic.Reply awaitReply(java.time.Duration wait) {
                return plain().awaitReply(wait);
            }

            @Override
            public void close() {
                boolean idle;
                synchronized (lock) {
                    openClients.remove(this);
                    idle = sized && plain == null;
                }
                if (idle) {
                    // A real backend accepted the connection when it was opened and records its close.
                    long number;
                    synchronized (lock) {
                        number = ++connections;
                    }
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, wallNow(), ConnectionCloseReason.PEER, Optional.empty(),
                            named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, number), Optional.empty()));
                }
            }
        }

        private final List<StallClient> stallClients = new ArrayList<>();

        /**
         * A client whose connection a stall rule holds (D2-04, D2-06 to D2-08), with the time simulated by the clock:
         * what the broker reads and writes is a function of the bytes sent and of whether the release bound has
         * passed. Responses are recorded when they are completely written, the way a real broker records them.
         */
        private final class StallClient implements ConnectionTraffic.Connection {
            static final int REQUEST = 14;
            static final int RESPONSE = 20;
            final long number;
            final long inputAfter;
            final long outputAfter;
            final long boundNanos;
            final boolean blackhole;
            final int chunk;
            final long gapNanos;
            final long bytesPerSecond;
            long engagedAt;
            int sent;
            int processed;
            long queuedOut;
            long deliveredOut;
            long completedOut;
            int recorded;
            /** (total bytes delivered, when), in order; a reply reads its own slice by the bytes completed before it. */
            final List<long[]> arrivals = new ArrayList<>();
            boolean ended;

            StallClient(long number, studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction action) {
                this.number = number;
                long in = -1;
                long out = -1;
                long bound = 0;
                boolean hole = false;
                int fragment = 0;
                long gap = 0;
                long rate = 0;
                if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.FragmentOutput a) {
                    fragment = a.chunkBytes();
                    gap = a.gap().toNanos();
                    bound = a.releaseAfter().toNanos();
                } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.ThrottleOutput a) {
                    rate = a.bytesPerSecond();
                    bound = a.releaseAfter().toNanos();
                } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.StopReading a) {
                    in = 0;
                    bound = a.releaseAfter().toNanos();
                } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.StallInput a) {
                    in = a.afterBytes();
                    bound = a.releaseAfter().toNanos();
                } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.StallOutput a) {
                    out = a.afterBytes();
                    bound = a.releaseAfter().toNanos();
                } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.Blackhole a) {
                    in = a.inputAfterBytes();
                    out = a.outputAfterBytes();
                    bound = a.releaseAfter().toNanos();
                    hole = true;
                }
                this.inputAfter = in;
                this.outputAfter = out;
                this.boundNanos = bound;
                this.blackhole = hole;
                this.chunk = fragment;
                this.gapNanos = gap;
                this.bytesPerSecond = rate;
            }

            private boolean paced() {
                return chunk > 0 || bytesPerSecond > 0;
            }

            /** How much of what is queued a paced connection has written by {@code now}. */
            private long pacedLimit(long now) {
                if (engagedAt == 0) {
                    return chunk > 0 ? chunk : Math.max(1, bytesPerSecond / 20);
                }
                long elapsed = now - engagedAt;
                return chunk > 0
                        ? chunk * (1 + elapsed / gapNanos)
                        : Math.max(1, bytesPerSecond / 20) + (long) (bytesPerSecond * (elapsed / 1_000_000_000.0));
            }

            private long effectiveBound() {
                return connectionFlaw == ConnectionFlaw.STALL_RELEASED_EARLY ? boundNanos / 8 : boundNanos;
            }

            private boolean released(long now) {
                if (engagedAt == 0 || connectionFlaw == ConnectionFlaw.STALL_NEVER_RELEASED) {
                    return false;
                }
                return now - engagedAt >= effectiveBound();
            }

            /** Moves what can move. Call with the session lock held. */
            private void advance() {
                long now = clockNanos();
                boolean released = released(now);
                long inLimit = released || inputAfter < 0 || connectionFlaw == ConnectionFlaw.STOP_READING_STILL_PROCESSES
                        ? Long.MAX_VALUE
                        : (connectionFlaw == ConnectionFlaw.INPUT_BOUNDARY_IGNORED ? 0 : inputAfter);
                while (processed < sent) {
                    if ((long) (processed + 1) * REQUEST > inLimit) {
                        if (engagedAt == 0) {
                            engagedAt = now;
                        }
                        break;
                    }
                    processed++;
                    queuedOut += RESPONSE;
                    if (connectionFlaw == ConnectionFlaw.RESPONSE_RECORDED_WHILE_HELD) {
                        recordOne();
                    }
                }
                long outLimit = released || outputAfter < 0 || (blackhole && connectionFlaw == ConnectionFlaw.BLACKHOLE_DELIVERS_OUTPUT)
                        ? Long.MAX_VALUE
                        : (connectionFlaw == ConnectionFlaw.OUTPUT_BOUNDARY_IGNORED
                                ? 0
                                : outputAfter + (connectionFlaw == ConnectionFlaw.STALL_OUTPUT_LEAKS_EARLY ? 2 : 0));
                if (paced() && !released && connectionFlaw != ConnectionFlaw.PACE_IGNORED) {
                    if (queuedOut > 0 && engagedAt == 0) {
                        engagedAt = now;
                    }
                    outLimit = pacedLimit(now);
                }
                if (queuedOut > outLimit && engagedAt == 0) {
                    engagedAt = now;
                }
                long delivering = Math.max(deliveredOut, Math.min(queuedOut, outLimit));
                if (delivering > deliveredOut) {
                    // Time is simulated lazily, when the test thread asks. Bytes that a release let through arrived when the
                    // bound passed, not when the test thread looked: that is what a real reader would have stamped (#257).
                    arrivals.add(new long[] {delivering, released && engagedAt != 0 ? Math.min(now, engagedAt + effectiveBound()) : now});
                }
                deliveredOut = delivering;
                while (connectionFlaw != ConnectionFlaw.RESPONSE_RECORDED_WHILE_HELD && recorded < deliveredOut / RESPONSE) {
                    recordOne();
                }
                if (connectionFlaw == ConnectionFlaw.STALL_CLOSES_THE_CONNECTION && engagedAt != 0) {
                    ended = true;
                }
            }

            private void recordOne() {
                recorded++;
                current = number;
                handleRequest(false);
            }

            @Override
            public int requestBytes() {
                return REQUEST;
            }

            @Override
            public void send() {
                synchronized (lock) {
                    sent++;
                    advance();
                }
            }

            @Override
            public ConnectionTraffic.Reply awaitReply(java.time.Duration wait) {
                long deadline = clockNanos() + wait.toNanos();
                while (true) {
                    synchronized (lock) {
                        advance();
                        long inReply = deliveredOut - completedOut;
                        boolean complete = inReply >= RESPONSE;
                        if (complete || ended || clockNanos() >= deadline) {
                            long completedOutBefore = completedOut;
                            if (complete) {
                                completedOut += RESPONSE;
                            }
                            long from = completedOutBefore;
                            List<ConnectionTraffic.Reply.Arrival> seen = new ArrayList<>();
                            for (long[] arrival : arrivals) {
                                long inThisReply = Math.min(arrival[0] - from, RESPONSE);
                                if (inThisReply > 0) {
                                    seen.add(new ConnectionTraffic.Reply.Arrival((int) inThisReply, arrival[1]));
                                }
                            }
                            int bytes = (int) Math.min(inReply, RESPONSE);
                            if (complete && paced() && connectionFlaw == ConnectionFlaw.PACE_LOSES_A_BYTE) {
                                bytes--;
                            }
                            return new ConnectionTraffic.Reply(bytes, complete, ended && !complete, seen);
                        }
                    }
                    try {
                        elapse(5);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }
            }

            @Override
            public boolean answered() {
                send();
                return awaitReply(java.time.Duration.ofMillis(200)).complete();
            }

            /** The session closes: the connection ends, and is recorded once. Call with the session lock held. */
            void sessionClosed() {
                if (ended && connectionFlaw != ConnectionFlaw.STALL_CLOSES_THE_CONNECTION) {
                    return;
                }
                ended = true;
                if (advertised.contains(ObservationCapabilities.CONNECTION_CLOSED)
                        && connectionFlaw != ConnectionFlaw.CLOSE_DOES_NOT_RECORD_STALLED_CONNECTION) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, wallNow(), ConnectionCloseReason.SHUTDOWN, Optional.empty(),
                            named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, number), Optional.empty()));
                }
            }

            @Override
            public void close() {
                // the client's own close is not modelled: the connection is released with the session
            }
        }

        /** A client connects: the first rule with a count left, in arming order, refuses it at accept. */
        ConnectionTraffic.Connection connectClient(int broker) {
            synchronized (lock) {
                connectionNumber++;
                if (advertised.contains(BrokerAvailabilityContract.SET_AVAILABILITY)
                        && brokerAvailability != studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.AVAILABLE
                        && availabilityFlaw != AvailabilityFlaw.SERVES_WHILE_UNAVAILABLE) {
                    // Refused by the availability gate: counted as Rejected, with no connection id and no request.
                    rejectedConnections++;
                    if (availabilityFlaw == AvailabilityFlaw.REJECTED_COUNTED_AS_ACCEPTED) {
                        acceptedConnections++;
                    }
                    return new Client(true);
                }
                Refusal acting = null;
                for (Refusal refusal : connectionRules.values()) {
                    if (refusal.remaining > 0 || connectionFlaw == ConnectionFlaw.NEVER_SPENT) {
                        acting = refusal;
                        break;
                    }
                }
                if (acting == null) {
                    Client served = new Client(false);
                    served.id = "conn-a" + (++availabilityConnectionNumber);
                    served.broker = broker;
                    acceptedConnections++;
                    openClients.add(served);
                    return served;
                }
                acting.remaining--;
                if (!(acting.rule.action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.Refuse)) {
                    StallClient stalled = new StallClient(++connections, acting.rule.action());
                    stallClients.add(stalled);
                    if (advertised.contains(ObservationCapabilities.CONNECTION_STALLED)
                            && connectionFlaw != ConnectionFlaw.STALL_NOT_RECORDED) {
                        Refusal held = acting;
                        long stalledConnection = connections;
                        record(seq -> new ScenarioEvent.ConnectionStalled(
                                eventId(seq), seq, wallNow(),
                                connectionFlaw == ConnectionFlaw.STALL_NAMES_ANOTHER_RULE ? new RuleId("another-rule") : held.rule.id(),
                                Optional.of(new ConnectionId("conn-stalled-" + stalledConnection)),
                                connectionFlaw == ConnectionFlaw.STALL_WITHOUT_CAUSE
                                        ? Optional.empty() : Optional.ofNullable(held.armedEvent)));
                    }
                    return stalled;
                }
                String id = connectionFlaw == ConnectionFlaw.REFUSAL_REUSES_THE_CONNECTION_ID && lastRefusedConnection != null
                        ? lastRefusedConnection
                        : "conn-refused-" + connectionNumber;
                lastRefusedConnection = id;
                if (advertised.contains(ObservationCapabilities.CONNECTION_CLOSED)
                        && connectionFlaw != ConnectionFlaw.REFUSAL_NOT_RECORDED) {
                    Refusal refusal = acting;
                    boolean asPeer = connectionFlaw == ConnectionFlaw.RECORDED_AS_PEER_CLOSE;
                    boolean noCause = connectionFlaw == ConnectionFlaw.REFUSAL_WITHOUT_CAUSE;
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, wallNow(),
                            asPeer ? ConnectionCloseReason.PEER : ConnectionCloseReason.REFUSED,
                            Optional.empty(), Optional.of(new ConnectionId(id)),
                            noCause || asPeer ? Optional.empty() : Optional.ofNullable(refusal.armedEvent)));
                }
                Client client = new Client(connectionFlaw != ConnectionFlaw.SERVES_THE_REFUSED_CONNECTION);
                if (!client.refused) {
                    openClients.add(client);
                }
                return client;
            }
        }

        // --- holds (#125, #58) ---

        private final List<Held> holds = new ArrayList<>();
        private final Map<RuleId, Integer> holdCounts = new HashMap<>();
        private final List<Runnable> blocked = new ArrayList<>();
        private int holdNumber;
        /** Fires the release bounds of timed holds (D2-09, D2-10); cancelled with the session. */
        private java.util.Timer boundTimer; // real mode only, created on first use; guarded by lock
        /** Work this session scheduled on the clock a test controls; cancelled with the session so none outlives it. */
        private final List<studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource.Handle> scheduledWork = new ArrayList<>();

        /**
         * Runs {@code task} after {@code millis} of this double's time. On a clock the test controls the work belongs to this
         * session and is cancelled when it closes, and no thread is started; otherwise it is on a real timer owned by the session.
         */
        private void scheduleTask(java.util.TimerTask task, long millis) {
            synchronized (lock) {
                if (closed) {
                    return; // a closed session owns no work
                }
                studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
                if (time != null) {
                    scheduledWork.add(time.schedule(java.time.Duration.ofMillis(millis), "a bound of the double", task::run));
                } else {
                    if (boundTimer == null) {
                        boundTimer = new java.util.Timer("observing-bound", true);
                    }
                    boundTimer.schedule(new java.util.TimerTask() {
                        @Override
                        public void run() {
                            task.run();
                        }
                    }, millis);
                }
            }
        }

        /** Wakes a client waiting for its request to conclude. */
        private void signalClients() {
            synchronized (lock) {
                lock.notifyAll();
            }
        }

        /**
         * Returns when {@code done} holds or {@code timeout} of this double's time has passed. Real time: the client is woken by the
         * state change that concludes its request and otherwise by its deadline. A clock a test controls: the only actor is the
         * client, blocked on what only time can bring about (a bound, a retention), so the clock moves to the next scheduled
         * deadline and no further, exactly as it would if every other thread were idle, never in fixed steps.
         */
        private void awaitClient(java.util.function.BooleanSupplier done, long timeoutNanos) {
            studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = virtualTime;
            long deadline = clockNanos() + timeoutNanos;
            if (time != null) {
                while (!done.getAsBoolean()) {
                    java.util.OptionalLong next = time.nextDeadline();
                    long to = next.isPresent() && next.getAsLong() <= deadline ? next.getAsLong() : deadline;
                    time.advance(java.time.Duration.ofNanos(Math.max(0, to - time.nanoTime())));
                    if (to == deadline && !done.getAsBoolean()) {
                        return;
                    }
                }
                return;
            }
            synchronized (lock) {
                try {
                    while (!done.getAsBoolean()) {
                        long left = deadline - System.nanoTime();
                        if (left <= 0) {
                            return;
                        }
                        java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(lock, left);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        /** Starts the clock of a timed hold: when it passes, the hold is released by its bound unless resolved first. */
        private void startBound(Held held) {
            java.util.Optional<java.time.Duration> bound = held.rule == null
                    ? java.util.Optional.empty()
                    : held.rule.action() instanceof RuleAction.HoldRequest h ? h.releaseAfter()
                    : held.rule.action() instanceof RuleAction.WithholdResponse w ? w.releaseAfter()
                    : java.util.Optional.empty();
            if (bound.isEmpty() || holdFlaw == HoldFlaw.BOUND_NEVER_EXPIRES) {
                return;
            }
            long delay = holdFlaw == HoldFlaw.BOUND_EXPIRES_IMMEDIATELY ? 0 : bound.get().toMillis();
            scheduleTask(new java.util.TimerTask() {
                @Override
                public void run() {
                    synchronized (lock) {
                        if (closed) {
                            return;
                        }
                        if (held.outcome != null) {
                            if (holdFlaw == HoldFlaw.BOUND_RECORDS_AFTER_RESOLUTION && !held.response) {
                                record(seq -> new ScenarioEvent.RequestHoldResolved(
                                        eventId(seq), seq, wallNow(), held.id, held.rule.id(), held.request,
                                        new ConnectionId("conn-" + held.connection), HoldState.RELEASED,
                                        HoldCause.BOUND_EXPIRED, Optional.of(held.cause), stampArming(held.arming)));
                            }
                            if (holdFlaw == HoldFlaw.BOUND_RELEASES_A_DISCARD && held.outcome.state() == HoldState.DISCARDED
                                    && !held.response) {
                                applyEffect(held.api);
                            }
                            return;
                        }
                        resolve(held, HoldState.RELEASED,
                                holdFlaw == HoldFlaw.BOUND_CAUSE_IS_A_REQUEST ? HoldCause.RELEASE_REQUESTED : HoldCause.BOUND_EXPIRED);
                    }
                }
            }, delay);
        }
        /** The latest arming of each rule id: a hold belongs to the arming that made it. */
        private final Map<RuleId, Integer> armings = new HashMap<>();

        /** The generation of the arming a rule-bound event of {@code rule} belongs to, when the double advertises it. */
        private java.util.OptionalLong stamp(RuleId rule) {
            return stampArming(armings.getOrDefault(rule, 0));
        }

        private java.util.OptionalLong stampArming(int arming) {
            return has(ObservationCapabilities.RULE_ARMING) && arming > 0
                    ? java.util.OptionalLong.of(armingNotRenewed ? 1 : arming)
                    : java.util.OptionalLong.empty();
        }

        /** One hold: a request held before apply, or a response withheld after its request was applied. */
        private final class Held {
            final FaultRule rule;
            final RequestId request;
            final HoldId id;
            final boolean response;
            final HoldTraffic.Api api;
            final long connection;
            final int arming;
            final Pending pending;
            final EventId matched;
            final EventId observed;
            EventId cause;
            HoldOutcome outcome;
            /** The retention bound of a response retained across the peer's close, empty for any other hold. */
            final Optional<java.time.Duration> retain;
            /** How the peer closed, as the double has seen it: 0 not, 1 an end of stream, 2 a reset. */
            volatile int peer;
            /** The double's own socket is made to fail. */
            volatile boolean writeFails;

            Held(FaultRule rule, RequestId request, boolean response, HoldTraffic.Api api, long connection, Pending pending, EventId matched, EventId observed) {
                this.retain = rule != null && rule.action() instanceof RuleAction.WithholdResponse w ? w.retainOnPeerClose() : Optional.empty();
                this.rule = rule;
                this.request = request;
                this.id = new HoldId("hold-" + (++holdNumber));
                this.response = response;
                this.api = api;
                this.connection = connection;
                this.arming = rule == null ? 0 : armings.getOrDefault(rule.id(), 0);
                this.pending = pending;
                this.matched = matched;
                this.observed = observed;
            }
        }

        /** The client side of one request: what it came to know, and how it goes away. */
        private final class Pending implements HoldTraffic.PendingRequest {
            volatile HoldTraffic.Outcome client;
            Held held;

            @Override
            public Optional<HoldTraffic.Outcome> outcome() {
                return Optional.ofNullable(client);
            }

            @Override
            public HoldTraffic.Outcome awaitOutcome(java.time.Duration timeout) {
                awaitClient(() -> client != null, timeout.toNanos());
                if (client == null) {
                    throw new AssertionError("the client learned nothing within " + timeout);
                }
                return client;
            }

            @Override
            public void loseConnection() {
                synchronized (lock) {
                    if (held != null && held.outcome == null) {
                        resolve(held, HoldState.DISCARDED, HoldCause.CONNECTION_LOST);
                    }
                    if (client == null) {
                        client = HoldTraffic.Outcome.CONNECTION_LOST; signalClients();
                    }
                }
            }
        }

        /** Starts the clock of the retention of a response across a peer close: past it, the response is dropped. */
        private void startRetention(Held held) {
            if (held.retain.isEmpty() || retentionFlaw == RetentionFlaw.RETENTION_NEVER_EXPIRES) {
                return;
            }
            scheduleTask(new java.util.TimerTask() {
                @Override
                public void run() {
                    synchronized (lock) {
                        if (closed || held.outcome != null) {
                            return;
                        }
                        if (retentionFlaw == RetentionFlaw.RETENTION_EXPIRY_RELEASES) {
                            resolve(held, HoldState.RELEASED, HoldCause.BOUND_EXPIRED);
                        } else {
                            resolve(held, HoldState.DISCARDED, retentionFlaw == RetentionFlaw.RETENTION_EXPIRY_IS_CONNECTION_LOST
                                    ? HoldCause.CONNECTION_LOST : HoldCause.RETENTION_EXPIRED);
                        }
                    }
                }
            }, held.retain.get().toMillis());
        }

        /** One request of {@code key} whose response a rule may retain, and the raw peer that sent it. */
        RetentionTraffic.RetainedPeer startRetained(int key) {
            HoldTraffic.Api api = key == 0 ? HoldTraffic.Api.PRODUCE : key == 8 ? HoldTraffic.Api.OFFSET_COMMIT : null;
            Pending pending = (Pending) startHoldable(api, key);
            return new RetentionTraffic.RetainedPeer() {
                @Override
                public boolean answered() {
                    return pending.client == HoldTraffic.Outcome.ACKNOWLEDGED;
                }

                @Override
                public boolean awaitAnswer(java.time.Duration timeout) {
                    awaitClient(() -> pending.client != null, timeout.toNanos());
                    return pending.client == HoldTraffic.Outcome.ACKNOWLEDGED;
                }

                @Override
                public void close() {
                    peerCloses(pending, 1);
                }

                @Override
                public void halfClose() {
                    peerCloses(pending, 1);
                }

                @Override
                public void reset() {
                    peerCloses(pending, 2);
                }

                @Override
                public void failBackendWrite(ClusterSession session) {
                    synchronized (lock) {
                        if (pending.held != null) {
                            pending.held.writeFails = true;
                        }
                    }
                }
            };
        }

        /** The peer's end closes: a retained hold records it and stays; any other hold is lost with its connection. */
        private void peerCloses(Pending pending, int kind) {
            synchronized (lock) {
                Held held = pending.held;
                if (held == null) {
                    return;
                }
                if (held.retain.isEmpty()) {
                    pending.loseConnection();
                    return;
                }
                held.peer = kind;
                if (retentionFlaw != RetentionFlaw.PEER_CLOSE_NOT_RECORDED
                        && advertised.contains(ObservationCapabilities.CONNECTION_CLOSED)) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, wallNow(), ConnectionCloseReason.PEER, Optional.empty(),
                            named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, held.connection), Optional.empty()));
                }
                if (retentionFlaw == RetentionFlaw.PEER_CLOSE_DISCARDS && held.outcome == null) {
                    resolve(held, HoldState.DISCARDED, HoldCause.CONNECTION_LOST);
                }
            }
        }

        /** What became of the write of a retained response that is released now, from what the double has seen of its peer. */
        private ResponseDelivery deliveryOf(Held held) {
            ResponseDelivery written = new ResponseDelivery(ResponseDelivery.Outcome.WRITTEN, Optional.empty(),
                    ResponseDelivery.Attempt.ACCEPTED, Optional.empty());
            int peer = held.peer;
            if (peer != 0) {
                if (retentionFlaw == RetentionFlaw.CLAIMS_WRITTEN_AFTER_CLOSE) {
                    return written;
                }
                ResponseDelivery.PeerClose how = peer == 2 ? ResponseDelivery.PeerClose.RST : ResponseDelivery.PeerClose.FIN;
                if (peer == 2) {
                    return new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(how),
                            retentionFlaw == RetentionFlaw.RST_IS_ATTEMPTED
                                    ? ResponseDelivery.Attempt.ACCEPTED : ResponseDelivery.Attempt.NOT_ATTEMPTED, Optional.empty());
                }
                if (held.writeFails) {
                    return new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(how),
                            ResponseDelivery.Attempt.FAILED, Optional.of("closed"));
                }
                return new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(how),
                        retentionFlaw == RetentionFlaw.FIN_NOT_ATTEMPTED
                                ? ResponseDelivery.Attempt.NOT_ATTEMPTED : ResponseDelivery.Attempt.ACCEPTED, Optional.empty());
            }
            if (held.writeFails) {
                if (retentionFlaw == RetentionFlaw.WRITE_FAILURE_IS_WRITTEN) {
                    return written;
                }
                if (retentionFlaw == RetentionFlaw.WRITE_FAILURE_IS_PEER_CLOSED) {
                    return new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(ResponseDelivery.PeerClose.FIN),
                            ResponseDelivery.Attempt.FAILED, Optional.of("closed"));
                }
                return new ResponseDelivery(ResponseDelivery.Outcome.WRITE_FAILED, Optional.empty(),
                        ResponseDelivery.Attempt.FAILED, Optional.of("closed"));
            }
            return written;
        }

        private boolean selectsHoldable(FaultRule rule, int key) {
            var selector = rule.selector();
            return selector.api().value() == key
                    && selector.topic().map("contract-topic"::equals).orElse(true)
                    && selector.partition().map(partition -> partition == 0).orElse(true)
                    && selector.group().map(OffsetCommitFaultContract.GROUP::equals).orElse(true);
        }

        private void applyEffect(HoldTraffic.Api api) {
            if (api == null) {
                return; // a read has no effect
            }
            StateModel model = stateModel();
            synchronized (model) {
                if (api == HoldTraffic.Api.PRODUCE) {
                    model.log.add(new StateValue.LogRecord(model.log.size(), new byte[] {1}, new byte[] {1}));
                } else if (api == HoldTraffic.Api.END_TXN) {
                    // The commit of the most recently begun open transaction: its marker ends the log.
                    model.log.add(new StateValue.LogRecord(model.log.size(), new byte[] {2}, new byte[] {2}));
                    if (!model.open.isEmpty()) {
                        model.lastCommittedStart = model.open.remove(model.open.size() - 1);
                    }
                } else {
                    model.commits.put(OffsetCommitFaultContract.GROUP, HoldTraffic.COMMIT_OFFSET);
                }
            }
        }

        private void undoEffect(HoldTraffic.Api api) {
            if (api == null) {
                return;
            }
            StateModel model = stateModel();
            synchronized (model) {
                if (api == HoldTraffic.Api.PRODUCE) {
                    if (!model.log.isEmpty()) {
                        model.log.remove(model.log.size() - 1);
                    }
                } else if (api == HoldTraffic.Api.END_TXN) {
                    if (!model.log.isEmpty()) {
                        model.log.remove(model.log.size() - 1);
                        model.open.add(model.lastCommittedStart);
                        java.util.Collections.sort(model.open);
                    }
                } else {
                    model.commits.remove(OffsetCommitFaultContract.GROUP);
                }
            }
        }

        private void respond(Held held, EventId cause) {
            if (has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), held.request, Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.empty(), named(ObservationCapabilities.RESPONSE_CONNECTION, held.connection),
                        Optional.of(cause)));
            }
        }

        // --- a parked Fetch (the pending-request predicate) ---

        private final Map<RuleId, Integer> fetchCounts = new HashMap<>();
        private final List<ParkedFetch> parkedFetches = new ArrayList<>();
        private int fetchData;

        /** One hand-written long-poll Fetch of the contract partition: observed once, then answered or parked until data arrives. */
        private final class ParkedFetch implements PendingRequestContract.PendingFetch {
            final RequestId request;
            final EventId observed;
            final long connection;
            final Set<RuleId> armedAtArrival;
            volatile PendingRequestContract.FetchAnswer answer;
            EventId matchedBy;

            ParkedFetch(RequestId request, EventId observed, long connection, Set<RuleId> armedAtArrival) {
                this.request = request;
                this.observed = observed;
                this.connection = connection;
                this.armedAtArrival = armedAtArrival;
            }

            @Override
            public PendingRequestContract.FetchAnswer await(java.time.Duration timeout) {
                awaitClient(() -> answer != null, timeout.toNanos());
                if (answer == null) {
                    throw new AssertionError("the Fetch was not answered within " + timeout);
                }
                return answer;
            }
        }

        PendingRequestContract.PendingFetch startParkedFetch() {
            synchronized (lock) {
                long connection = ++connections;
                RequestId request = new RequestId("req-" + (++requests));
                EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, wallNow(), request, new KafkaApiKey((short) 1), (short) 11, 0,
                        List.of(CONTRACT_PARTITION), false, Optional.empty(), Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.empty(), false, named(ObservationCapabilities.REQUEST_CONNECTION, connection),
                        Optional.empty())));
                Set<RuleId> armed = new java.util.HashSet<>();
                armedRules.forEach(r -> armed.add(r.id()));
                ParkedFetch fetch = new ParkedFetch(request, observed, connection, armed);
                FaultRule acting = matchFetch(fetch, rule -> true);
                if (acting != null) {
                    answerFetchWithError(fetch, acting);
                } else if (fetchData > 0) {
                    answerFetchGenuinely(fetch);
                } else {
                    parkedFetches.add(fetch);
                }
                return fetch;
            }
        }

        void dataArrivesForParkedFetches() {
            synchronized (lock) {
                fetchData++;
                for (ParkedFetch fetch : List.copyOf(parkedFetches)) {
                    parkedFetches.remove(fetch);
                    if (pendingFlaw == PendingFlaw.OBSERVED_AGAIN_ON_WAKE) {
                        record(seq -> new ScenarioEvent.RequestObserved(
                                eventId(seq), seq, wallNow(), fetch.request, new KafkaApiKey((short) 1), (short) 11, 0,
                                List.of(CONTRACT_PARTITION), false, Optional.empty(), Optional.empty(), Optional.empty(),
                                java.util.OptionalInt.empty(), false,
                                named(ObservationCapabilities.REQUEST_CONNECTION, fetch.connection), Optional.empty()));
                    }
                    // The rules armed before the Fetch arrived have counted it; only a rule armed since that asks for it is given it now.
                    FaultRule acting = pendingFlaw == PendingFlaw.NEVER_ADOPTS ? null
                            : matchFetch(fetch, rule -> pendingFlaw == PendingFlaw.ADOPTS_EVERY_RULE
                                    || (rule.selector().includePending() && !fetch.armedAtArrival.contains(rule.id())));
                    if (acting != null) {
                        answerFetchWithError(fetch, acting);
                    } else {
                        answerFetchGenuinely(fetch);
                    }
                }
            }
        }

        /** Counts the Fetch for every armed rule of Fetch that {@code counts} accepts, records the matches and returns the rule that acts. */
        private FaultRule matchFetch(ParkedFetch fetch, java.util.function.Predicate<FaultRule> counts) {
            FaultRule acting = null;
            for (FaultRule rule : List.copyOf(armedRules)) {
                if (rule.selector().api().value() != 1 || !counts.test(rule)) {
                    continue;
                }
                int count = fetchCounts.merge(rule.id(), 1, Integer::sum);
                boolean fires = count == rule.selector().occurrence().nth()
                        || (pendingFlaw == PendingFlaw.RULE_NOT_SPENT_BY_THE_PARKED_FETCH && count > rule.selector().occurrence().nth());
                if (!fires) {
                    continue;
                }
                EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, wallNow(), rule.id(), fetch.request, "cluster", Optional.of(fetch.observed), stamp(rule.id()))));
                if (acting == null && rule.action() instanceof RuleAction.ReturnError) {
                    acting = rule;
                    fetch.matchedBy = matched;
                }
            }
            return acting;
        }

        private void answerFetchWithError(ParkedFetch fetch, FaultRule rule) {
            EventId applied = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                    eventId(seq), seq, wallNow(), rule.id(), fetch.request, RequestPhase.BEFORE_APPLY, "return-error",
                    Optional.of(fetch.matchedBy), stamp(rule.id()))));
            record(seq -> new ScenarioEvent.ResponseWritten(
                    eventId(seq), seq, wallNow(), fetch.request, Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(),
                    named(ObservationCapabilities.RESPONSE_CONNECTION, fetch.connection),
                    Optional.of(pendingFlaw == PendingFlaw.ANSWER_NOT_ATTRIBUTED_TO_THE_FAULT ? fetch.observed : applied)));
            if (pendingFlaw == PendingFlaw.ANSWERED_TWICE) {
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), fetch.request, Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(),
                        named(ObservationCapabilities.RESPONSE_CONNECTION, fetch.connection), Optional.of(fetch.observed)));
            }
            int code = ((RuleAction.ReturnError) rule.action()).error().value();
            fetch.answer = new PendingRequestContract.FetchAnswer(code, 0,
                    pendingFlaw == PendingFlaw.ANSWER_CARRIES_RECORDS ? 40 : 0);
            signalClients();
        }

        private void answerFetchGenuinely(ParkedFetch fetch) {
            record(seq -> new ScenarioEvent.ResponseWritten(
                    eventId(seq), seq, wallNow(), fetch.request, Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(),
                    named(ObservationCapabilities.RESPONSE_CONNECTION, fetch.connection), Optional.of(fetch.observed)));
            fetch.answer = new PendingRequestContract.FetchAnswer(0, 0, fetchData > 0 ? 40 : 0);
            signalClients();
        }

        /** The response written for a held request that is answered with {@code code}: it reports that error for the partition. */
        private void respondWithError(Held held, EventId cause, int code) {
            if (has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                ResponseErrors errors = new ResponseErrors(
                        Optional.empty(),
                        List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), KafkaErrorCode.of(code))),
                        false);
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), held.request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        java.util.OptionalInt.empty(), named(ObservationCapabilities.RESPONSE_CONNECTION, held.connection),
                        Optional.of(cause)));
            }
        }

        /** One request that a hold may hold: observed, matched, and held, or applied and answered. */
        HoldTraffic.PendingRequest startHoldable(HoldTraffic.Api api) {
            return startHoldable(api, api.key());
        }

        /** One read request of {@code key} (ListOffsets, OffsetFetch or FindCoordinator): it can be held, and applying it changes nothing. */
        ReadHoldContract.PendingRead startRead(int key) {
            Pending pending = (Pending) startHoldable(null, key);
            return new ReadHoldContract.PendingRead() {
                @Override
                public boolean finished() {
                    return pending.client != null;
                }

                @Override
                public boolean awaitAnswered(java.time.Duration timeout) {
                    awaitClient(() -> pending.client != null, timeout.toNanos());
                    return pending.client == HoldTraffic.Outcome.ACKNOWLEDGED;
                }

                @Override
                public int correlation() {
                    return 7;
                }

                @Override
                public Optional<Integer> answeredCorrelation() {
                    return pending.client == HoldTraffic.Outcome.ACKNOWLEDGED ? Optional.of(7) : Optional.empty();
                }
            };
        }

        private HoldTraffic.PendingRequest startHoldable(HoldTraffic.Api api, int key) {
            Pending pending = new Pending();
            synchronized (lock) {
                if (api == HoldTraffic.Api.END_TXN) {
                    // The transaction was begun and its record acknowledged before the EndTxn that commits it.
                    StateModel model = stateModel();
                    synchronized (model) {
                        model.open.add(model.log.size());
                        model.log.add(new StateValue.LogRecord(model.log.size(), new byte[] {1}, new byte[] {1}));
                    }
                }
                long connection = ++connections;
                RequestId request = new RequestId("req-" + (++requests));
                EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, wallNow(), request, new KafkaApiKey((short) key), (short) 9, 0,
                        List.of(CONTRACT_PARTITION), false, Optional.empty(), Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.empty(), false, named(ObservationCapabilities.REQUEST_CONNECTION, connection),
                        Optional.empty())));
                FaultRule acting = null;
                EventId actingMatch = null;
                for (FaultRule rule : List.copyOf(armedRules)) {
                    if (!selectsHoldable(rule, key)
                            || holdCounts.merge(rule.id(), 1, Integer::sum) != rule.selector().occurrence().nth()) {
                        continue;
                    }
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, wallNow(), rule.id(), request, "cluster", Optional.of(observed), stamp(rule.id()))));
                    boolean holds = rule.action() instanceof RuleAction.HoldRequest
                            || rule.action() instanceof RuleAction.WithholdResponse;
                    if (holds && acting == null) {
                        acting = rule;
                        actingMatch = matched;
                    }
                }
                if (acting == null) {
                    if (holdFlaw == HoldFlaw.BLOCKS_OTHER_REQUESTS && holds.stream().anyMatch(h -> h.outcome == null)) {
                        // Every other request waits behind the held one, as if the backend served one at a time.
                        blocked.add(() -> {
                            applyEffect(api);
                            pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                        });
                        return pending;
                    }
                    applyEffect(api);
                    Held plain = new Held(null, request, false, api, connection, pending, observed, observed);
                    respond(plain, observed);
                    pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                    return pending;
                }
                FaultRule rule = acting;
                EventId matched = actingMatch;
                boolean response = rule.action() instanceof RuleAction.WithholdResponse;
                Held held = new Held(rule, request, response, api, connection, pending, matched, observed);
                if (!response) {
                    held.cause = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, wallNow(), rule.id(), request, RequestPhase.BEFORE_APPLY, "hold-request",
                            Optional.of(matched), stamp(rule.id()))));
                    if (holdFlaw == HoldFlaw.APPLIES_WHILE_HELD) {
                        applyEffect(api);
                    }
                    if (holdFlaw == HoldFlaw.CLIENT_ANSWERED_WHILE_HELD) {
                        pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                    }
                } else {
                    if (holdFlaw != HoldFlaw.RESPONSE_HOLD_WITHHOLDS_THE_EFFECT) {
                        applyEffect(api);
                    }
                    EventId applied = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, wallNow(), rule.id(), request, RequestPhase.BEFORE_SEND,
                            "withhold-response", Optional.of(matched), stamp(rule.id()))));
                    held.cause = eventId(record(seq -> new ScenarioEvent.ResponseWithheld(
                            eventId(seq), seq, wallNow(), held.id, rule.id(), request, Optional.of(applied), stamp(rule.id()))));
                    if (holdFlaw == HoldFlaw.CLIENT_ANSWERED_WHILE_HELD) {
                        pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                    }
                }
                holds.add(held);
                pending.held = held;
                startBound(held);
                startRetention(held);
                return pending;
            }
        }

        /** Resolves a hold once: the first resolution decides, a later one returns it. Call with the lock held. */
        private HoldOutcome resolve(Held held, HoldState state, HoldCause why) {
            if (held.outcome != null) {
                if (state == HoldState.RELEASED && holdFlaw == HoldFlaw.RELEASE_RECORDS_AGAIN && held.response) {
                    record(seq -> new ScenarioEvent.ResponseReleased(
                            eventId(seq), seq, wallNow(), held.id, held.request, held.outcome.state(), held.outcome.cause(),
                            Optional.of(held.cause)));
                }
                if (state == HoldState.RELEASED && holdFlaw == HoldFlaw.RELEASE_RECORDS_AGAIN && !held.response) {
                    record(seq -> new ScenarioEvent.RequestHoldResolved(
                            eventId(seq), seq, wallNow(), held.id, held.rule.id(), held.request,
                            new ConnectionId("conn-" + held.connection), held.outcome.state(), held.outcome.cause(),
                            Optional.of(held.cause), stampArming(held.arming)));
                }
                if (state == HoldState.RELEASED && held.outcome.state() == HoldState.DISCARDED
                        && holdFlaw == HoldFlaw.RELEASE_AFTER_DISCARD_PROCESSES && !held.response) {
                    applyEffect(held.api);
                    held.pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                    return new HoldOutcome(held.id, held.request, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED);
                }
                if (retentionFlaw == RetentionFlaw.REPEATED_RELEASE_DROPS_DELIVERY && held.outcome.delivery().isPresent()) {
                    return new HoldOutcome(held.id, held.request, held.outcome.state(), held.outcome.cause());
                }
                return held.outcome;
            }
            ResponseDelivery delivery = held.response && state == HoldState.RELEASED && held.retain.isPresent() ? deliveryOf(held) : null;
            held.outcome = new HoldOutcome(held.id, held.request, state, why, Optional.ofNullable(delivery));
            if (held.response) {
                // A retained response's release is recorded when its write attempt has ended, before the response it describes.
                Optional<ResponseDelivery> recorded = retentionFlaw == RetentionFlaw.EVENT_WITHOUT_DELIVERY
                        ? Optional.empty() : Optional.ofNullable(delivery);
                record(seq -> new ScenarioEvent.ResponseReleased(
                        eventId(seq), seq, wallNow(), held.id, held.request, state, why, Optional.of(held.cause), recorded));
                if (state == HoldState.RELEASED) {
                    if (holdFlaw == HoldFlaw.RESPONSE_HOLD_WITHHOLDS_THE_EFFECT) {
                        applyEffect(held.api);
                    }
                    if (delivery == null || delivery.claimsWrite() || retentionFlaw == RetentionFlaw.CLAIMS_WRITTEN_AFTER_CLOSE) {
                        // A response that was withheld is written as the request's own: its cause is the request.
                        respond(held, held.observed);
                        held.pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                    } else {
                        // The backend attempted, or could not, and claims no delivery: the request was never answered.
                        held.pending.client = HoldTraffic.Outcome.CONNECTION_LOST; signalClients();
                    }
                } else {
                    if (holdFlaw == HoldFlaw.LOSS_UNDOES_THE_EFFECT) {
                        undoEffect(held.api);
                    }
                    held.pending.client = HoldTraffic.Outcome.CONNECTION_LOST; signalClients();
                }
            } else {
                EventId cause = holdFlaw == HoldFlaw.RESOLUTION_CAUSED_BY_THE_MATCH ? held.matched : held.cause;
                if (state == HoldState.RELEASED && holdFlaw == HoldFlaw.RESPONSE_BEFORE_RESOLUTION) {
                    applyEffect(held.api);
                    respond(held, held.cause);
                }
                record(seq -> new ScenarioEvent.RequestHoldResolved(
                        eventId(seq), seq, wallNow(), held.id, held.rule.id(), held.request,
                        new ConnectionId("conn-" + held.connection), state, why, Optional.of(cause), stampArming(held.arming)));
                boolean answers = held.rule.action() instanceof RuleAction.HoldRequest h && h.answerOnRelease().isPresent();
                if (state == HoldState.RELEASED && answers) {
                    // Released, a hold that answers is not processed: the client is told the rule's error and the effect never happens.
                    if (holdFlaw == HoldFlaw.ANSWER_PROCESSES_THE_REQUEST || holdFlaw == HoldFlaw.ANSWER_IS_THE_GENUINE_ACKNOWLEDGEMENT) {
                        applyEffect(held.api);
                    }
                    if (holdFlaw == HoldFlaw.ANSWER_NEVER_SENT) {
                        held.pending.client = HoldTraffic.Outcome.CONNECTION_LOST; signalClients();
                    } else {
                        respondWithError(held, holdFlaw == HoldFlaw.ANSWER_NOT_ATTRIBUTED_TO_THE_HOLD ? held.observed : held.cause,
                                ((RuleAction.HoldRequest) held.rule.action()).answerOnRelease().orElseThrow().value());
                        held.pending.client = holdFlaw == HoldFlaw.ANSWER_IS_THE_GENUINE_ACKNOWLEDGEMENT
                                ? HoldTraffic.Outcome.ACKNOWLEDGED : HoldTraffic.Outcome.FAILED;
                    }
                } else if (state == HoldState.RELEASED) {
                    if (holdFlaw != HoldFlaw.RESPONSE_BEFORE_RESOLUTION && holdFlaw != HoldFlaw.APPLIES_WHILE_HELD) {
                        applyEffect(held.api);
                    }
                    if (holdFlaw != HoldFlaw.RESPONSE_BEFORE_RESOLUTION) {
                        respond(held, held.cause);
                    }
                    held.pending.client = HoldTraffic.Outcome.ACKNOWLEDGED; signalClients();
                } else {
                    if (holdFlaw == HoldFlaw.DISCARD_STILL_APPLIES) {
                        applyEffect(held.api);
                    }
                    if (holdFlaw == HoldFlaw.RESPONSE_AFTER_DISCARD) {
                        respond(held, held.cause);
                    }
                    held.pending.client = HoldTraffic.Outcome.CONNECTION_LOST; signalClients();
                }
            }
            for (Runnable waiting : List.copyOf(blocked)) {
                blocked.remove(waiting);
                waiting.run();
            }
            return held.outcome;
        }

        private List<HoldOutcome> releaseHolds(RuleId rule) {
            RunWaits.Gate inFlight = heldMetadata.remove(rule);
            if (inFlight != null) {
                inFlight.countDown();
                return List.of();
            }
            synchronized (lock) {
                List<Held> mine = holds.stream()
                        .filter(h -> h.rule.id().equals(rule))
                        .filter(h -> holdFlaw == HoldFlaw.RELEASE_CROSSES_ARMINGS || h.arming == armings.getOrDefault(rule, 0))
                        .toList();
                if (mine.isEmpty()) {
                    if (holdFlaw == HoldFlaw.UNKNOWN_RELEASE_IS_SILENT) {
                        return List.of();
                    }
                    throw new BackendError.NotFound("rule " + rule + " holds nothing");
                }
                List<HoldOutcome> outcomes = new ArrayList<>();
                for (Held held : mine) {
                    outcomes.add(resolve(held, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
                }
                return outcomes;
            }
        }

        // --- response patches ---

        private final java.util.Set<RuleId> spentPatches = new java.util.HashSet<>();

        /** What the genuine Metadata answer reports: two brokers, partition 0 led by broker 0 with no error. */
        ResponsePatchContract.MetadataAnswer metadata() {
            FaultRule held = heldMetadataRule();
            if (held != null) {
                String name = ((RuleAction.WithholdResponse) held.action()).replaceWithSnapshot().orElseThrow();
                if (snapshotFlaw != SnapshotFlaw.HELD_REQUEST_ANSWERED_AT_ONCE) {
                    RunWaits.Gate released = new RunWaits.Gate(1);
                    heldMetadata.put(held.id(), released);
                    // The withholding is established, and recorded as such, before the requester waits: that is what a client of
                    // the contract waits for, not a period of silence.
                    RequestId request = new RequestId("req-withheld-" + held.id().value());
                    EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                            eventId(seq), seq, wallNow(), request, KnownKafkaIds.METADATA, (short) 9, 0, List.of(), false,
                            Optional.empty(), Optional.empty(), Optional.empty(),
                            java.util.OptionalInt.of(100), false,
                            named(ObservationCapabilities.REQUEST_CONNECTION, connections), Optional.empty())));
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, wallNow(), held.id(), request, "scope", Optional.of(observed), stamp(held.id()))));
                    record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, wallNow(), held.id(), request, RequestPhase.BEFORE_SEND,
                            "withhold-response", Optional.of(matched), stamp(held.id())));
                    try {
                        // Registered with the condition that releases it, so a harness asks whether the release has happened and
                        // does not read this thread's state, which still says "waiting" for a thread the release has just woken.
                        RunWaits.await(released, 30, java.util.concurrent.TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                ResponsePatchContract.MetadataAnswer snapshot = lazySnapshots.contains(name) || snapshotFlaw == SnapshotFlaw.REPLAY_ANSWERS_FRESH
                        ? currentMetadata() : metadataSnapshots.get(name);
                return snapshot;
            }
            Map<Integer, String> brokers = reportedBrokers();
            int leader = leaderOf(new TopicPartition(ResponsePatchContract.TOPIC, 0));
            int error = 0;
            java.util.List<Integer> replicas = java.util.List.of(leader);
            java.util.List<Integer> isr = java.util.List.of(leader);
            ResponsePatchContract.MetadataAnswer replayed = null;
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(KnownKafkaIds.METADATA)) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CaptureResponse capture) {
                    metadataSnapshots.put(capture.snapshot(), new ResponsePatchContract.MetadataAnswer(
                            brokers, leader, error, replicas, isr));
                    if (snapshotFlaw == SnapshotFlaw.CAPTURE_SWALLOWS_THE_ANSWER) {
                        leader = -1;
                    }
                }
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.ReplayResponse replay) {
                    if (snapshotFlaw == SnapshotFlaw.REPLAY_FREEZES_THE_CLUSTER) {
                        synchronized (lock) {
                            frozen = true;
                        }
                    }
                    if (snapshotFlaw != SnapshotFlaw.REPLAY_ANSWERS_FRESH) {
                        replayed = metadataSnapshots.get(replay.snapshot());
                    }
                }
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionReplicas set) {
                    replicas = set.replicas();
                    isr = set.isr();
                }
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.DropBroker drop) {
                    brokers.remove(drop.broker());
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.RewriteBroker rewrite) {
                    brokers.put(rewrite.broker(), rewrite.host() + ":" + rewrite.port());
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionLeader set) {
                    leader = set.leader();
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError set) {
                    error = set.error().value();
                }
            }
            if (snapshotFlaw == SnapshotFlaw.EVERY_ANSWER_IS_CAPTURED) {
                for (String name : metadataSnapshots.keySet()) {
                    metadataSnapshots.put(name, new ResponsePatchContract.MetadataAnswer(brokers, leader, error, replicas, isr));
                }
            }
            if (replayed != null) {
                return replayed;
            }
            return new ResponsePatchContract.MetadataAnswer(brokers, leader, error, replicas, isr);
        }

        /** What a client reads back for one request of {@code api}: the frame, genuine or spoiled by the rule that selected it. */
        FrameCorruptionContract.Answer corruptionAnswer(int api) {
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(new KafkaApiKey((short) api))) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame corrupt) {
                    switch (corrupt.mode()) {
                        case WRONG_CORRELATION_ID:
                            return new FrameCorruptionContract.Answer(true, 2, true);
                        case GARBAGE_BODY:
                            return new FrameCorruptionContract.Answer(true, 1, false);
                        default:
                            return new FrameCorruptionContract.Answer(false, 0, false);
                    }
                }
            }
            return new FrameCorruptionContract.Answer(true, 1, true);
        }

        /** The error the answer to one FindCoordinator for the contract's group reports; the cluster itself never errs. */
        int findCoordinatorError() {
            int error = 0;
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(new KafkaApiKey((short) 10))) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetCoordinatorError set
                        && set.key().equals(ResponsePatchContract.GROUP)) {
                    error = set.error().value();
                }
            }
            return error;
        }

        private final Map<TopicPartition, Integer> leaders = new java.util.HashMap<>();
        private final Map<String, ResponsePatchContract.MetadataAnswer> metadataSnapshots = new java.util.HashMap<>();
        private final Map<String, Integer> coordinatorSnapshots = new java.util.HashMap<>();
        private final java.util.Set<String> lazySnapshots = new java.util.HashSet<>(); // acquisitions the flaw defers to the use
        private final Map<RuleId, RunWaits.Gate> heldMetadata = new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.Set<RuleId> spentWithholds = new java.util.HashSet<>();

        /** The Metadata answer as the cluster gives it now, with no rule applied: what an acquisition keeps. */
        private ResponsePatchContract.MetadataAnswer currentMetadata() {
            int leader = leaderOf(new TopicPartition(ResponsePatchContract.TOPIC, 0));
            return new ResponsePatchContract.MetadataAnswer(reportedBrokers(), leader, 0, java.util.List.of(leader), java.util.List.of(leader));
        }

        /** An explicit capture: the backend asks its own cluster now and keeps the answer, and says that it did. */
        void acquireSnapshot(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot acquire) {
            if (acquire.source() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf) {
                if (snapshotFlaw == SnapshotFlaw.ACQUISITION_TAKES_THE_LATER_ANSWER) {
                    lazySnapshots.add(acquire.snapshot());
                } else {
                    metadataSnapshots.put(acquire.snapshot(), currentMetadata());
                }
            } else {
                coordinatorSnapshots.put(acquire.snapshot(), Math.floorMod(((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation
                        .AcquireResponseSnapshot.Source.CoordinatorOf) acquire.source()).group().hashCode() + coordinatorEpoch, 3));
            }
            if (snapshotFlaw != SnapshotFlaw.ACQUISITION_NOT_RECORDED) {
                record(seq -> new ScenarioEvent.ResponseSnapshotAcquired(
                        eventId(seq), seq, wallNow(), acquire.snapshot(),
                        acquire.source() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf
                                ? 3 : 10,
                        12, Optional.empty()));
            }
        }

        /** The armed rule that withholds the next Metadata answer and replaces it with a snapshot, or null. */
        private FaultRule heldMetadataRule() {
            synchronized (lock) {
                for (FaultRule candidate : armedRules) {
                    if (candidate.action() instanceof RuleAction.WithholdResponse w && w.replaceWithSnapshot().isPresent()
                            && candidate.selector().api().equals(KnownKafkaIds.METADATA) && spentWithholds.add(candidate.id())) {
                        return candidate;
                    }
                }
                return null;
            }
        }
        private int coordinatorEpoch;

        private boolean forwarding;
        private final java.util.Set<String> createdTopics = new java.util.HashSet<>();

        /** The controller of the double's three brokers: the last, as a cluster picks it at start. */
        int controllerNode() {
            return 2;
        }

        /**
         * One CreateTopics a client sent to {@code broker}: the controller serves it; another broker answers NOT_CONTROLLER, or, while
         * delegation is on, has the controller execute it and records that it did, caused by the request.
         */
        int createTopicAt(int broker, String topic) {
            long requestNumber;
            long connection;
            boolean delegate;
            synchronized (lock) {
                requestNumber = ++requests;
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
                delegate = broker != controllerNode() && forwarding && delegationFlaw != DelegationFlaw.FORWARDING_IGNORED;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, new KafkaApiKey((short) 19), (short) 5, broker, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
            boolean served = broker == controllerNode();
            if (!served && !delegate) {
                return ControllerContract.NOT_CONTROLLER;
            }
            if (delegate || delegationFlaw == DelegationFlaw.RECORDED_FOR_THE_CONTROLLER_TOO) {
                boolean wrong = delegationFlaw == DelegationFlaw.NAMES_THE_WRONG_BROKERS;
                if (delegationFlaw != DelegationFlaw.NOT_RECORDED) {
                    int times = delegationFlaw == DelegationFlaw.RECORDED_TWICE ? 2 : 1;
                    for (int i = 0; i < times; i++) {
                        record(seq -> new ScenarioEvent.ControllerRequestDelegated(
                                eventId(seq), seq, wallNow(), request, 19, wrong ? controllerNode() : broker,
                                wrong ? broker : controllerNode(), Optional.of(observed)));
                    }
                }
            }
            synchronized (lock) {
                if (delegationFlaw == DelegationFlaw.THE_CONTROLLER_DOES_NOT_EXECUTE_IT) {
                    return 0;
                }
                return createdTopics.add(topic) ? 0 : 36; // TOPIC_ALREADY_EXISTS
            }
        }

        /** The coordinator of a group as a client learns it from one FindCoordinator, as captured or replayed by a patch. */
        int coordinatorOf(String group) {
            int node;
            synchronized (lock) {
                node = Math.floorMod(group.hashCode() + coordinatorEpoch, 3);
            }
            Integer replayed = null;
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(new KafkaApiKey((short) 10))) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CaptureResponse capture) {
                    coordinatorSnapshots.put(capture.snapshot(), node);
                    if (snapshotFlaw == SnapshotFlaw.CAPTURE_SWALLOWS_THE_ANSWER) {
                        node = -1;
                    }
                }
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.ReplayResponse replay) {
                    if (snapshotFlaw == SnapshotFlaw.REPLAY_FREEZES_THE_CLUSTER) {
                        synchronized (lock) {
                            frozen = true;
                        }
                    }
                    if (snapshotFlaw != SnapshotFlaw.REPLAY_ANSWERS_FRESH) {
                        replayed = coordinatorSnapshots.get(replay.snapshot());
                    }
                }
            }
            if (snapshotFlaw == SnapshotFlaw.EVERY_ANSWER_IS_CAPTURED) {
                for (String name : coordinatorSnapshots.keySet()) {
                    coordinatorSnapshots.put(name, node);
                }
            }
            return replayed != null ? replayed : node;
        }

        int leaderOf(TopicPartition partition) {
            int leader;
            synchronized (lock) {
                leader = leaders.getOrDefault(partition, 0);
            }
            if (viewReadsRecorded) {
                recordViewRead();
            }
            return leader;
        }

        /** Responses to view reads that a client has already received and the double has not yet recorded. */
        private final List<Runnable> trailingResponses = new ArrayList<>();

        /**
         * A client's read of a view is a request on the wire: it is observed when it is read, and its response is recorded after
         * the client has it, at the next thing the double handles, the way a backend records a response after its write returns
         * (ADR-0006: the recording of a response can trail the client's receipt of it).
         */
        private void recordViewRead() {
            long requestNumber;
            long connection;
            synchronized (lock) {
                requestNumber = ++requests;
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, new KafkaApiKey((short) 3), (short) 5, 0, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
            synchronized (lock) {
                trailingResponses.add(() -> record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), request, Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.of(60),
                        named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                        Optional.of(observed))));
            }
        }

        private void recordTrailingResponses() {
            List<Runnable> due;
            synchronized (lock) {
                due = List.copyOf(trailingResponses);
                trailingResponses.clear();
            }
            due.forEach(Runnable::run);
        }

        private long logEnd;
        private final Map<String, long[]> snapshots = new java.util.HashMap<>();
        private boolean frozen;

        /** The high watermark and the last stable offset the answer to one Fetch reports: the log's end, as patched or replayed. */
        long[] fetchOffsets() {
            long end;
            synchronized (lock) {
                end = logEnd;
            }
            long[] offsets = {end, end, -1};
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(new KafkaApiKey((short) 1))) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark set) {
                    offsets[0] = set.offset();
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset set) {
                    offsets[1] = set.offset();
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPreferredReadReplica set) {
                    offsets[2] = set.replica();
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CaptureResponse capture) {
                    snapshots.put(capture.snapshot(), offsets.clone());
                    if (snapshotFlaw == SnapshotFlaw.CAPTURE_SWALLOWS_THE_ANSWER) {
                        offsets = new long[] {0, 0, -1};
                    }
                } else if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.ReplayResponse replay) {
                    if (snapshotFlaw != SnapshotFlaw.REPLAY_ANSWERS_FRESH) {
                        offsets = snapshots.get(replay.snapshot()).clone();
                    }
                    if (snapshotFlaw == SnapshotFlaw.REPLAY_FREEZES_THE_CLUSTER) {
                        frozen = true;
                    }
                }
            }
            if (snapshotFlaw == SnapshotFlaw.EVERY_ANSWER_IS_CAPTURED) {
                for (String name : snapshots.keySet()) {
                    snapshots.put(name, offsets.clone());
                }
            }
            return offsets;
        }

        private int driftedThrottle;
        private final java.util.List<Integer> driftedReplicas = new java.util.ArrayList<>();

        /**
         * What the answer to one hand-written request of {@code api} reports, as named fields (see
         * {@link ResponsePatchContract.PatchTraffic#reported}): the cluster's own state, then the patches of the rule that selected
         * the request, in order. The double's cluster is one broker's log end and leader; a patch never changes it.
         */
        java.util.Map<String, String> reported(int api, String topic) {
            long end;
            synchronized (lock) {
                end = logEnd;
                if (api == 0 && !frozen) {
                    logEnd++;
                }
            }
            java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
            int leader = leaderOf(new TopicPartition(ResponsePatchContract.TOPIC, 0));
            switch (api) {
                case 3:
                    m.put("topicError", "0");
                    m.put("partitionCount", "1");
                    m.put("leader", Integer.toString(leader));
                    m.put("leaderEpoch", "5");
                    m.put("replicas", Integer.toString(leader) + (patchFlaw == PatchFlaw.PATCH_CHANGES_THE_CLUSTER
                            ? driftedReplicas.stream().map(r -> "," + r).collect(java.util.stream.Collectors.joining()) : ""));
                    m.put("isr", Integer.toString(leader));
                    m.put("offline", "");
                    break;
                case 1:
                    m.put("partitionError", "0");
                    m.put("hwm", Long.toString(end));
                    m.put("lso", Long.toString(end));
                    m.put("logStart", "0");
                    m.put("recordBytes", end > 0 ? "70" : "0");
                    m.put("preferred", "-1");
                    break;
                case 0:
                    m.put("partitionError", "0");
                    break;
                case 19:
                    m.put("topicError", "36");
                    break;
                default:
                    throw new AssertionError("the double reports nothing of API " + api);
            }
            m.put("throttle", Integer.toString(patchFlaw == PatchFlaw.PATCH_CHANGES_THE_CLUSTER ? driftedThrottle : 0));
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(new KafkaApiKey((short) api), topic)) {
                switch (patch.kind()) {
                    case "set-topic-error" -> {
                        var set = (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetTopicError) patch;
                        if (api == 3 && set.topic().equals(topic)) {
                            m.put("topicError", Integer.toString(set.error().value()));
                            m.put("partitionCount", "0");
                            for (String f : List.of("leader", "leaderEpoch", "replicas", "isr", "offline")) {
                                m.put(f, "-");
                            }
                        }
                    }
                    case "set-leader-epoch" -> m.put("leaderEpoch", Integer.toString(((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLeaderEpoch) patch).epoch()));
                    case "advance-leader-epoch" -> m.put("leaderEpoch", Integer.toString(Math.addExact(Integer.parseInt(m.get("leaderEpoch")), ((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AdvanceLeaderEpoch) patch).delta())));
                    case "append-partition-replicas" -> {
                        var set = (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AppendPartitionReplicas) patch;
                        m.put("replicas", m.get("replicas") + set.replicas().stream().map(r -> "," + r)
                                .collect(java.util.stream.Collectors.joining()));
                        if (patchFlaw == PatchFlaw.PATCH_CHANGES_THE_CLUSTER) {
                            driftedReplicas.addAll(set.replicas());
                        }
                    }
                    case "set-offline-replicas" -> m.put("offline", ((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetOfflineReplicas) patch)
                            .replicas().stream().map(String::valueOf).collect(java.util.stream.Collectors.joining(",")));
                    case "set-partition-error" -> {
                        if (api != 3) {
                            m.put("partitionError", Integer.toString(((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError) patch).error().value()));
                        }
                    }
                    case "set-log-start-offset" -> m.put("logStart", Long.toString(((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLogStartOffset) patch).offset()));
                    case "strip-records" -> m.put("recordBytes", "0");
                    case "set-throttle" -> {
                        int millis = ((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle) patch).millis();
                        m.put("throttle", Integer.toString(millis));
                        if (patchFlaw == PatchFlaw.PATCH_CHANGES_THE_CLUSTER) {
                            driftedThrottle = millis;
                        }
                    }
                    case "set-high-watermark" -> m.put("hwm", Long.toString(((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark) patch).offset()));
                    case "set-last-stable-offset" -> m.put("lso", Long.toString(((studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset) patch).offset()));
                    default -> { }
                }
            }
            return m;
        }

        /** The throttle time of the answer to one Produce. */
        int produceThrottle() {
            synchronized (lock) {
                if (!frozen) {
                    logEnd++;
                }
            }
            int throttle = 0;
            for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch : handlePatchable(KnownKafkaIds.PRODUCE)) {
                if (patch instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle set) {
                    throttle = set.millis();
                }
            }
            return throttle;
        }

        /**
         * One request of {@code api}, with the armed rule that patches its answer: the events a backend records and the patches
         * that apply to this one answer. A rule patches one answer and is then spent.
         */
        private List<studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch> handlePatchable(KafkaApiKey api) {
            return handlePatchable(api, null);
        }

        /** As above for a request that names {@code topic} (Metadata), which a rule that selects a topic is matched by. */
        private List<studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch> handlePatchable(KafkaApiKey api, String topic) {
            long requestNumber;
            long connection;
            FaultRule rule = null;
            synchronized (lock) {
                requestNumber = ++requests;
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
                for (FaultRule candidate : armedRules) {
                    if (candidate.action() instanceof RuleAction.PatchResponse && candidate.selector().api().equals(api)
                            && (patchFlaw == PatchFlaw.PATCH_PERSISTS
                                    || candidate.selector().occurrence().isPersistent() && patchFlaw != PatchFlaw.PERSISTENT_RULE_FIRES_ONCE
                                    || !spentPatches.contains(candidate.id()))
                            && (topic == null || patchFlaw == PatchFlaw.TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST
                                    || candidate.selector().topic().isEmpty() || candidate.selector().topic().get().equals(topic))) {
                        rule = candidate;
                        break;
                    }
                }
                if (rule != null) {
                    spentPatches.add(rule.id());
                }
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, api, (short) 9, 0, List.of(), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
            EventId cause = observed;
            FaultRule patched = patchFlaw == PatchFlaw.IGNORES_THE_PATCH ? null : rule;
            if (rule != null) {
                FaultRule matchedRule = rule;
                EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, wallNow(), matchedRule.id(), request, "scope", Optional.of(observed),
                        stamp(matchedRule.id()))));
                cause = matched;
                if (patched != null && patchFlaw != PatchFlaw.NO_FAULT_APPLIED) {
                    RequestPhase phase = patchFlaw == PatchFlaw.WRONG_PHASE ? RequestPhase.BEFORE_APPLY : RequestPhase.BEFORE_SEND;
                    EventId applied = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, wallNow(), matchedRule.id(), request, phase,
                            matchedRule.action().getClass().getSimpleName(), Optional.of(matched), stamp(matchedRule.id()))));
                    if (patchFlaw != PatchFlaw.RESPONSE_NOT_ATTRIBUTED) {
                        cause = applied;
                    }
                }
            }
            EventId responseCause = cause;
            List<studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch> patches =
                    patched == null ? List.of() : ((RuleAction.PatchResponse) patched.action()).patches();
            boolean truncated = patches.stream().anyMatch(p -> p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame c
                    && c.mode() == studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.TRUNCATE);
            boolean spoiledWhole = !truncated && patches.stream()
                    .anyMatch(p -> p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame);
            if (truncated && corruptionFlaw != CorruptionFlaw.TRUNCATION_RECORDED_AS_A_RESPONSE) {
                // Half a frame is not a response: what is recorded is the loss of the connection it ended.
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, wallNow(), ConnectionCloseReason.FAULT, Optional.of(request),
                        named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, connection),
                        corruptionFlaw == CorruptionFlaw.TRUNCATION_CLOSE_UNATTRIBUTED ? Optional.empty() : Optional.of(responseCause)));
                synchronized (lock) {
                    current = 0; // the connection is gone; the next request arrives on a new one
                }
            } else if (!(spoiledWhole && corruptionFlaw == CorruptionFlaw.WHOLE_FRAME_NOT_RECORDED)) {
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(produceErrors(Optional.empty())) : Optional.empty(),
                        java.util.OptionalInt.of(60),
                        named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                        Optional.of(responseCause)));
            }
            return patches;
        }

        // --- traffic ---

        private boolean has(CapabilityId type) {
            return advertised.contains(type);
        }

        private static boolean losesTheConnection(RuleAction action) {
            return action instanceof RuleAction.DisconnectConnection || action instanceof RuleAction.ResetConnection;
        }

        private boolean executes(FaultRule rule) {
            return rule.action() instanceof RuleAction.ReturnError || losesTheConnection(rule.action());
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

        /** What the double says about the acknowledgment mode of the Produce it just handled. */
        private java.util.OptionalInt reportedAcks(short acks) {
            if (!has(ObservationCapabilities.PRODUCE_ACKS)) {
                return flaw == Flaw.ACKS_NAMED_WITHOUT_CAPABILITY ? java.util.OptionalInt.of(acks) : java.util.OptionalInt.empty();
            }
            if (flaw == Flaw.ACKS_CONSTANT) {
                return java.util.OptionalInt.of(1);
            }
            if (flaw == Flaw.ACKS_ZERO_IS_ABSENT && acks == 0) {
                return java.util.OptionalInt.empty();
            }
            if (flaw == Flaw.ACKS_NEGATIVE_AS_LEADER && acks == -1) {
                return java.util.OptionalInt.of(1);
            }
            return java.util.OptionalInt.of(acks);
        }

        /** A Produce of one record with a value of {@code payload} bytes: a 100-byte frame plus the payload. */
        private ObservationTraffic.ProduceResult lastProduce = ObservationTraffic.ProduceResult.ok();
        private final Map<RuleId, Integer> lifetimeMatches = new java.util.HashMap<>();

        private final Map<RuleId, Integer> adminMatches = new java.util.HashMap<>();

        /**
         * One administration operation as a client does it: a request, and, when the answer is an error a client retries, the
         * request again, until it is answered or the client gives up after four tries.
         */
        AdminFaultContract.Outcome adminRun(int api) {
            KafkaApiKey key = new KafkaApiKey((short) api);
            for (int attempt = 1; attempt <= 4; attempt++) {
                long requestNumber;
                long connection;
                FaultRule rule = null;
                synchronized (lock) {
                    requestNumber = ++requests;
                    if (current == 0) {
                        current = ++connections;
                    }
                    connection = current;
                    for (FaultRule candidate : armedRules) {
                        if (!(candidate.action() instanceof RuleAction.ReturnError) || !candidate.selector().api().equals(key)
                                || adminFlaw == AdminFlaw.IGNORES_THE_RULE) {
                            continue;
                        }
                        // The topic the operation names: the contract traffic creates admin-contract-topic and works on contract-topic.
                        String requested = api == 19 ? "admin-contract-topic" : "contract-topic";
                        if (candidate.selector().topic().isPresent() && adminFlaw != AdminFlaw.IGNORES_THE_TOPIC
                                && !candidate.selector().topic().get().equals(requested)) {
                            continue;
                        }
                        int n = adminMatches.merge(candidate.id(), 1, Integer::sum);
                        int nth = adminFlaw == AdminFlaw.IGNORES_THE_OCCURRENCE ? 1 : candidate.selector().occurrence().nth();
                        if (n == nth || (adminFlaw == AdminFlaw.FIRES_EVERY_TIME && n >= nth)) {
                            rule = candidate;
                            break;
                        }
                    }
                }
                RequestId request = new RequestId("req-" + requestNumber);
                EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, wallNow(), request, key, (short) 5, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.of(100), false,
                        named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
                EventId cause = observed;
                Optional<KafkaErrorCode> answered = Optional.empty();
                if (rule != null) {
                    FaultRule matchedRule = rule;
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, wallNow(), matchedRule.id(), request, "scope", Optional.of(observed),
                            stamp(matchedRule.id()))));
                    RequestPhase phase = adminFlaw == AdminFlaw.WRONG_PHASE
                            ? RequestPhase.AFTER_APPLY_BEFORE_RESPONSE : RequestPhase.BEFORE_APPLY;
                    cause = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                            eventId(seq), seq, wallNow(), matchedRule.id(), request, phase,
                            matchedRule.action().getClass().getSimpleName(), Optional.of(matched), stamp(matchedRule.id()))));
                    answered = Optional.of(((RuleAction.ReturnError) rule.action()).error());
                }
                EventId responseCause = cause;
                Optional<KafkaErrorCode> told = answered;
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), request, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) && !(adminFlaw == AdminFlaw.RESPONSE_ERRORS_OMITTED && told.isPresent())
                                ? Optional.of(produceErrors(told)) : Optional.empty(),
                        java.util.OptionalInt.of(60),
                        named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                        Optional.of(responseCause)));
                if (answered.isEmpty()) {
                    return AdminFaultContract.Outcome.done();
                }
                int code = answered.get().value();
                if (!(api == 1 ? FetchFaultContract.FETCH_RETRIED : api == AdminFaultContract.PUSH_TELEMETRY ? Set.<Integer>of() : AdminFaultContract.ADMIN_RETRIED).contains(code)) {
                    return AdminFaultContract.Outcome.error(code);
                }
            }
            return AdminFaultContract.Outcome.error(api == 1 ? 6 : 41);
        }

        private final Map<RuleId, Integer> partialMatches = new java.util.HashMap<>();
        private final long[] partialHighWatermark = new long[2];
        private final Map<String, Map<Integer, Long>> partialCommits = new java.util.HashMap<>();
        private boolean partialUsed;

        /**
         * One request that addresses partitions 0 and 1 of {@code contract-topic}: a rule that fails partition 0 before the
         * request is applied lets partition 1 through, and what the client is told for each partition is returned.
         */
        Map<Integer, Integer> partialRun(int api, String group, long offset0, long offset1) {
            KafkaApiKey key = new KafkaApiKey((short) api);
            long requestNumber;
            long connection;
            FaultRule rule = null;
            synchronized (lock) {
                partialUsed = true;
                requestNumber = ++requests;
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
                for (FaultRule candidate : armedRules) {
                    if (!(candidate.action() instanceof RuleAction.ReturnPartitionError) || !candidate.selector().api().equals(key)) {
                        continue;
                    }
                    int n = partialMatches.merge(candidate.id(), 1, Integer::sum);
                    int nth = candidate.selector().occurrence().nth();
                    if (n == nth || (partialFlaw == PartialFlaw.FIRES_EVERY_TIME && n >= nth)) {
                        rule = candidate;
                        break;
                    }
                }
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, key, (short) 5, 0, List.of(CONTRACT_PARTITION), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
            EventId cause = observed;
            int code = 0;
            if (rule != null) {
                FaultRule matchedRule = rule;
                code = ((RuleAction.ReturnPartitionError) rule.action()).error().value();
                EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, wallNow(), matchedRule.id(), request, "scope", Optional.of(observed),
                        stamp(matchedRule.id()))));
                RequestPhase phase = partialFlaw == PartialFlaw.WRONG_PHASE
                        ? RequestPhase.AFTER_APPLY_BEFORE_RESPONSE : RequestPhase.BEFORE_APPLY;
                EventId applied = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                        eventId(seq), seq, wallNow(), matchedRule.id(), request, phase,
                        matchedRule.action().getClass().getSimpleName(), Optional.of(matched), stamp(matchedRule.id()))));
                cause = partialFlaw == PartialFlaw.RESPONSE_NOT_ATTRIBUTED_TO_THE_FAULT ? observed : applied;
            }
            int failed = rule == null ? 0 : code;
            int told0 = failed;
            int told1 = partialFlaw == PartialFlaw.FAILS_BOTH_PARTITIONS ? failed : 0;
            synchronized (lock) {
                boolean apply0 = told0 == 0 || partialFlaw == PartialFlaw.APPLIES_THE_FAILED_PARTITION;
                boolean apply1 = told1 == 0 && partialFlaw != PartialFlaw.DROPS_THE_OTHER_PARTITION;
                if (api == 0) {
                    partialHighWatermark[0] += apply0 ? 1 : 0;
                    partialHighWatermark[1] += apply1 ? 1 : 0;
                } else {
                    Map<Integer, Long> commits = partialCommits.computeIfAbsent(group, g -> new java.util.TreeMap<>());
                    if (apply0) {
                        commits.put(0, offset0);
                    }
                    if (apply1) {
                        commits.put(1, offset1);
                    }
                }
            }
            List<ResponseErrors.EntityError> entities = new ArrayList<>();
            entities.add(new ResponseErrors.EntityError(
                    new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), KafkaErrorCode.of(told0)));
            if (partialFlaw != PartialFlaw.RESPONSE_REPORTS_ONE_ENTITY) {
                entities.add(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved("contract-topic"), 1)), KafkaErrorCode.of(told1)));
            }
            EventId responseCause = cause;
            record(seq -> new ScenarioEvent.ResponseWritten(
                    eventId(seq), seq, wallNow(), request, Optional.empty(),
                    has(ObservationCapabilities.RESPONSE_ERRORS)
                            ? Optional.of(new ResponseErrors(Optional.empty(), entities, false)) : Optional.empty(),
                    java.util.OptionalInt.of(60), named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                    Optional.of(responseCause)));
            return Map.of(0, told0, 1, told1);
        }

        /**
         * One OffsetFetch of version 8 naming {@code groups}: a rule that selects one of them fails that group's entry before the
         * request is applied and the others are fetched normally; what the client is told for each group is returned, in order.
         */
        Map<String, PartialErrorContract.PartialErrorTraffic.GroupEntry> groupRun(List<String> groups) {
            KafkaApiKey key = new KafkaApiKey((short) 9);
            long requestNumber;
            long connection;
            FaultRule rule = null;
            synchronized (lock) {
                partialUsed = true;
                requestNumber = ++requests;
                if (current == 0) {
                    current = ++connections;
                }
                connection = current;
                for (FaultRule candidate : armedRules) {
                    if (!(candidate.action() instanceof RuleAction.ReturnPartitionError) || !candidate.selector().api().equals(key)) {
                        continue;
                    }
                    boolean named = candidate.selector().group().map(groups::contains).orElse(true);
                    if (partialFlaw == PartialFlaw.MATCHES_NO_BATCHED_GROUP && groups.size() > 1) {
                        named = false;
                    }
                    if (!named) {
                        continue;
                    }
                    int n = partialMatches.merge(candidate.id(), 1, Integer::sum);
                    int nth = candidate.selector().occurrence().nth();
                    if (n == nth || (partialFlaw == PartialFlaw.FIRES_EVERY_TIME && n >= nth)) {
                        rule = candidate;
                        break;
                    }
                }
            }
            RequestId request = new RequestId("req-" + requestNumber);
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, key, (short) 8, 0, List.of(CONTRACT_PARTITION), false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    java.util.OptionalInt.of(100), false,
                    named(ObservationCapabilities.REQUEST_CONNECTION, connection), Optional.empty())));
            EventId cause = observed;
            int code = 0;
            String failedGroup = null;
            if (rule != null) {
                FaultRule matchedRule = rule;
                code = ((RuleAction.ReturnPartitionError) rule.action()).error().value();
                failedGroup = rule.selector().group().orElse(null);
                EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, wallNow(), matchedRule.id(), request, "scope", Optional.of(observed),
                        stamp(matchedRule.id()))));
                RequestPhase phase = partialFlaw == PartialFlaw.WRONG_PHASE
                        ? RequestPhase.AFTER_APPLY_BEFORE_RESPONSE : RequestPhase.BEFORE_APPLY;
                EventId applied = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                        eventId(seq), seq, wallNow(), matchedRule.id(), request, phase,
                        matchedRule.action().getClass().getSimpleName(), Optional.of(matched), stamp(matchedRule.id()))));
                cause = partialFlaw == PartialFlaw.RESPONSE_NOT_ATTRIBUTED_TO_THE_FAULT ? observed : applied;
            }
            Map<String, PartialErrorContract.PartialErrorTraffic.GroupEntry> told = new java.util.LinkedHashMap<>();
            List<ResponseErrors.EntityError> entities = new ArrayList<>();
            synchronized (lock) {
                for (String group : groups) {
                    boolean failed = rule != null && (group.equals(failedGroup) || partialFlaw == PartialFlaw.FAILS_BOTH_PARTITIONS);
                    boolean fetched = !failed && !(rule != null && partialFlaw == PartialFlaw.DROPS_THE_OTHER_PARTITION && !group.equals(failedGroup));
                    boolean offsetShown = fetched || partialFlaw == PartialFlaw.APPLIES_THE_FAILED_PARTITION;
                    long offset = offsetShown ? partialCommits.getOrDefault(group, Map.of()).getOrDefault(0, -1L) : -1;
                    int told0 = failed ? code : 0;
                    told.put(group, new PartialErrorContract.PartialErrorTraffic.GroupEntry(told0, offset));
                    if (partialFlaw != PartialFlaw.RESPONSE_REPORTS_ONE_ENTITY || entities.isEmpty()) {
                        entities.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.Group(group), KafkaErrorCode.of(told0)));
                    }
                }
            }
            EventId responseCause = cause;
            record(seq -> new ScenarioEvent.ResponseWritten(
                    eventId(seq), seq, wallNow(), request, Optional.empty(),
                    has(ObservationCapabilities.RESPONSE_ERRORS)
                            ? Optional.of(new ResponseErrors(Optional.empty(), entities, false)) : Optional.empty(),
                    java.util.OptionalInt.of(60), named(ObservationCapabilities.RESPONSE_CONNECTION, connection),
                    Optional.of(responseCause)));
            return told;
        }

        /** The partition offsets of the two partitions the partial error traffic writes, as the double holds them. */
        private StateValue partialOffsets(StateQuery.PartitionOffsets asked) {
            Map<TopicPartition, StateValue.PartitionOffset> offsets = new HashMap<>();
            for (TopicPartition partition : asked.partitions()) {
                if (!partition.topic().equals("contract-topic") || partition.partition() > 1) {
                    throw new BackendError.NotFound("no partition " + partition);
                }
                long end = partialHighWatermark[partition.partition()];
                offsets.put(partition, new StateValue.PartitionOffset(0, end, OptionalLong.of(end)));
            }
            return new StateValue.PartitionOffsetsValue(offsets);
        }

        private StateValue partialCommitted(StateQuery.CommittedOffsets asked) {
            Map<TopicPartition, Long> offsets = new HashMap<>();
            partialCommits.getOrDefault(asked.group(), Map.of()).forEach(
                    (partition, offset) -> offsets.put(new TopicPartition("contract-topic", partition), offset));
            return new StateValue.CommittedOffsetsValue(offsets);
        }

        /** The topic's {@code max.message.bytes}, 0 when it has none. */
        private int maxMessageBytes;
        private long recordsInTheLog;

        /** A Produce of one record of {@code payload} bytes, a frame of 100 bytes around it, and what the client was told. */
        ObservationTraffic.ProduceResult produceWithLimit(int payload) {
            synchronized (lock) {
                boolean over = maxMessageBytes > 0 && payload + 100 > maxMessageBytes;
                if (limitFlaw == LimitFlaw.IGNORES_THE_LIMIT) {
                    over = false;
                } else if (limitFlaw == LimitFlaw.REFUSES_WITHIN_THE_LIMIT && maxMessageBytes > 0) {
                    over = true;
                }
                if (over) {
                    if (limitFlaw == LimitFlaw.APPLIES_THE_REFUSED) {
                        recordsInTheLog++;
                    }
                    return new ObservationTraffic.ProduceResult(
                            false, java.util.OptionalInt.of(limitFlaw == LimitFlaw.WRONG_ERROR ? 3 : 10), false);
                }
                recordsInTheLog++;
                return ObservationTraffic.ProduceResult.ok();
            }
        }

        long recordsInTheLog() {
            synchronized (lock) {
                return recordsInTheLog;
            }
        }

        /** One ordinary Produce, and what the client was told. */
        ObservationTraffic.ProduceResult produceResult() {
            handleRequest(false);
            synchronized (lock) {
                return lastProduce;
            }
        }

        /** Whether a rule with a lifetime acts on this matching request; a rule with the default lifetime always does. */
        private boolean fires(FaultRule rule) {
            studio.goodlabs.kafka.kestrel.domain.fault.Occurrence o = rule.selector().occurrence();
            if (!o.repeats() && o.nth() == 1) {
                return true;
            }
            int n;
            synchronized (lock) {
                n = lifetimeMatches.merge(rule.id(), 1, Integer::sum);
            }
            int nth = lifetimeFlaw == LifetimeFlaw.IGNORES_THE_NTH ? 1 : o.nth();
            int times = o.times();
            if (lifetimeFlaw == LifetimeFlaw.COUNTED_FIRES_ONCE && !o.isPersistent()) {
                times = 1;
            }
            if (lifetimeFlaw == LifetimeFlaw.COUNTED_NEVER_STOPS && !o.isPersistent()) {
                times = studio.goodlabs.kafka.kestrel.domain.fault.Occurrence.PERSISTENT;
            }
            if (lifetimeFlaw == LifetimeFlaw.PERSISTENT_STOPS_AFTER_ONE && o.isPersistent()) {
                times = 1;
            }
            if (triggerFlaw == TriggerFlaw.CLAIMED_MORE_THAN_ONCE && rule.action() instanceof RuleAction.ApplyMutation) {
                times = studio.goodlabs.kafka.kestrel.domain.fault.Occurrence.PERSISTENT;
            }
            return n >= nth && (times == studio.goodlabs.kafka.kestrel.domain.fault.Occurrence.PERSISTENT || n < nth + times);
        }

        void handleRequest(boolean idempotent, int payload) {
            handleRequest(idempotent, payload, (short) -1);
        }

        /** A Produce with the acknowledgment mode {@code acks}, which the client chose. */
        void handleRequest(boolean idempotent, int payload, short acks) {
            recordTrailingResponses();
            synchronized (lock) {
                lastProduce = ObservationTraffic.ProduceResult.ok();
            }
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
            boolean disconnects = rules.stream().anyMatch(r -> losesTheConnection(r.action()));
            if (flaw == Flaw.CLOSE_BEFORE_REQUEST && disconnects && has(ObservationCapabilities.CONNECTION_CLOSED)) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, wallNow(), ConnectionCloseReason.FAULT, Optional.of(request),
                        named(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, connection), Optional.empty()));
            }
            EventId observed = null;
            if (has(ObservationCapabilities.REQUEST_OBSERVED)) {
                observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, wallNow(), request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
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
                        reportedAcks(acks),
                        ordinaryProduceDetails(),
                        Optional.empty())));
            }
            EventId last = observed;
            FaultRule applied = null;
            Runnable afterResponse = null;
            if (observed != null && has(ObservationCapabilities.RULE_MATCHED)) {
                for (FaultRule rule : rules) {
                    if (!fires(rule)) {
                        continue;
                    }
                    EventId requestEvent = observed;
                    EventId matched = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, wallNow(), rule.id(), request, "scope",
                            Optional.of(flaw == Flaw.MATCHED_WITHOUT_CAUSE_ORDER ? eventId(seq + 100) : requestEvent), stamp(rule.id()))));
                    if (applied == null && executes(rule) && has(ObservationCapabilities.FAULT_APPLIED)) {
                        applied = rule;
                        synchronized (lock) {
                            lastProduce = rule.action() instanceof RuleAction.ReturnError e
                                    ? ObservationTraffic.ProduceResult.error(e.error().value())
                                    : ObservationTraffic.ProduceResult.disconnected();
                        }
                        last = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                                eventId(seq), seq, wallNow(), rule.id(), request, rule.phase(),
                                rule.action().getClass().getSimpleName(), Optional.of(matched), stamp(rule.id()))));
                    } else if (rule.action() instanceof RuleAction.ApplyMutation trigger
                            && trigger.mutation() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader move
                            && has(ObservationCapabilities.FAULT_APPLIED)) {
                        // A trigger: the request is handled natively, the move completes, and its completion is the barrier.
                        if (triggerFlaw != TriggerFlaw.NEVER_MOVES) {
                            synchronized (lock) {
                                leaders.put(move.partition(), move.newLeader().value());
                            }
                        }
                        if (triggerFlaw == TriggerFlaw.CONNECTION_LOST_AFTER_THE_MOVE) {
                            synchronized (lock) {
                                lastProduce = ObservationTraffic.ProduceResult.disconnected();
                            }
                        }
                        Runnable barrier = () -> record(seq -> new ScenarioEvent.FaultApplied(
                                eventId(seq), seq, wallNow(), rule.id(), request, rule.phase(),
                                rule.action().getClass().getSimpleName(), Optional.of(matched), stamp(rule.id())));
                        if (triggerFlaw == TriggerFlaw.BARRIER_AFTER_THE_RESPONSE) {
                            afterResponse = barrier;
                        } else if (triggerFlaw != TriggerFlaw.NO_BARRIER) {
                            barrier.run();
                        }
                    }
                }
            }
            if (last == null) {
                return;
            }
            EventId cause = last;
            if (applied != null && losesTheConnection(applied.action())) {
                if (has(ObservationCapabilities.CONNECTION_CLOSED) && flaw != Flaw.CLOSE_BEFORE_REQUEST) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, wallNow(), ConnectionCloseReason.FAULT, Optional.of(request),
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
                        eventId(seq), seq, wallNow(), request, error,
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_BYTES)
                                ? java.util.OptionalInt.of(flaw == Flaw.BYTES_RESPONSE_ZERO ? 0 : 60)
                                : java.util.OptionalInt.empty(),
                        named(ObservationCapabilities.RESPONSE_CONNECTION,
                                flaw == Flaw.RESPONSE_ON_OTHER_CONNECTION ? connection + 1000 : connection),
                        Optional.of(cause)));
            }
            if (afterResponse != null) {
                afterResponse.run();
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
                            eventId(seq), seq, wallNow(), ConnectionCloseReason.PEER, Optional.empty(),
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
                    eventId(seq), seq, wallNow(), request, KafkaApiKey.of(1), (short) 12, 0, List.of(), false,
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
                        eventId(seq), seq, wallNow(), request, Optional.empty(),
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

        /** What the ordinary Produce of this double carries: acks all and one uncompressed batch, behind each capability. */
        private RequestDetails ordinaryProduceDetails() {
            return new RequestDetails(
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    has(ObservationCapabilities.PRODUCE_COMPRESSION)
                            ? Optional.of(new ProduceCompression(
                                    List.of(new ProduceCompression.BatchCodec(
                                            ObservationTraffic.DETAIL_PARTITION, ProduceCompression.NONE)), false))
                            : Optional.empty(),
                    Optional.empty());
        }

        /** A static member's JoinGroup without an id, the JoinGroup that carries the assigned id, then Sync and Heartbeat. */
        void handleGroupMember(String group, String instance) {
            // The member looks its coordinator up first, as a consumer does, and asks for its committed offsets.
            observeWithDetails(KafkaApiKey.of(10), (short) 4, !has(ObservationCapabilities.COORDINATOR_KEYS)
                    ? RequestDetails.NONE
                    : RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(
                            java.util.OptionalInt.of(CoordinatorKeys.GROUP), List.of(group), false)));
            observeWithDetails(KafkaApiKey.of(9), (short) 8, has(ObservationCapabilities.GROUPS)
                    ? RequestDetails.ofGroups(new RequestGroups(List.of(group), false))
                    : RequestDetails.NONE);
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
            answered(KafkaApiKey.of(9), (short) 9, committed,
                    has(ObservationCapabilities.GROUPS)
                            ? RequestDetails.ofGroups(new RequestGroups(List.of(group), false))
                            : RequestDetails.NONE);
        }

        /**
         * A request written by hand and the answer the cluster gives it. The answer is returned as an independent reader of the
         * frame would read it; what is recorded is that, with the deliberate flaw of the double, if it has one.
         */
        ResponseErrors handleHandRequest(ObservationTraffic.HandRequest hand) {
            KafkaErrorCode none = KafkaErrorCode.of(0);
            KafkaErrorCode missing = KafkaErrorCode.of(3);
            PartitionReference absent = new PartitionReference(new TopicReference.Resolved("missing-topic"), 0);
            ResponseErrors truth;
            short version;
            switch (hand) {
                case SASL_HANDSHAKE_UNSUPPORTED_MECHANISM:
                    truth = new ResponseErrors(Optional.of(KafkaErrorCode.of(33)), List.of(), false);
                    version = 1;
                    break;
                case SASL_HANDSHAKE_SUPPORTED_MECHANISM:
                    truth = new ResponseErrors(Optional.of(none), List.of(), false);
                    version = 1;
                    break;
                case PUSH_TELEMETRY_UNKNOWN_SUBSCRIPTION:
                    truth = new ResponseErrors(Optional.of(KafkaErrorCode.of(117)), List.of(), false);
                    version = 0;
                    break;
                case DESCRIBE_CONFIGS_PRESENT_AND_MISSING_TOPIC:
                    truth = new ResponseErrors(Optional.empty(), List.of(
                            new ResponseErrors.EntityError(new ResponseErrors.Entity.ConfigResource(2, "contract-topic"), none),
                            new ResponseErrors.EntityError(new ResponseErrors.Entity.ConfigResource(2, "missing-topic"), missing)), false);
                    version = 4;
                    break;
                case OFFSET_FOR_LEADER_EPOCH_PRESENT_AND_MISSING_TOPIC:
                    truth = new ResponseErrors(Optional.empty(), List.of(
                            new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), none),
                            new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(absent), missing)), false);
                    version = 4;
                    break;
                default:
                    throw new IllegalArgumentException("unknown hand-written request " + hand);
            }
            Optional<KafkaErrorCode> top = truth.topLevel();
            List<ResponseErrors.EntityError> entities = truth.entities();
            boolean sasl = hand.api() == 17;
            if (flaw == Flaw.ERRORS_HAND_TOP_LEVEL_DROPPED && (sasl || hand.api() == 72)) {
                top = Optional.empty();
            }
            if (flaw == Flaw.ERRORS_SASL_ANSWER_NONE && hand == ObservationTraffic.HandRequest.SASL_HANDSHAKE_UNSUPPORTED_MECHANISM) {
                top = Optional.of(none);
            }
            if (flaw == Flaw.ERRORS_HAND_TOP_LEVEL_INVENTED && (hand.api() == 32 || hand.api() == 23)) {
                top = Optional.of(none);
            }
            if (flaw == Flaw.ERRORS_RESOURCE_IDENTITY_LOST && hand.api() == 32) {
                entities = entities.stream()
                        .map(e -> new ResponseErrors.EntityError(
                                new ResponseErrors.Entity.ConfigResource(2, "contract-topic"), e.error()))
                        .toList();
            }
            if (flaw == Flaw.ERRORS_EPOCH_PARTITION_CODE_NONE && hand.api() == 23) {
                entities = entities.stream().map(e -> new ResponseErrors.EntityError(e.entity(), none)).toList();
            }
            boolean wrongRequest = flaw == Flaw.ERRORS_SASL_WRONG_REQUEST
                    && hand == ObservationTraffic.HandRequest.SASL_HANDSHAKE_UNSUPPORTED_MECHANISM;
            answered(KafkaApiKey.of(hand.api()), version, new ResponseErrors(top, entities, false), wrongRequest, RequestDetails.NONE);
            return truth;
        }

        /** A request of some other API and the response written for it, with the errors that response reported. */
        private void answered(KafkaApiKey api, short version, ResponseErrors errors) {
            answered(api, version, errors, false, RequestDetails.NONE);
        }

        /** As above, for a request that carried {@code details}. */
        private void answered(KafkaApiKey api, short version, ResponseErrors errors, RequestDetails details) {
            answered(api, version, errors, false, details);
        }

        /** As above; {@code responseToAnother} writes the response against a request that is not the one that was asked. */
        private void answered(
                KafkaApiKey api, short version, ResponseErrors errors, boolean responseToAnother, RequestDetails details) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            RequestId respondedTo = responseToAnother ? new RequestId("req-" + (requestNumber + 1000)) : request;
            if (!has(ObservationCapabilities.REQUEST_OBSERVED)) {
                return;
            }
            EventId observed = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                    eventId(seq), seq, wallNow(), request, api, version, 0, List.of(), false, Optional.empty(),
                    Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false, Optional.empty(), details,
                    Optional.empty())));
            if (has(ObservationCapabilities.RESPONSE_WRITTEN)) {
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, wallNow(), respondedTo, Optional.empty(),
                        has(ObservationCapabilities.RESPONSE_ERRORS) ? Optional.of(errors) : Optional.empty(),
                        Optional.of(observed)));
            }
        }

        /**
         * A request written by hand for its details. What the double reports is what the request carried
         * ({@link ObservationTraffic.DetailRequest#carries()}), bounded as the contract says, behind the capability of each
         * detail and with the deliberate flaw of the double, if it has one.
         */
        void handleDetailRequest(ObservationTraffic.DetailRequest request) {
            observeWithDetails(KafkaApiKey.of(request.api()), (short) request.version(), reportedDetails(request));
        }

        private void observeWithDetails(KafkaApiKey api, short version, RequestDetails details) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            if (has(ObservationCapabilities.REQUEST_OBSERVED)) {
                record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, wallNow(), request, api, version, 0, List.of(), false, Optional.empty(),
                        Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false, Optional.empty(), details,
                        Optional.empty()));
            }
        }

        /** The details this double reports for {@code request}: the truth, bounded and gated, then the flaw. */
        private RequestDetails reportedDetails(ObservationTraffic.DetailRequest request) {
            RequestDetails truth = request.carries();
            int bound = flaw == Flaw.DETAILS_UNBOUNDED ? Integer.MAX_VALUE : RequestDetails.MAX_LIST_ENTRIES;
            boolean marks = flaw != Flaw.DETAILS_CUT_UNMARKED;
            RequestDetails out = RequestDetails.NONE;
            if (has(ObservationCapabilities.COORDINATOR_KEYS) && truth.coordinatorKeys().isPresent()) {
                CoordinatorKeys keys = truth.coordinatorKeys().get();
                List<String> kept = keys.keys();
                if (flaw == Flaw.DETAILS_KEYS_FIRST_ONLY) {
                    kept = kept.subList(0, 1);
                }
                if (flaw == Flaw.DETAILS_KEYS_SORTED) {
                    kept = kept.stream().sorted().toList();
                }
                boolean cut = kept.size() > bound;
                kept = cut ? kept.subList(0, bound) : kept;
                java.util.OptionalInt type = flaw == Flaw.DETAILS_KEY_TYPE_DEFAULTED
                        ? java.util.OptionalInt.of(CoordinatorKeys.GROUP)
                        : keys.keyType();
                out = out.withCoordinatorKeys(new CoordinatorKeys(type, kept, cut && marks));
            }
            if (has(ObservationCapabilities.GROUPS) && truth.groups().isPresent()
                    && !(flaw == Flaw.DETAILS_LEAVE_GROUP_V3_NO_GROUP && request == ObservationTraffic.DetailRequest.LEAVE_GROUP_V3)) {
                List<String> groups = truth.groups().get().groups();
                if (flaw == Flaw.DETAILS_GROUPS_FIRST_ONLY) {
                    groups = groups.subList(0, 1);
                }
                boolean cut = groups.size() > bound;
                out = out.withGroups(new RequestGroups(cut ? groups.subList(0, bound) : groups, cut && marks));
            }
            if (has(ObservationCapabilities.TOPICS) && truth.topics().isPresent()) {
                RequestTopics topics = truth.topics().get();
                List<RequestTopics.Target> targets = topics.targets();
                if (flaw == Flaw.DETAILS_PARTITIONS_DROPPED) {
                    targets = targets.stream().map(t -> new RequestTopics.Target(t.topic(), java.util.OptionalInt.empty())).toList();
                }
                boolean cut = targets.size() > bound;
                out = out.withTopics(new RequestTopics(
                        topics.allTopics() && flaw != Flaw.DETAILS_ALL_TOPICS_AS_NONE,
                        cut ? targets.subList(0, bound) : targets, cut && marks));
            }
            if (has(ObservationCapabilities.PRODUCE_COMPRESSION) && truth.produceCompression().isPresent()) {
                List<ProduceCompression.BatchCodec> batches = truth.produceCompression().get().batches();
                if (flaw == Flaw.DETAILS_COMPRESSION_FIRST_BATCH_ONLY) {
                    batches = batches.subList(0, 1);
                }
                if (flaw == Flaw.DETAILS_COMPRESSION_ALWAYS_NONE) {
                    batches = batches.stream()
                            .map(b -> new ProduceCompression.BatchCodec(b.partition(), ProduceCompression.NONE)).toList();
                }
                out = new RequestDetails(out.coordinatorKeys(), out.groups(), out.topics(),
                        Optional.of(new ProduceCompression(batches, false)), out.endTxnCommit());
            }
            if (has(ObservationCapabilities.END_TXN_COMMIT) && truth.endTxnCommit().isPresent()
                    && !(flaw == Flaw.DETAILS_END_TXN_ABORT_ABSENT && !truth.endTxnCommit().get())) {
                out = new RequestDetails(out.coordinatorKeys(), out.groups(), out.topics(),
                        out.produceCompression(),
                        Optional.of(flaw == Flaw.DETAILS_END_TXN_ALWAYS_COMMIT || truth.endTxnCommit().get()));
            }
            if (flaw == Flaw.DETAILS_ON_EVERY_REQUEST) {
                if (has(ObservationCapabilities.GROUPS) && out.groups().isEmpty()) {
                    out = out.withGroups(new RequestGroups(List.of("detail-group-a"), false));
                }
                if (has(ObservationCapabilities.END_TXN_COMMIT) && out.endTxnCommit().isEmpty()) {
                    out = new RequestDetails(out.coordinatorKeys(), out.groups(), out.topics(),
                            out.produceCompression(), Optional.of(false));
                }
            }
            return out;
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
                        eventId(seq), seq, wallNow(), request, api, version, 0, List.of(), false, Optional.empty(),
                        has(ObservationCapabilities.FETCH_SESSION) ? fetchSession : Optional.empty(),
                        has(ObservationCapabilities.GROUP_MEMBER) ? groupMember : Optional.empty(),
                        Optional.empty()));
            }
        }

        /** The client closes a connection with no fault involved. */
        void closeClientConnection() {
            if (has(ObservationCapabilities.CONNECTION_CLOSED)) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, wallNow(), ConnectionCloseReason.PEER, Optional.empty(), Optional.empty()));
            }
        }

        private BackendError.CapabilityMissing missing(CapabilityId capability) {
            return new BackendError.CapabilityMissing(Set.of(capability), "observing double does not support " + capability);
        }
    }
}
