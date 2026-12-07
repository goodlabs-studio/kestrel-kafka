// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * Something a backend observed (ADR-0006). Identity is split across three ids because they
 * answer different questions:
 *
 * <ul>
 *   <li>{@code eventId}: this observation.
 *   <li>{@code ruleId}: the installed rule the event concerns, where there is one. One rule
 *       may match many requests.
 *   <li>{@code requestId}: the individual Kafka request, where there is one. {@link RuleArmed}
 *       happens before any request exists, so it has none.
 * </ul>
 *
 * <p><b>Ordering.</b> {@code sequence} is assigned by the backend per session, at the single
 * point where the event is recorded. It starts at 1, is gap-free, and records the order in
 * which observations were <em>recorded</em>. It is not processing order and implies no
 * causality: two independent requests can execute concurrently while their observations
 * receive consecutive sequence numbers. Causality is expressed only by {@code causedBy} and by
 * the per-request order {@code RequestObserved} &rarr; {@code RuleMatched} &rarr;
 * {@code FaultApplied} &rarr; {@code ResponseWritten} or {@code ConnectionClosed}. A cause is
 * always recorded before its effect, so it always has the lower sequence.
 *
 * <p><b>Causes are part of the type.</b> {@link RuleArmed} and {@link RequestObserved} start a
 * chain and have no cause. {@link RuleMatched}, {@link FaultApplied} and {@link ResponseWritten}
 * always name theirs, so a backend cannot record one without the event that explains it; only
 * {@link ConnectionClosed} may or may not have one. The constructors check that a cause is
 * named, not which type it is; that is the backend contract suite's job.
 *
 * <p>A backend records an event only if it can substantiate it, and advertises the matching
 * {@code observation.event.<type>} capability. See
 * {@link studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities}.
 */
public sealed interface ScenarioEvent {

    EventId eventId();

    /** Position in the session's event stream, from 1. Zero is never a recorded position. */
    long sequence();

    Instant timestamp();

    /** The observation that caused this one, if any. A cause is always delivered first. */
    Optional<EventId> causedBy();

    /**
     * A rule was installed and acknowledged by the backend. Rule-level: no request.
     *
     * <p>{@code arming} is the generation of this arming of the rule id (1 for the first, then increasing; ADR-0015
     * section 3a), from a backend that advertises {@code observation.field.rule.arming}. Every rule-bound event of the same
     * arming ({@link RuleMatched}, {@link FaultApplied}, {@link RequestHoldResolved}, {@link ResponseWithheld}) carries
     * the same number, so a rule id that is disarmed and armed again can never have one arming's event taken for the next
     * one's. Absent means "not reported", never a default.
     */
    record RuleArmed(
            EventId eventId, long sequence, Instant timestamp, RuleId ruleId, Optional<EventId> causedBy, OptionalLong arming)
            implements ScenarioEvent {
        public RuleArmed(EventId eventId, long sequence, Instant timestamp, RuleId ruleId, Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, ruleId, causedBy, OptionalLong.empty());
        }

        public RuleArmed {
            Objects.requireNonNull(arming, "arming");
            if (arming.isPresent() && arming.getAsLong() < 1) {
                throw new IllegalArgumentException("an arming is a positive generation: " + arming.getAsLong());
            }
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireNoCause(causedBy, "RuleArmed");
            Objects.requireNonNull(ruleId, "ruleId");
        }
    }

    /**
     * A request reached the backend's request-processing entry point and was given its
     * identity. It says nothing about whether the request was processed, and it does not say
     * which rules matched: that is {@link RuleMatched}.
     *
     * <p>{@code partitionsTruncated} is true when the backend cut {@code partitions} to keep the
     * event within its size bound (ADR-0006); the list is then a prefix of what the request
     * addressed.
     *
     * <p>{@code producer} is the identity the request carried (see {@link ProducerIdentity}). It
     * is present only for a request that has one and only from a backend that advertises
     * {@code observation.field.request-observed.producer-identity}; absent means "not reported",
     * never an identity of zeros. {@code fetchSession} and {@code groupMember} follow the same rule
     * for a Fetch and for a group request, under their own capabilities
     * ({@code observation.field.request-observed.fetch-session} and {@code ...group-member}).
     * {@code requestBytes} is the size of the request frame without its 4-byte length prefix, from a
     * backend that advertises {@code observation.field.request-observed.bytes}; it is read from the
     * wire, and absent means "not reported", never 0.
     *
     * <p>{@code produceAcks} is the acknowledgment mode ({@code -1} all in-sync replicas, {@code 0} none, {@code 1} the
     * leader) that a Produce request carried, decoded from the request the backend received and never inferred from client
     * configuration, from a backend that advertises {@code observation.field.request-observed.produce-acks}. It is present only
     * for a Produce; absent means "not observed", never {@code 0} (which is the real value of {@code acks=0}).
     *
     * <p>{@code responseAttributionUnknown} is true when the backend could not tie any response or
     * close on the wire to this request (several connections held it identically and the backend
     * tolerated that for a request nothing can target). Its response is then neither recorded nor known
     * to be missing, so a trace must not read the absence of a {@link ResponseWritten} for it as proof
     * that there was none. It is false for every attributed request.
     *
     * <p>{@code connection} is the connection the request arrived on, from a backend that advertises
     * {@code observation.field.request-observed.connection}. The binding exists only when exactly one
     * candidate connection held the request, and is then immutable: no later event changes it. A
     * request marked {@code responseAttributionUnknown} has none, and so does one from a backend that
     * cannot say; absent means "not reported", never a default.
     *
     * <p>{@code details} are the typed details its API and version carry beyond the above (the coordinator keys of a
     * FindCoordinator, the groups of an OffsetFetch or LeaveGroup, the topics of a Metadata or ListOffsets, the
     * compression of a Produce, the commit flag of an EndTxn), each under its own capability
     * ({@link RequestDetails}); {@link RequestDetails#NONE} is "nothing reported", never a request without details.
     */
    record RequestObserved(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RequestId requestId,
            KafkaApiKey api,
            short version,
            int broker,
            List<PartitionReference> partitions,
            boolean partitionsTruncated,
            Optional<ProducerIdentity> producer,
            Optional<FetchSession> fetchSession,
            Optional<GroupMember> groupMember,
            OptionalInt requestBytes,
            boolean responseAttributionUnknown,
            Optional<ConnectionId> connection,
            OptionalInt produceAcks,
            RequestDetails details,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public RequestObserved {
            Objects.requireNonNull(details, "details");
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireNoCause(causedBy, "RequestObserved");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(api, "api");
            Objects.requireNonNull(producer, "producer");
            Objects.requireNonNull(fetchSession, "fetchSession");
            Objects.requireNonNull(groupMember, "groupMember");
            Objects.requireNonNull(requestBytes, "requestBytes");
            Objects.requireNonNull(connection, "connection");
            Objects.requireNonNull(produceAcks, "produceAcks");
            if (produceAcks.isPresent()) {
                if (api.value() != 0) {
                    throw new IllegalArgumentException("produceAcks belongs to a Produce request, not API " + api.value());
                }
                if (produceAcks.getAsInt() < Short.MIN_VALUE || produceAcks.getAsInt() > Short.MAX_VALUE) {
                    throw new IllegalArgumentException("produceAcks is a 16-bit value: " + produceAcks.getAsInt());
                }
            }
            if (requestBytes.isPresent() && requestBytes.getAsInt() < 0) {
                throw new IllegalArgumentException("requestBytes must not be negative: " + requestBytes.getAsInt());
            }
            if (connection.isPresent() && responseAttributionUnknown) {
                // A binding exists only when exactly one connection held the request (#120): a request
                // several connections held identically has none, and says so with this marker.
                throw new IllegalArgumentException("a request marked responseAttributionUnknown has no connection binding");
            }
            partitions = List.copyOf(partitions);
        }

        /** A request that reports neither an acknowledgment mode nor request details: the shape of every event before either existed. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                OptionalInt requestBytes,
                boolean responseAttributionUnknown,
                Optional<ConnectionId> connection,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, requestBytes, responseAttributionUnknown, connection,
                    OptionalInt.empty(), RequestDetails.NONE, causedBy);
        }

        /** A request that reports an acknowledgment mode but no other request details. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                OptionalInt requestBytes,
                boolean responseAttributionUnknown,
                Optional<ConnectionId> connection,
                OptionalInt produceAcks,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, requestBytes, responseAttributionUnknown, connection,
                    produceAcks, RequestDetails.NONE, causedBy);
        }

        /** A request that reports request details but no acknowledgment mode. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                OptionalInt requestBytes,
                boolean responseAttributionUnknown,
                Optional<ConnectionId> connection,
                RequestDetails details,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, requestBytes, responseAttributionUnknown, connection,
                    OptionalInt.empty(), details, causedBy);
        }

        /** A request that names no connection: the shape every backend without connection identity reports. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                OptionalInt requestBytes,
                boolean responseAttributionUnknown,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, requestBytes, responseAttributionUnknown, Optional.empty(),
                    causedBy);
        }

        /** A request whose responses and closes were attributed to it, which is every request but a tolerated ambiguity. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                OptionalInt requestBytes,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, requestBytes, false, causedBy);
        }

        /** A request observed with typed identity fields but no byte count. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<ProducerIdentity> producer,
                Optional<FetchSession> fetchSession,
                Optional<GroupMember> groupMember,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    producer, fetchSession, groupMember, OptionalInt.empty(), false, causedBy);
        }

        /** A request observed without any typed identity field, which is what most backends report. */
        public RequestObserved(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                KafkaApiKey api,
                short version,
                int broker,
                List<PartitionReference> partitions,
                boolean partitionsTruncated,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, api, version, broker, partitions, partitionsTruncated,
                    Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, causedBy);
        }

        /**
         * The partitions the request addressed, <em>only if</em> the list is complete. A
         * truncated observation holds a prefix, so it cannot support a conclusion about the whole
         * set (for example "the request did not touch partition 7"); this returns empty then,
         * and an assertion that needs full coverage must treat empty as "cannot decide", not as
         * "none". Use {@link #partitions()} only for what is known to have been addressed.
         */
        public java.util.Optional<List<PartitionReference>> completePartitions() {
            return partitionsTruncated ? java.util.Optional.empty() : java.util.Optional.of(partitions);
        }
    }

    /**
     * A rule's count reached its Nth occurrence for one scope key (ADR-0005). The trigger
     * fired; the rule's action, if it has one, is about to execute. A rule that matches for
     * several partitions, or a request matching several rules, produces several of these, each
     * caused by the same {@link RequestObserved}.
     */
    record RuleMatched(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RuleId ruleId,
            RequestId requestId,
            String scopeKey,
            Optional<EventId> causedBy,
            OptionalLong arming)
            implements ScenarioEvent {
        public RuleMatched(
                EventId eventId, long sequence, Instant timestamp, RuleId ruleId, RequestId requestId, String scopeKey,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, ruleId, requestId, scopeKey, causedBy, OptionalLong.empty());
        }

        public RuleMatched {
            Objects.requireNonNull(arming, "arming");
            if (arming.isPresent() && arming.getAsLong() < 1) {
                throw new IllegalArgumentException("an arming is a positive generation: " + arming.getAsLong());
            }
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "RuleMatched", "RequestObserved");
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(scopeKey, "scopeKey");
        }
    }

    /**
     * A rule's action <em>actually executed</em> at {@code phase}. A matched rule whose action
     * could not be executed produces no such event, and neither does an observation-only rule.
     */
    record FaultApplied(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RuleId ruleId,
            RequestId requestId,
            RequestPhase phase,
            String actionKind,
            Optional<EventId> causedBy,
            OptionalLong arming,
            Optional<Mechanism> mechanism,
            Optional<ErrorOrigin> errorOrigin)
            implements ScenarioEvent {
        /** ADR-0006 section 5: actual mechanism, not an inference from actionKind. */
        public enum Mechanism { RESPONSE_INJECTION, TRANSPORT_INTERFERENCE, REQUEST_SCHEDULING, BROKER_STATE_MUTATION }
        /** Only for a reported response injection, and only when substantiated. */
        public enum ErrorOrigin { SYNTHETIC, BROKER }

        /** Existing producers continue to report both fields absent until their contracts are implemented. */
        public FaultApplied(EventId eventId, long sequence, Instant timestamp, RuleId ruleId, RequestId requestId,
                RequestPhase phase, String actionKind, Optional<EventId> causedBy, OptionalLong arming) {
            this(eventId, sequence, timestamp, ruleId, requestId, phase, actionKind, causedBy, arming,
                    Optional.empty(), Optional.empty());
        }

        public FaultApplied(
                EventId eventId, long sequence, Instant timestamp, RuleId ruleId, RequestId requestId, RequestPhase phase,
                String actionKind, Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, ruleId, requestId, phase, actionKind, causedBy, OptionalLong.empty());
        }

        public FaultApplied {
            Objects.requireNonNull(mechanism, "mechanism");
            Objects.requireNonNull(errorOrigin, "errorOrigin");
            if (errorOrigin.isPresent() && !mechanism.equals(Optional.of(Mechanism.RESPONSE_INJECTION))) {
                throw new IllegalArgumentException("error origin requires a reported response injection");
            }
            Objects.requireNonNull(arming, "arming");
            if (arming.isPresent() && arming.getAsLong() < 1) {
                throw new IllegalArgumentException("an arming is a positive generation: " + arming.getAsLong());
            }
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "FaultApplied", "RuleMatched");
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(phase, "phase");
            Objects.requireNonNull(actionKind, "actionKind");
        }
    }

    /**
     * A complete Kafka response frame was successfully written to the backend's transport
     * abstraction. A partial write, or a response merely queued, does not qualify, and it does
     * not mean the client received the response. (Renames {@code ResponseDelivered}.)
     *
     * <p>{@code error} is optional: a response can carry different errors for different
     * partitions, and not every backend can parse responses.
     *
     * <p>{@code errors} is what the response frame itself reported, top level and per entity (see
     * {@link ResponseErrors}), from a backend that advertises
     * {@code observation.field.response-written.errors}; absent means "not reported".
     *
     * <p>{@code bytes} is the size of the response frame written, without its 4-byte length prefix,
     * from a backend that advertises {@code observation.field.response-written.bytes}. It is the size
     * of what was handed to the transport, which is not proof the client received it: whether it did
     * is what the transport events say. Absent means "not reported", never 0.
     *
     * <p>{@code connection} is the connection the frame was written to, from a backend that advertises
     * {@code observation.field.response-written.connection}. It is the connection of the request's
     * binding, never another one, and absent for a request that had no binding.
     */
    record ResponseWritten(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RequestId requestId,
            Optional<KafkaErrorCode> error,
            Optional<ResponseErrors> errors,
            OptionalInt bytes,
            Optional<ConnectionId> connection,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ResponseWritten {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "ResponseWritten", "RequestObserved or FaultApplied");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(error, "error");
            Objects.requireNonNull(errors, "errors");
            Objects.requireNonNull(bytes, "bytes");
            Objects.requireNonNull(connection, "connection");
            if (bytes.isPresent() && bytes.getAsInt() < 0) {
                throw new IllegalArgumentException("bytes must not be negative: " + bytes.getAsInt());
            }
        }

        /** A response written without a connection, which is what a backend without connection identity reports. */
        public ResponseWritten(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                Optional<KafkaErrorCode> error,
                Optional<ResponseErrors> errors,
                OptionalInt bytes,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, error, errors, bytes, Optional.empty(), causedBy);
        }

        /** A response written with error detail but no byte count. */
        public ResponseWritten(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                Optional<KafkaErrorCode> error,
                Optional<ResponseErrors> errors,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, error, errors, OptionalInt.empty(), causedBy);
        }

        /** A response written without any typed error detail, which is what most backends report. */
        public ResponseWritten(
                EventId eventId,
                long sequence,
                Instant timestamp,
                RequestId requestId,
                Optional<KafkaErrorCode> error,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, requestId, error, Optional.empty(), OptionalInt.empty(), causedBy);
        }
    }

    /**
     * A broker that was not the controller executed a controller request by delegating it to the controller. {@code requestId} is the
     * request the client made, to the broker {@code fromBroker}; {@code toBroker} is the controller that executed it. The event is
     * caused by that request's {@code RequestObserved}, and recorded only for a delegation that ran: it says nothing of a broker-to-broker
     * protocol exchange, and the backend's own copy of the request is never a request of the system under test.
     */
    record ControllerRequestDelegated(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RequestId requestId,
            int apiKey,
            int fromBroker,
            int toBroker,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ControllerRequestDelegated {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "ControllerRequestDelegated", "RequestObserved");
            Objects.requireNonNull(requestId, "requestId");
        }
    }

    /**
     * The broker the cluster natively treats as its controller changed because the controller was removed: {@code fromBroker} left and
     * {@code toBroker}, the lowest surviving id, took its place. It is a deterministic selection, never an election: nothing else moved.
     * It has no cause event (the removal is a mutation; the {@code ConnectionClosed(BROKER_REMOVED)} events of the broker that left are
     * its other record). A controller chosen by {@code set-controller} is not recorded.
     */
    record ControllerMoved(
            EventId eventId,
            long sequence,
            Instant timestamp,
            int fromBroker,
            int toBroker,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ControllerMoved {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            if (fromBroker < 0 || toBroker < 0 || fromBroker == toBroker) {
                throw new IllegalArgumentException("a controller moves from one broker to another: " + fromBroker + " to " + toBroker);
            }
        }
    }

    /**
     * A response snapshot was acquired on purpose: the backend put the request to its own cluster at the moment a caller chose and kept
     * the answer under {@code snapshot}, to be replayed later by a rule. It is the explicit form of a capture, so it is an event of
     * its own and never a side effect of arming. {@code apiKey} and {@code apiVersion} say what the snapshot answers.
     */
    record ResponseSnapshotAcquired(
            EventId eventId,
            long sequence,
            Instant timestamp,
            String snapshot,
            int apiKey,
            int apiVersion,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ResponseSnapshotAcquired {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(snapshot, "snapshot");
        }
    }

    /**
     * A connection rule held an accepted connection back: it is accepted and then silent (accept-then-silence). It is the effect of
     * the rule, so it is caused by the rule's {@code RuleArmed}; {@code connection} is the connection that was stalled, from a backend
     * that advertises {@code observation.field.connection-closed.connection}.
     */
    record ConnectionStalled(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RuleId ruleId,
            Optional<ConnectionId> connection,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ConnectionStalled {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(connection, "connection");
        }
    }

    /**
     * A connection closed. {@code requestId} is present when the close is tied to a specific request.
     *
     * <p>{@code connection} is the connection that closed, from a backend that advertises
     * {@code observation.field.connection-closed.connection}. Such a backend reports exactly one close
     * per connection, whatever the cause (the peer, a fault, a removed broker, shutdown), with its
     * {@code reason}.
     */
    record ConnectionClosed(
            EventId eventId,
            long sequence,
            Instant timestamp,
            ConnectionCloseReason reason,
            Optional<RequestId> requestId,
            Optional<ConnectionId> connection,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ConnectionClosed {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(connection, "connection");
        }

        /** A close that names no connection, which is what a backend without connection identity reports. */
        public ConnectionClosed(
                EventId eventId,
                long sequence,
                Instant timestamp,
                ConnectionCloseReason reason,
                Optional<RequestId> requestId,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, reason, requestId, Optional.empty(), causedBy);
        }
    }

    /**
     * A request held before it was applied reached its <em>single terminal resolution</em> (ADR-0015 section 3a, ADR-0006
     * amendment): {@link HoldState#RELEASED} (processing resumed, which is not the same as the request having taken
     * effect) or {@link HoldState#DISCARDED} (dropped without ever being processed, by the loss of the connection that
     * carried it or the close of the session). Caused by the {@code FaultApplied} that established the hold, for the
     * same request and rule. After a discard nothing the request would have caused follows, and the connection's close
     * does not name it. It is the positive evidence that a discarded request was never processed: a scenario that
     * relies on non-application waits for it. A hold exists only for a request bound to one connection, so it names it.
     */
    record RequestHoldResolved(
            EventId eventId,
            long sequence,
            Instant timestamp,
            HoldId holdId,
            RuleId ruleId,
            RequestId requestId,
            ConnectionId connection,
            HoldState state,
            HoldCause cause,
            Optional<EventId> causedBy,
            OptionalLong arming)
            implements ScenarioEvent {
        public RequestHoldResolved(
                EventId eventId, long sequence, Instant timestamp, HoldId holdId, RuleId ruleId, RequestId requestId,
                ConnectionId connection, HoldState state, HoldCause cause, Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, holdId, ruleId, requestId, connection, state, cause, causedBy,
                    OptionalLong.empty());
        }

        public RequestHoldResolved {
            Objects.requireNonNull(arming, "arming");
            if (arming.isPresent() && arming.getAsLong() < 1) {
                throw new IllegalArgumentException("an arming is a positive generation: " + arming.getAsLong());
            }
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "RequestHoldResolved", "FaultApplied");
            Objects.requireNonNull(holdId, "holdId");
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(connection, "connection");
            HoldOutcome.checkResolution(state, cause);
        }
    }

    /**
     * The backend has the genuine response of {@code requestId}, its content fixed and its effect already on state, and
     * will not write it yet (ADR-0015 sections 3 and 6). Positive evidence of suppression, so a live trace need not
     * infer it from an absent {@code ResponseWritten}. Caused by the {@code FaultApplied} of the same request and rule.
     */
    record ResponseWithheld(
            EventId eventId,
            long sequence,
            Instant timestamp,
            HoldId holdId,
            RuleId ruleId,
            RequestId requestId,
            Optional<EventId> causedBy,
            OptionalLong arming)
            implements ScenarioEvent {
        public ResponseWithheld(
                EventId eventId, long sequence, Instant timestamp, HoldId holdId, RuleId ruleId, RequestId requestId,
                Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, holdId, ruleId, requestId, causedBy, OptionalLong.empty());
        }

        public ResponseWithheld {
            Objects.requireNonNull(arming, "arming");
            if (arming.isPresent() && arming.getAsLong() < 1) {
                throw new IllegalArgumentException("an arming is a positive generation: " + arming.getAsLong());
            }
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "ResponseWithheld", "FaultApplied");
            Objects.requireNonNull(holdId, "holdId");
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(requestId, "requestId");
        }
    }

    /**
     * A withheld response reached its single terminal resolution: {@link HoldState#RELEASED} (it is about to be written;
     * a {@code ResponseWritten} follows) or {@link HoldState#DISCARDED} (dropped because the connection was lost or the
     * session closed; no {@code ResponseWritten} follows, and the effect of the request is never undone). Caused by its
     * {@code ResponseWithheld}.
     *
     * <p>{@code delivery} is present only for a response retained across the peer's close and released (capability
     * {@code observation.field.response-released.delivery}). That resolution is recorded when the write attempt has ended,
     * so it describes it; a {@code ResponseWritten} exists only for {@link ResponseDelivery.Outcome#WRITTEN}. Absent means
     * the response was not retained and nothing is claimed about its write.
     */
    record ResponseReleased(
            EventId eventId,
            long sequence,
            Instant timestamp,
            HoldId holdId,
            RequestId requestId,
            HoldState state,
            HoldCause cause,
            Optional<EventId> causedBy,
            Optional<ResponseDelivery> delivery)
            implements ScenarioEvent {
        public ResponseReleased(
                EventId eventId, long sequence, Instant timestamp, HoldId holdId, RequestId requestId, HoldState state,
                HoldCause cause, Optional<EventId> causedBy) {
            this(eventId, sequence, timestamp, holdId, requestId, state, cause, causedBy, Optional.empty());
        }

        public ResponseReleased {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            EventChecks.requireCause(causedBy, "ResponseReleased", "ResponseWithheld");
            Objects.requireNonNull(holdId, "holdId");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(delivery, "delivery");
            HoldOutcome.checkResolution(state, cause);
            if (delivery.isPresent() && state != HoldState.RELEASED) {
                throw new IllegalArgumentException("only a released response was written to: a discard has no delivery");
            }
        }
    }
}
