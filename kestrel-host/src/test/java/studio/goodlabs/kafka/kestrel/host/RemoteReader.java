// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * How a consumer reads what the host sends: the tiered rule for unknown received items (docs/design/java-remote-mapping.md
 * section 3, ADR-0017 section 3), written as the smallest reader that satisfies it. A consumer in another language writes
 * the same few rules against its own generated bindings (the Go suite does); this one is what the shared contract rows
 * C13, C14 and C17 are asserted against, on messages built to look like those of an older or a newer schema.
 *
 * <ul>
 *   <li>Tier 1, an event body this reader does not know: ignored, but <em>counted</em>, the cursor advances, and a claim
 *       that something never happened is undecided for anything it could satisfy.
 *   <li>Tier 2, a stream message, operation state, opening member, trace member, await result or error kind it does not
 *       know: <em>unrecognised</em>: a non-pass, a non-success, never ignored and never retried; the effect of a mutation
 *       is unknown.
 * </ul>
 */
final class RemoteReader {

    /** What a consumer concludes about a received item. */
    enum Reading {
        KNOWN,
        IGNORED_AND_COUNTED,
        UNRECOGNISED
    }

    private int unrecognisedEvents;
    private com.google.protobuf.ByteString cursor = com.google.protobuf.ByteString.EMPTY;

    /** Tier 1. */
    Reading event(RemoteProto.ObservedEvent event) {
        // The cursor advances for EVERY event, so ignoring one is not a gap.
        cursor = event.getCursor();
        if (event.getBodyCase() == RemoteProto.ObservedEvent.BodyCase.BODY_NOT_SET) {
            unrecognisedEvents++;
            return Reading.IGNORED_AND_COUNTED;
        }
        return Reading.KNOWN;
    }

    int unrecognisedEvents() {
        return unrecognisedEvents;
    }

    com.google.protobuf.ByteString cursor() {
        return cursor;
    }

    /** A claim that nothing matching happened is decidable only when no unrecognised event could have matched. */
    boolean neverIsDecidable() {
        return unrecognisedEvents == 0;
    }

    /** Tier 2: every message of a stream but an event ends or changes it, so an unknown one is never ignored. */
    Reading stream(RemoteProto.SubscribeResponse message) {
        switch (message.getMessageCase()) {
            case SUBSCRIBED:
            case COMPLETED:
            case LOST:
            case ENDED:
                return Reading.KNOWN;
            case EVENT:
                return event(message.getEvent());
            default:
                return Reading.UNRECOGNISED;
        }
    }

    /** Tier 2: only SUCCEEDED and a recognised member is a success. */
    boolean isSuccess(RemoteProto.Operation operation) {
        return operation.getState() == RemoteProto.OperationState.SUCCEEDED
                && operation.getResultCase() != RemoteProto.Operation.ResultCase.RESULT_NOT_SET;
    }

    /** Whether the effect of a mutation is unknown: anything that is not a definite success or a definite failure. */
    boolean effectUnknown(RemoteProto.Operation operation) {
        switch (operation.getState()) {
            case SUCCEEDED:
            case FAILED:
                return false;
            default:
                return true;
        }
    }

    /** Only an {@code opened} member is an open cluster; an unset or unknown member never is. */
    boolean isOpened(RemoteProto.CreateSessionResult result) {
        return result.getOpeningCase() == RemoteProto.CreateSessionResult.OpeningCase.OPENED;
    }

    /** Only a {@code complete} member is a complete trace. */
    boolean isCompleteTrace(RemoteProto.FinishSessionResult result) {
        return result.getTraceCase() == RemoteProto.FinishSessionResult.TraceCase.COMPLETE;
    }

    /** Only {@code matched} says the event happened. */
    boolean isMatch(RemoteProto.AwaitResponse response) {
        return response.getResultCase() == RemoteProto.AwaitResponse.ResultCase.MATCHED;
    }

    /** An error kind a reader does not know is a failure of unknown cause, never a pass. */
    boolean isKnownKind(RemoteProto.ErrorDetail detail) {
        return detail.getKind() != RemoteProto.ErrorKind.UNRECOGNIZED
                && detail.getKind() != RemoteProto.ErrorKind.ERROR_KIND_UNSPECIFIED;
    }

    // ---- state witnesses (B4b): tier 2 for the answer, the value and the guarantee ---------------------------

    /** What a consumer concludes about a witness it received. */
    enum WitnessReading {
        PRESENT,
        UNSUPPORTED,
        UNAVAILABLE,
        UNRECOGNISED
    }

    /**
     * Tier 2: only a recognised answer with what it needs is a reading. Present needs a value this reader knows; a
     * guarantee this reader does not know, or one above unordered with no frontier, makes the witness malformed.
     */
    WitnessReading witness(RemoteProto.StateWitness witness) {
        if (!knownGuarantee(witness.getGuarantee())) {
            return WitnessReading.UNRECOGNISED;
        }
        if (witness.getGuarantee() != RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED && !witness.hasFrontier()) {
            return WitnessReading.UNRECOGNISED;
        }
        switch (witness.getAnswerCase()) {
            case PRESENT:
                return witness.getPresent().getValueCase() == RemoteProto.StateValue.ValueCase.VALUE_NOT_SET
                        || !consistent(witness.getPresent())
                        ? WitnessReading.UNRECOGNISED
                        : WitnessReading.PRESENT;
            case UNSUPPORTED:
                return WitnessReading.UNSUPPORTED;
            case UNAVAILABLE:
                return WitnessReading.UNAVAILABLE;
            default:
                return WitnessReading.UNRECOGNISED;
        }
    }

    /**
     * Tier 2 for the group and topology values: a group that exists states its state, one that does not has nothing else; a topic
     * that exists has an id and partitions, one that does not has nothing else. A contradiction is never an empty group or topic.
     */
    private static boolean consistent(RemoteProto.StateValue value) {
        if (value.getValueCase() == RemoteProto.StateValue.ValueCase.GROUP_STATE) {
            RemoteProto.GroupStateValue group = value.getGroupState();
            return group.getExists()
                    ? group.hasState()
                    : !group.hasState() && !group.hasEpoch() && !group.hasProtocol() && group.getMembersCount() == 0;
        }
        if (value.getValueCase() == RemoteProto.StateValue.ValueCase.TRANSACTION_STATE) {
            RemoteProto.TransactionStateValue transaction = value.getTransactionState();
            return transaction.getExists()
                    ? transaction.hasState()
                    : !transaction.hasState() && !transaction.hasProducerId() && !transaction.hasProducerEpoch() && !transaction.hasTimeoutMs()
                            && !transaction.hasStartMs() && transaction.getPartitionsCount() == 0;
        }
        if (value.getValueCase() == RemoteProto.StateValue.ValueCase.TOPOLOGY) {
            for (RemoteProto.TopologyValue.Topic topic : value.getTopology().getTopicsList()) {
                boolean ok = topic.getExists()
                        ? topic.hasTopicId() && topic.getPartitionsCount() > 0
                        : !topic.hasTopicId() && !topic.hasReplicationFactor() && topic.getPartitionsCount() == 0;
                if (!ok) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean knownGuarantee(RemoteProto.StateGuarantee guarantee) {
        return guarantee != RemoteProto.StateGuarantee.UNRECOGNIZED
                && guarantee != RemoteProto.StateGuarantee.STATE_GUARANTEE_UNSPECIFIED;
    }

    // ---- faults (B5): tier 2 for a wait result, a fault state and a disarm report ---------------------------------

    /** What a consumer concludes about a wait on a fault. */
    enum FaultWaitReading {
        FIRED,
        TIMED_OUT,
        RELEASED,
        OBSERVATION_FAILED,
        UNRECOGNISED
    }

    /**
     * Tier 2: only a fired result that carries a fire (a match or an applied fault) is a fire. An unset or unknown member, a
     * fired result whose event this reader cannot read and a RuleArmed (which is not a fire) are unrecognised.
     */
    FaultWaitReading faultWait(RemoteProto.WaitFaultResponse response) {
        switch (response.getResultCase()) {
            case FIRED:
                RemoteProto.ObservedEvent.BodyCase body = response.getFired().getBodyCase();
                return body == RemoteProto.ObservedEvent.BodyCase.RULE_MATCHED || body == RemoteProto.ObservedEvent.BodyCase.FAULT_APPLIED
                        ? FaultWaitReading.FIRED
                        : FaultWaitReading.UNRECOGNISED;
            case TIMED_OUT:
                return FaultWaitReading.TIMED_OUT;
            case RELEASED:
                return FaultWaitReading.RELEASED;
            case OBSERVATION_FAILED:
                return FaultWaitReading.OBSERVATION_FAILED;
            default:
                return FaultWaitReading.UNRECOGNISED;
        }
    }

    /** What a consumer concludes from a wait on a connection rule: only a refused connection recorded is a refusal. */
    enum ConnectionWaitReading {
        REFUSED,
        STALLED,
        TIMED_OUT,
        RELEASED,
        OBSERVATION_FAILED,
        UNRECOGNISED
    }

    /**
     * A refused result is a refusal only when it carries a connection close whose reason is a known {@code REFUSED}; an unset
     * result, one of a newer schema, an event that is no close and a close for another reason are unrecognised, never a refusal.
     */
    ConnectionWaitReading connectionWait(RemoteProto.WaitConnectionRuleResponse response) {
        switch (response.getResultCase()) {
            case REFUSED:
                RemoteProto.ObservedEvent event = response.getRefused();
                return event.getBodyCase() == RemoteProto.ObservedEvent.BodyCase.CONNECTION_CLOSED
                                && event.getConnectionClosed().getReason() == RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED
                        ? ConnectionWaitReading.REFUSED
                        : ConnectionWaitReading.UNRECOGNISED;
            case STALLED:
                return response.getStalled().getBodyCase() == RemoteProto.ObservedEvent.BodyCase.CONNECTION_STALLED
                        ? ConnectionWaitReading.STALLED
                        : ConnectionWaitReading.UNRECOGNISED;
            case TIMED_OUT:
                return ConnectionWaitReading.TIMED_OUT;
            case RELEASED:
                return ConnectionWaitReading.RELEASED;
            case OBSERVATION_FAILED:
                return ConnectionWaitReading.OBSERVATION_FAILED;
            default:
                return ConnectionWaitReading.UNRECOGNISED;
        }
    }

    /** What a consumer concludes from the reason of a connection close. */
    enum CloseReading {
        FAULT,
        PEER,
        SHUTDOWN,
        BROKER_REMOVED,
        REFUSED,
        BROKER_UNAVAILABLE,
        BROKER_CRASHED,
        CONNECTIONS_CLOSED,
        UNRECOGNISED
    }

    /**
     * Tier 2: only a reason this reader knows is a reading. An unspecified one, and one of a newer schema (which protobuf
     * delivers as UNRECOGNIZED), is unrecognised, never a peer close, an outage or a crash: a consumer must not take a
     * cause it cannot name for one it can.
     */
    CloseReading closeReading(RemoteProto.ConnectionCloseReason reason) {
        switch (reason) {
            case CONNECTION_CLOSE_REASON_FAULT:
                return CloseReading.FAULT;
            case CONNECTION_CLOSE_REASON_PEER:
                return CloseReading.PEER;
            case CONNECTION_CLOSE_REASON_SHUTDOWN:
                return CloseReading.SHUTDOWN;
            case CONNECTION_CLOSE_REASON_BROKER_REMOVED:
                return CloseReading.BROKER_REMOVED;
            case CONNECTION_CLOSE_REASON_REFUSED:
                return CloseReading.REFUSED;
            case CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE:
                return CloseReading.BROKER_UNAVAILABLE;
            case CONNECTION_CLOSE_REASON_BROKER_CRASHED:
                return CloseReading.BROKER_CRASHED;
            case CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED:
                return CloseReading.CONNECTIONS_CLOSED;
            default:
                return CloseReading.UNRECOGNISED;
        }
    }

    enum KeyTypeReading {
        NOT_REPORTED,
        GROUP,
        TRANSACTION,
        SHARE,
        UNRECOGNISED
    }

    /**
     * How a coordinator key type is read: not set is no key type (version 0 has none), 0, 1 and 2 are what they name, and any
     * other number is a value of a newer schema that is kept as unrecognised and never read as a group.
     */
    KeyTypeReading keyType(RemoteProto.CoordinatorKeys keys) {
        if (!keys.hasKeyType()) {
            return KeyTypeReading.NOT_REPORTED;
        }
        switch (keys.getKeyType()) {
            case 0:
                return KeyTypeReading.GROUP;
            case 1:
                return KeyTypeReading.TRANSACTION;
            case 2:
                return KeyTypeReading.SHARE;
            default:
                return KeyTypeReading.UNRECOGNISED;
        }
    }

    /** A list of a request's details is whole only when it was not cut: a reader never concludes "not named" from a prefix. */
    boolean isWhole(boolean truncated) {
        return !truncated;
    }

    enum ConnectionRuleReading {
        ARMED,
        DISARMED,
        UNRECOGNISED
    }

    /** An unspecified or unknown state is never read as armed (nor as disarmed). */
    ConnectionRuleReading connectionRuleState(RemoteProto.ConnectionRuleStatus status) {
        switch (status.getState()) {
            case CONNECTION_RULE_STATE_ARMED:
                return ConnectionRuleReading.ARMED;
            case CONNECTION_RULE_STATE_DISARMED:
                return ConnectionRuleReading.DISARMED;
            default:
                return ConnectionRuleReading.UNRECOGNISED;
        }
    }

    /** Only a fire says the rule fired; a timeout, a release and a failed observation say nothing about absence. */
    boolean isFire(RemoteProto.WaitFaultResponse response) {
        return faultWait(response) == FaultWaitReading.FIRED;
    }

    /** What a consumer concludes about a fault's state. */
    enum FaultReading {
        ARMED,
        MATCHED,
        APPLIED,
        DISARMED,
        UNRECOGNISED
    }

    FaultReading faultState(RemoteProto.FaultStatus status) {
        switch (status.getState()) {
            case FAULT_STATE_ARMED:
                return FaultReading.ARMED;
            case FAULT_STATE_MATCHED:
                return FaultReading.MATCHED;
            case FAULT_STATE_APPLIED:
                return FaultReading.APPLIED;
            case FAULT_STATE_DISARMED:
                return FaultReading.DISARMED;
            default:
                return FaultReading.UNRECOGNISED;
        }
    }

    /**
     * A plain success that carries the report, with no residual. A residual, an unresolved or unknown state and a success
     * with no report are never a clean disarm: the operation state alone says only that the command ran.
     */
    boolean isCleanDisarm(RemoteProto.Operation operation) {
        return operation.getState() == RemoteProto.OperationState.SUCCEEDED
                && operation.getResultCase() == RemoteProto.Operation.ResultCase.DISARM_ALL_FAULTS
                && operation.getDisarmAllFaults().getResidualCount() == 0;
    }

    /** The frontier, or empty when it was not stated: never zero. */
    java.util.OptionalLong frontier(RemoteProto.StateWitness witness) {
        return witness.hasFrontier() ? java.util.OptionalLong.of(witness.getFrontier()) : java.util.OptionalLong.empty();
    }

    /** Whether the witness gives at least {@code required}; an unknown guarantee or a malformed witness never does. */
    boolean meets(RemoteProto.StateWitness witness, RemoteProto.StateGuarantee required) {
        if (witness(witness) == WitnessReading.UNRECOGNISED || !knownGuarantee(required)) {
            return false;
        }
        return witness.getGuaranteeValue() >= required.getNumber();
    }

    /** The committed offset of a partition, or empty when it has none (absent is not zero). */
    java.util.OptionalLong committedOffset(RemoteProto.StateWitness witness, String topic, int partition) {
        if (witness.getAnswerCase() != RemoteProto.StateWitness.AnswerCase.PRESENT) {
            return java.util.OptionalLong.empty();
        }
        for (RemoteProto.CommittedOffsetsValue.Entry entry : witness.getPresent().getCommittedOffsets().getOffsetsList()) {
            if (entry.getPartition().getTopic().equals(topic) && entry.getPartition().getPartition() == partition) {
                return java.util.OptionalLong.of(entry.getOffset());
            }
        }
        return java.util.OptionalLong.empty();
    }
    /** What a consumer concludes about a hold resolution. */
    enum HoldReading {
        RELEASED,
        DISCARDED,
        UNRECOGNISED
    }

    /**
     * Tier 2: only a state and a cause this reader knows, that agree (a release is requested, a discard is a lost
     * connection or a closed session), are a reading. An unset or newer value, a mismatch and a state that names no
     * connection where one is required are unrecognised, never a release.
     */
    HoldReading holdReading(RemoteProto.HoldState state, RemoteProto.HoldCause cause) {
        boolean knownCause = cause == RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED
                || cause == RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST
                || cause == RemoteProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED
                || cause == RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED;
        if (!knownCause) {
            return HoldReading.UNRECOGNISED;
        }
        boolean requested = cause == RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED;
        if (state == RemoteProto.HoldState.HOLD_STATE_RELEASED && requested) {
            return HoldReading.RELEASED;
        }
        if (state == RemoteProto.HoldState.HOLD_STATE_DISCARDED && !requested) {
            return HoldReading.DISCARDED;
        }
        return HoldReading.UNRECOGNISED;
    }

    /** What a consumer concludes about the delivery of a retained response that was released. */
    enum DeliveryReading {
        /** The backend's socket accepted every byte and no close of the peer was observed first. A hand-off, never receipt. */
        WRITTEN,
        /** No close of the peer was observed first and the write failed. */
        WRITE_FAILED,
        /** A close of the peer (a FIN or an RST) was observed before the write began: no delivery is claimed. */
        PEER_CLOSED,
        /** The response was not retained: nothing is claimed about its write. */
        NOT_RETAINED,
        UNRECOGNISED
    }

    /**
     * Tier 2: only an outcome this reader knows, whose attempt and peer close agree with it, is a reading. An unset or newer
     * value, a written outcome that names a peer close, a peer close that names none, a failed write without the class of its
     * error and an attempt that contradicts its outcome are unrecognised, never read as written.
     */
    DeliveryReading deliveryReading(boolean present, RemoteProto.ResponseDelivery delivery) {
        if (!present) {
            return DeliveryReading.NOT_RETAINED;
        }
        boolean knownAttempt = delivery.getAttempt() == RemoteProto.WriteAttempt.WRITE_ATTEMPT_NOT_ATTEMPTED
                || delivery.getAttempt() == RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED
                || delivery.getAttempt() == RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED;
        if (!knownAttempt) {
            return DeliveryReading.UNRECOGNISED;
        }
        boolean failed = delivery.getAttempt() == RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED;
        switch (delivery.getOutcome()) {
            case RESPONSE_DELIVERY_OUTCOME_WRITTEN:
                return !delivery.hasPeerClose() && delivery.getAttempt() == RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED
                                && !delivery.hasErrorClass()
                        ? DeliveryReading.WRITTEN : DeliveryReading.UNRECOGNISED;
            case RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED:
                return !delivery.hasPeerClose() && !delivery.getAttempt().equals(RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED)
                                && delivery.hasErrorClass() && !delivery.getErrorClass().isEmpty()
                        ? DeliveryReading.WRITE_FAILED : DeliveryReading.UNRECOGNISED;
            case RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED:
                boolean knownClose = delivery.hasPeerClose()
                        && (delivery.getPeerClose() == RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_FIN
                                || delivery.getPeerClose() == RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_RST
                                || delivery.getPeerClose() == RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_READ_ERROR);
                return knownClose && failed == delivery.hasErrorClass() ? DeliveryReading.PEER_CLOSED : DeliveryReading.UNRECOGNISED;
            default:
                return DeliveryReading.UNRECOGNISED;
        }
    }

    /** Whether a reader may say the backend claims the response was handed to its socket: only a consistent written outcome. */
    boolean claimsWrite(boolean present, RemoteProto.ResponseDelivery delivery) {
        return deliveryReading(present, delivery) == DeliveryReading.WRITTEN;
    }

    /** The resolution a hold event states, or unrecognised when it is not a well formed one. */
    HoldReading resolution(RemoteProto.ObservedEvent event) {
        switch (event.getBodyCase()) {
            case REQUEST_HOLD_RESOLVED:
                RemoteProto.ObservedEvent.RequestHoldResolved request = event.getRequestHoldResolved();
                if (request.getHoldId().isEmpty() || request.getRequestId().isEmpty() || request.getConnectionId().isEmpty()) {
                    return HoldReading.UNRECOGNISED;
                }
                return holdReading(request.getState(), request.getCause());
            case RESPONSE_RELEASED:
                RemoteProto.ObservedEvent.ResponseReleased response = event.getResponseReleased();
                if (response.getHoldId().isEmpty() || response.getRequestId().isEmpty()) {
                    return HoldReading.UNRECOGNISED;
                }
                return holdReading(response.getState(), response.getCause());
            default:
                return HoldReading.UNRECOGNISED;
        }
    }

    /** A wait for a resolution is a fire only when the event it carries is a well formed resolution. */
    FaultWaitReading resolvedWait(RemoteProto.WaitFaultResponse response) {
        if (response.getResultCase() == RemoteProto.WaitFaultResponse.ResultCase.FIRED) {
            return resolution(response.getFired()) == HoldReading.UNRECOGNISED ? FaultWaitReading.UNRECOGNISED : FaultWaitReading.FIRED;
        }
        return faultWait(response);
    }

    /**
     * A release succeeded only when the operation is a plain success that carries outcomes and every outcome is a well
     * formed release. A discard (a lost connection, a closed session), an unknown outcome and an unknown effect are not.
     */
    boolean isReleased(RemoteProto.Operation operation) {
        if (operation.getState() != RemoteProto.OperationState.SUCCEEDED
                || operation.getResultCase() != RemoteProto.Operation.ResultCase.RELEASE_HOLD
                || operation.getReleaseHold().getHoldsCount() == 0) {
            return false;
        }
        for (RemoteProto.HoldOutcome outcome : operation.getReleaseHold().getHoldsList()) {
            if (outcome.getHoldId().isEmpty() || holdReading(outcome.getState(), outcome.getCause()) != HoldReading.RELEASED) {
                return false;
            }
        }
        return true;
    }

    // ---- scenario runs (D9) ----------------------------------------------------------------------------------

    /** What a consumer concludes about a received run. */
    enum RunReading {
        CREATED,
        RUNNING,
        /** Terminal with an outcome this reader knows; whether it is a pass is {@link #isRunPass}. */
        TERMINAL,
        /** An unset or unknown state, a terminal run with no outcome or an outcome kind this reader does not know. */
        UNRECOGNISED
    }

    /** Tier 2: a state or an outcome kind this reader does not know is unrecognised, never terminal and never a pass. */
    RunReading run(RemoteProto.Run run) {
        if (!stepsReadable(run)) {
            return RunReading.UNRECOGNISED;
        }
        switch (run.getState()) {
            case RUN_STATE_CREATED:
                return RunReading.CREATED;
            case RUN_STATE_RUNNING:
                return RunReading.RUNNING;
            case RUN_STATE_TERMINAL:
                if (!run.hasOutcome()) {
                    return RunReading.UNRECOGNISED;
                }
                switch (run.getOutcome().getKind()) {
                    case RUN_OUTCOME_KIND_PASSED:
                    case RUN_OUTCOME_KIND_FAILED:
                    case RUN_OUTCOME_KIND_UNSUPPORTED:
                    case RUN_OUTCOME_KIND_INAPPLICABLE:
                    case RUN_OUTCOME_KIND_INVALID:
                    case RUN_OUTCOME_KIND_CANCELLED:
                    case RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR:
                        return RunReading.TERMINAL;
                    default:
                        return RunReading.UNRECOGNISED;
                }
            default:
                return RunReading.UNRECOGNISED;
        }
    }

    // ---- the run event stream (D9-09, D9-10) ------------------------------------------------------------------

    /** What a consumer concludes about the events of a run stream it has read. */
    enum RunStreamResult {
        /** Gap free, ending in a terminal event this reader can read: the only way a stream tells a reader how the run did. */
        TERMINAL,
        /** Gap free but it ended without a terminal event: no result, whatever the events before it said. */
        INCOMPLETE,
        /** A skipped or repeated sequence, or an event after the terminal one: lost evidence. */
        GAP,
        /** A terminal event with no outcome, or one of a kind this reader does not know: fails closed. */
        UNREADABLE_TERMINAL
    }

    record RunStreamReading(RunStreamResult result, RemoteProto.RunOutcome outcome, int ignored) {}

    /**
     * Tier 1: an event whose body this reader does not know is ignored and counted. Tier 2: a terminal event it cannot read
     * fails closed. The sequence is gap free from the first event the reader holds, and nothing follows a terminal event.
     */
    RunStreamReading runStream(java.util.List<RemoteProto.RunEvent> events) {
        int ignored = 0;
        long expected = events.isEmpty() ? 0 : events.get(0).getSequence();
        RemoteProto.RunOutcome outcome = null;
        for (RemoteProto.RunEvent event : events) {
            if (event.getSequence() != expected || outcome != null) {
                return new RunStreamReading(RunStreamResult.GAP, null, ignored);
            }
            expected++;
            switch (event.getBodyCase()) {
                case STATE_CHANGED:
                case STEP_CHANGED:
                case BARRIER_SIGNALLED:
                case WORKLOAD_CHECKPOINT_CHANGED:
                    break;
                case TERMINAL:
                    if (!event.getTerminal().hasOutcome() || run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                            .setOutcome(event.getTerminal().getOutcome()).build()) != RunReading.TERMINAL) {
                        return new RunStreamReading(RunStreamResult.UNREADABLE_TERMINAL, null, ignored);
                    }
                    outcome = event.getTerminal().getOutcome();
                    break;
                default:
                    ignored++;
                    break;
            }
        }
        return new RunStreamReading(outcome == null ? RunStreamResult.INCOMPLETE : RunStreamResult.TERMINAL, outcome, ignored);
    }

    /** Tier 2: an unset or unknown answer of a witness reference is never read as a state. */
    WitnessReading witnessAnswer(RemoteProto.WitnessReference witness) {
        switch (witness.getAnswer()) {
            case WITNESS_ANSWER_KIND_PRESENT:
                return WitnessReading.PRESENT;
            case WITNESS_ANSWER_KIND_UNSUPPORTED:
                return WitnessReading.UNSUPPORTED;
            case WITNESS_ANSWER_KIND_UNAVAILABLE:
                return WitnessReading.UNAVAILABLE;
            default:
                return WitnessReading.UNRECOGNISED;
        }
    }

    /** What a consumer concludes about one step of a run (D9-06, S9b): a state this reader does not know is never completed. */
    enum StepReading {
        PENDING,
        RUNNING,
        COMPLETED,
        FAILED,
        CANCELLED,
        SKIPPED,
        NOT_REACHED,
        UNRECOGNISED
    }

    StepReading step(RemoteProto.StepStatus step) {
        switch (step.getState()) {
            case STEP_STATE_PENDING:
                return StepReading.PENDING;
            case STEP_STATE_RUNNING:
                return StepReading.RUNNING;
            case STEP_STATE_COMPLETED:
                return StepReading.COMPLETED;
            case STEP_STATE_FAILED:
                return StepReading.FAILED;
            case STEP_STATE_CANCELLED:
                return StepReading.CANCELLED;
            case STEP_STATE_SKIPPED:
                return StepReading.SKIPPED;
            case STEP_STATE_NOT_REACHED:
                return StepReading.NOT_REACHED;
            default:
                return StepReading.UNRECOGNISED;
        }
    }

    /**
     * Tier 2: every step of a run states a state this reader knows, and a terminal run has no step still pending or running (the
     * host ends every step with the run, so one that did not is a contradiction, never a completed run).
     */
    boolean stepsReadable(RemoteProto.Run run) {
        for (RemoteProto.StepStatus step : run.getStepsList()) {
            StepReading reading = step(step);
            if (reading == StepReading.UNRECOGNISED) {
                return false;
            }
            if (run.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL
                    && (reading == StepReading.PENDING || reading == StepReading.RUNNING)) {
                return false;
            }
        }
        return true;
    }

    /**
     * A run passed only when it is terminal with a known PASSED outcome that carries at least one assertion, every one of which
     * passed. Anything else, an unrecognised run included, is not a pass.
     */
    boolean isRunPass(RemoteProto.Run run) {
        if (run(run) != RunReading.TERMINAL || run.getOutcome().getKind() != RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED) {
            return false;
        }
        if (run.getOutcome().getAssertionsCount() == 0) {
            return false;
        }
        for (RemoteProto.AssertionOutcome assertion : run.getOutcome().getAssertionsList()) {
            if (!assertion.getPassed()) {
                return false;
            }
        }
        return true;
    }
}
