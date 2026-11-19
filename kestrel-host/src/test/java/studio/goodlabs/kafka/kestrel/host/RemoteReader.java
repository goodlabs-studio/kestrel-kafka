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

    // ---- state witnesses (B4b, Proposed): tier 2 for the answer, the value and the guarantee ---------------------------

    /** What a consumer concludes about a witness it received. */
    enum WitnessReading {
        PRESENT,
        UNSUPPORTED,
        UNAVAILABLE,
        UNRECOGNISED
    }

    WitnessReading witness(RemoteProto.StateWitness witness) {
        throw new UnsupportedOperationException("not written yet");
    }

    /** The frontier, or empty when it was not stated: never zero. */
    java.util.OptionalLong frontier(RemoteProto.StateWitness witness) {
        throw new UnsupportedOperationException("not written yet");
    }

    /** Whether the witness gives at least {@code required}; an unknown guarantee or a malformed witness never does. */
    boolean meets(RemoteProto.StateWitness witness, RemoteProto.StateGuarantee required) {
        throw new UnsupportedOperationException("not written yet");
    }

    /** The committed offset of a partition, or empty when it has none (absent is not zero). */
    java.util.OptionalLong committedOffset(RemoteProto.StateWitness witness, String topic, int partition) {
        throw new UnsupportedOperationException("not written yet");
    }
}
