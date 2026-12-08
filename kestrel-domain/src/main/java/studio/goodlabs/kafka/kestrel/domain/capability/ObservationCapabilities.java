// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

/**
 * The per-event-type observation capabilities (ADR-0006). {@code observation.events} says a
 * session has a recorder with strict replay; each event type then needs its own id,
 * {@code observation.event.<type>} in kebab case, because backends differ in what they can
 * substantiate: one with no view of the connection layer cannot honestly record
 * {@code ResponseWritten} or {@code ConnectionClosed}.
 *
 * <p>These are plain constants rather than derived from the event classes so that
 * {@code capability} does not depend on {@code event} (the domain packages are cycle-free). A
 * test keeps the two in step.
 */
public final class ObservationCapabilities {

    public static final CapabilityId RULE_ARMED = event("rule-armed");
    public static final CapabilityId REQUEST_OBSERVED = event("request-observed");
    public static final CapabilityId RULE_MATCHED = event("rule-matched");
    public static final CapabilityId FAULT_APPLIED = event("fault-applied");
    public static final CapabilityId RESPONSE_WRITTEN = event("response-written");
    public static final CapabilityId CONNECTION_CLOSED = event("connection-closed");
    /** A connection rule stalled an accepted connection: it is accepted and then silent. */
    public static final CapabilityId CONNECTION_STALLED = event("connection-stalled");
    /** A broker that was not the controller delegated a controller request to the controller. */
    public static final CapabilityId CONTROLLER_REQUEST_DELEGATED = event("controller-request-delegated");
    public static final CapabilityId CONTROLLER_MOVED = event("controller-moved");
    /** A response snapshot was acquired on purpose, by an explicit capture. */
    public static final CapabilityId RESPONSE_SNAPSHOT_ACQUIRED = event("response-snapshot-acquired");
    /** A request held before apply reached its single terminal resolution (ADR-0015 section 3a). */
    public static final CapabilityId REQUEST_HOLD_RESOLVED = event("request-hold-resolved");
    /** A genuine response is retained and will not be written yet. */
    public static final CapabilityId RESPONSE_WITHHELD = event("response-withheld");
    /** A withheld response was released (to be written) or dropped. */
    public static final CapabilityId RESPONSE_RELEASED = event("response-released");

    /**
     * Typed fields on an event, beyond its type (ADR-0006). A field capability promises that the
     * backend reads the field from the wire and reports it on every event where the field exists,
     * and that it reports nothing where it cannot, instead of a default. Each has its own contract.
     */
    /** Proposed typed fields: constants only, not advertised support. */
    public static final CapabilityId FAULT_MECHANISM = field("fault-applied.mechanism");
    public static final CapabilityId FAULT_ERROR_ORIGIN = field("fault-applied.error-origin");

    public static final CapabilityId PRODUCER_IDENTITY = field("request-observed.producer-identity");
    public static final CapabilityId FETCH_SESSION = field("request-observed.fetch-session");
    public static final CapabilityId GROUP_MEMBER = field("request-observed.group-member");
    public static final CapabilityId RESPONSE_ERRORS = field("response-written.errors");
    public static final CapabilityId REQUEST_BYTES = field("request-observed.bytes");
    public static final CapabilityId RESPONSE_BYTES = field("response-written.bytes");
    /**
     * What became of the write of a retained response that was released ({@code ResponseReleased.delivery},
     * {@code HoldOutcome.delivery}; ADR-0015 amendment, "retention across a peer close"): written, failed, or not claimed
     * because the peer's close had been observed first. Advertised only with a retention cell, and read from the transport's own
     * attempt, never inferred.
     */
    public static final CapabilityId RESPONSE_RELEASED_DELIVERY = field("response-released.delivery");

    /**
     * The details of a request that its API and version carry (ADR-0006, amendment of #56), one capability each, read from
     * the wire for the request kind and version that has it and absent for every other: the keys of a FindCoordinator, the
     * groups of an OffsetFetch and a LeaveGroup, the topics of a Metadata and a ListOffsets, the compression
     * codecs of a Produce, and the commit flag of an EndTxn.
     */
    public static final CapabilityId COORDINATOR_KEYS = field("request-observed.coordinator-keys");
    public static final CapabilityId GROUPS = field("request-observed.groups");
    public static final CapabilityId TOPICS = field("request-observed.topics");
    public static final CapabilityId PRODUCE_COMPRESSION = field("request-observed.produce-compression");
    public static final CapabilityId END_TXN_COMMIT = field("request-observed.end-txn-commit");

    /**
     * The acknowledgment mode ({@code acks}) of a Produce, decoded from the request the backend received, never inferred
     * from a client setting. A typed member of {@code RequestObserved}, not of its details.
     */
    public static final CapabilityId PRODUCE_ACKS = field("request-observed.produce-acks");

    /**
     * The connection an event concerns (#120): an opaque, session-scoped id minted when the
     * connection is accepted and never reused in the session. One capability per event type, so a
     * backend that can name the connection of a close but not of a request says exactly that.
     */
    public static final CapabilityId REQUEST_CONNECTION = field("request-observed.connection");
    public static final CapabilityId RESPONSE_CONNECTION = field("response-written.connection");
    public static final CapabilityId CONNECTION_CLOSED_CONNECTION = field("connection-closed.connection");

    /**
     * The generation of the arming a rule-bound event belongs to (ADR-0015 section 3a): {@code RuleArmed},
     * {@code RuleMatched}, {@code FaultApplied}, {@code RequestHoldResolved} and {@code ResponseWithheld} all carry the
     * generation of the arming of their rule id, 1 for the first and increasing with each arming, so a rule id that is
     * disarmed and armed again never has an event of one arming taken for the next one's. A backend that cannot promise it
     * does not advertise it, and a consumer then attributes by the rule id only where nothing can be confused.
     */
    public static final CapabilityId RULE_ARMING = field("rule.arming");

    private ObservationCapabilities() {}

    private static CapabilityId field(String name) {
        return new CapabilityId("observation.field." + name);
    }

    private static CapabilityId event(String kebabCaseType) {
        return new CapabilityId("observation.event." + kebabCaseType);
    }
}
