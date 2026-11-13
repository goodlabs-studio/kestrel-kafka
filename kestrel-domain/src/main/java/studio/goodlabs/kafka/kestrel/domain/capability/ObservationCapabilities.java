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

    /**
     * Typed fields on an event, beyond its type (ADR-0006). A field capability promises that the
     * backend reads the field from the wire and reports it on every event where the field exists,
     * and that it reports nothing where it cannot, instead of a default. Each has its own contract.
     */
    public static final CapabilityId PRODUCER_IDENTITY = field("request-observed.producer-identity");
    public static final CapabilityId FETCH_SESSION = field("request-observed.fetch-session");
    public static final CapabilityId GROUP_MEMBER = field("request-observed.group-member");
    public static final CapabilityId RESPONSE_ERRORS = field("response-written.errors");
    public static final CapabilityId REQUEST_BYTES = field("request-observed.bytes");
    public static final CapabilityId RESPONSE_BYTES = field("response-written.bytes");

    private ObservationCapabilities() {}

    private static CapabilityId field(String name) {
        return new CapabilityId("observation.field." + name);
    }

    private static CapabilityId event(String kebabCaseType) {
        return new CapabilityId("observation.event." + kebabCaseType);
    }
}
