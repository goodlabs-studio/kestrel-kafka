package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The details of a request that its kind and version carry, beyond the partitions it addressed, the producer identity,
 * the fetch session and the group identity (ADR-0006, amendment of #56). One mechanism, typed per API and per version:
 * each component is present only for the request kind and version whose wire has it, is read from the frame and never
 * defaulted, and is absent ("not reported") for every other request. Each component has its own capability and its own
 * contract; a backend advertises exactly those it proves, and reports nothing for the others.
 *
 * <ul>
 *   <li>{@code coordinatorKeys}: {@code FindCoordinator}, capability
 *       {@code observation.field.request-observed.coordinator-keys}.
 *   <li>{@code groups}: {@code OffsetFetch} and {@code LeaveGroup}, capability
 *       {@code observation.field.request-observed.groups}.
 *   <li>{@code topics}: {@code Metadata} and {@code ListOffsets}, capability
 *       {@code observation.field.request-observed.topics}.
 *   <li>{@code produceAcks}: {@code Produce}, every version, the required acknowledgements as the wire holds them (0, 1,
 *       -1 for all; another value as it is), capability {@code observation.field.request-observed.produce-acks}.
 *   <li>{@code produceCompression}: {@code Produce} when every batch is readable, capability
 *       {@code observation.field.request-observed.produce-compression}.
 *   <li>{@code endTxnCommit}: {@code EndTxn}, every version, true for a commit and false for an abort, capability
 *       {@code observation.field.request-observed.end-txn-commit}.
 * </ul>
 */
public record RequestDetails(
        Optional<CoordinatorKeys> coordinatorKeys,
        Optional<RequestGroups> groups,
        Optional<RequestTopics> topics,
        OptionalInt produceAcks,
        Optional<ProduceCompression> produceCompression,
        Optional<Boolean> endTxnCommit) {

    /**
     * The most entries a backend retains in each list of a request's details (the keys of a FindCoordinator, the groups,
     * the topic targets, the batches of a Produce's compression): a request that names more reports a prefix and its list
     * is marked truncated. The event's payload byte bound (ADR-0006) can cut a list shorter still, by whole trailing
     * entries, and marks it the same way. Nothing is ever shortened and a cut list is never presented as complete.
     */
    public static final int MAX_LIST_ENTRIES = 1024;

    /** A request that reports no detail: what a backend that advertises none of the capabilities reports. */
    public static final RequestDetails NONE = new RequestDetails(
            Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), Optional.empty(), Optional.empty());

    public RequestDetails {
        Objects.requireNonNull(coordinatorKeys, "coordinatorKeys");
        Objects.requireNonNull(groups, "groups");
        Objects.requireNonNull(topics, "topics");
        Objects.requireNonNull(produceAcks, "produceAcks");
        Objects.requireNonNull(produceCompression, "produceCompression");
        Objects.requireNonNull(endTxnCommit, "endTxnCommit");
        if (produceAcks.isPresent()
                && (produceAcks.getAsInt() < Short.MIN_VALUE || produceAcks.getAsInt() > Short.MAX_VALUE)) {
            throw new IllegalArgumentException("acks is an int16 on the wire: " + produceAcks.getAsInt());
        }
    }

    /** Whether the request reports no detail at all. */
    public boolean isEmpty() {
        return equals(NONE);
    }

    public static RequestDetails ofCoordinatorKeys(CoordinatorKeys keys) {
        return NONE.withCoordinatorKeys(keys);
    }

    public static RequestDetails ofGroups(RequestGroups groups) {
        return NONE.withGroups(groups);
    }

    public static RequestDetails ofTopics(RequestTopics topics) {
        return NONE.withTopics(topics);
    }

    public static RequestDetails ofProduce(int acks, Optional<ProduceCompression> compression) {
        return new RequestDetails(
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.of(acks), compression, Optional.empty());
    }

    public static RequestDetails ofEndTxn(boolean commit) {
        return new RequestDetails(
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), Optional.empty(), Optional.of(commit));
    }

    public RequestDetails withCoordinatorKeys(CoordinatorKeys keys) {
        return new RequestDetails(Optional.of(keys), groups, topics, produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withGroups(RequestGroups value) {
        return new RequestDetails(coordinatorKeys, Optional.of(value), topics, produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withTopics(RequestTopics value) {
        return new RequestDetails(coordinatorKeys, groups, Optional.of(value), produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withoutCoordinatorKeys() {
        return new RequestDetails(Optional.empty(), groups, topics, produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withoutGroups() {
        return new RequestDetails(coordinatorKeys, Optional.empty(), topics, produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withoutTopics() {
        return new RequestDetails(coordinatorKeys, groups, Optional.empty(), produceAcks, produceCompression, endTxnCommit);
    }

    public RequestDetails withoutProduceAcks() {
        return new RequestDetails(coordinatorKeys, groups, topics, OptionalInt.empty(), produceCompression, endTxnCommit);
    }

    public RequestDetails withoutProduceCompression() {
        return new RequestDetails(coordinatorKeys, groups, topics, produceAcks, Optional.empty(), endTxnCommit);
    }

    public RequestDetails withoutEndTxnCommit() {
        return new RequestDetails(coordinatorKeys, groups, topics, produceAcks, produceCompression, Optional.empty());
    }
}
