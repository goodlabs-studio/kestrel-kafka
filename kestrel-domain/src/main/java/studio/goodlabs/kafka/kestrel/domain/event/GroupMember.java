package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The consumer group identity a group request carried, read from the request and never inferred
 * (ADR-0006). Each field is present only when that request kind and version has it on the wire:
 * Heartbeat and SyncGroup have a generation, JoinGroup has none, the instance id of a static member
 * appears from a version that differs per request, and LeaveGroup from version 3 names several
 * members and so has no single identity at all.
 *
 * <p>A carried empty member id is present and empty: it is how a member's first JoinGroup looks.
 * A carried generation of -1 is present: it is how a commit outside a group's generation looks.
 * Neither is the same as the field not being on the wire.
 */
public record GroupMember(
        String groupId, Optional<String> memberId, Optional<String> instanceId, OptionalInt generation) {

    public GroupMember {
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(memberId, "memberId");
        Objects.requireNonNull(instanceId, "instanceId");
        Objects.requireNonNull(generation, "generation");
    }
}
