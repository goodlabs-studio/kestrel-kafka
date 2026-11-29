// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
 * <p>{@code memberEpoch} is the epoch of a member of the KIP-848 consumer protocol
 * ({@code ConsumerGroupHeartbeat}). It is not the classic {@code generation}: a request of one
 * protocol never carries the other's field, so exactly one of the two is present on a request that
 * has either.
 *
 * <p>{@code generationOrMemberEpoch} is the wire value of a field that is a classic generation under
 * the classic protocol and a member epoch under the consumer protocol: the one of OffsetCommit and
 * TxnOffsetCommit. The request does not say which protocol its group uses, so the value is carried as
 * what it is, and for such a request {@code generation} and {@code memberEpoch} are both absent.
 *
 * <p>A carried empty member id is present and empty: it is how a member's first JoinGroup looks.
 * A carried generation of -1 is present: it is how a commit outside a group's generation looks.
 * Neither is the same as the field not being on the wire.
 */
public record GroupMember(
        String groupId,
        Optional<String> memberId,
        Optional<String> instanceId,
        OptionalInt generation,
        OptionalInt memberEpoch,
        OptionalInt generationOrMemberEpoch) {

    /** A member that carries a classic generation or a member epoch, but not the ambiguous value. */
    public GroupMember(
            String groupId,
            Optional<String> memberId,
            Optional<String> instanceId,
            OptionalInt generation,
            OptionalInt memberEpoch) {
        this(groupId, memberId, instanceId, generation, memberEpoch, OptionalInt.empty());
    }

    /** A member of the classic protocol, which has a generation and no member epoch. */
    public GroupMember(String groupId, Optional<String> memberId, Optional<String> instanceId, OptionalInt generation) {
        this(groupId, memberId, instanceId, generation, OptionalInt.empty(), OptionalInt.empty());
    }

    public GroupMember {
        Objects.requireNonNull(memberEpoch, "memberEpoch");
        Objects.requireNonNull(generationOrMemberEpoch, "generationOrMemberEpoch");
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(memberId, "memberId");
        Objects.requireNonNull(instanceId, "instanceId");
        Objects.requireNonNull(generation, "generation");
    }
}
