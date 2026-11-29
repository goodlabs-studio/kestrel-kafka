// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The consumer group ids a request named, read from the request and never inferred (ADR-0006, amendment of #56).
 * Reported for {@code OffsetFetch} (one group before version 8, a list from it) and {@code LeaveGroup} (one group
 * in every version, including version 3 and later, which also name a list of members that is not reported here),
 * and for no other API: the group of a Heartbeat, JoinGroup, SyncGroup, OffsetCommit, TxnOffsetCommit and
 * ConsumerGroupHeartbeat is the {@link GroupMember}'s, and the key of a FindCoordinator is {@link CoordinatorKeys}.
 *
 * <p>The groups are in wire order. {@code truncated} says the list was cut to keep the event within its bound; it
 * is then a prefix and {@link #completeGroups()} is empty.
 */
public record RequestGroups(List<String> groups, boolean truncated) {

    public RequestGroups {
        groups = List.copyOf(groups);
    }

    /** The groups, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<String>> completeGroups() {
        return truncated ? Optional.empty() : Optional.of(groups);
    }

    /** Whether {@code group} is among the groups reported (a prefix is enough to say yes, never to say no). */
    public boolean names(String group) {
        Objects.requireNonNull(group, "group");
        return groups.contains(group);
    }
}
