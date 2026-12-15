// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * One group's OffsetFetch outcome. A nonzero {@code error} is the coordinator's refusal and carries no offset. A zero {@code error} is a clean
 * answer, which either carries the committed (nonnegative) offset or carries none: the group holds no commit for the partition, which a
 * coordinator states with the offset -1 and which {@link #uncommitted()} names, so that it is neither a refusal nor an offset.
 */
public record GroupOffsetResult(String group,int error,OptionalLong offset) {
    public GroupOffsetResult { Objects.requireNonNull(offset);if(group.isBlank() || error<0 || error>Short.MAX_VALUE || (error!=0 && offset.isPresent()) || offset.orElse(0)<0)throw new IllegalArgumentException("invalid group offset result"); }

    /** True when the coordinator answered without error and the group holds no committed offset for the partition. */
    public boolean uncommitted() { return error==0 && offset.isEmpty(); }
}
