// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Objects;
import java.util.OptionalLong;

/** One group's OffsetFetch outcome: an explicit error code, with an offset exactly when the code is zero. */
public record GroupOffsetResult(String group,int error,OptionalLong offset) {
    public GroupOffsetResult { Objects.requireNonNull(offset);if(group.isBlank() || error<0 || error>Short.MAX_VALUE || (error==0)!=offset.isPresent() || offset.orElse(0)<0)throw new IllegalArgumentException("invalid group offset result"); }
}
