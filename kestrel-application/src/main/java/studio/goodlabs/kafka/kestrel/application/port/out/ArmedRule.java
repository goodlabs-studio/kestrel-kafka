// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Proof that the backend has installed a rule and will apply it to matching requests from now on.
 *
 * <p>{@code replayCursor} is the sequence of the rule's {@code RuleArmed} event. It is present
 * exactly when replayable observation was negotiated for the session (ADR-0006): arming and
 * observation are independent capabilities, so a backend without observation still acknowledges
 * the install and returns no cursor. Subscribing from the cursor, with {@link ReplayPosition#from},
 * guarantees that a rule which fires immediately cannot fire before the subscription exists.
 */
public record ArmedRule(RuleId id, OptionalLong replayCursor) {

    public ArmedRule {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(replayCursor, "replayCursor");
        if (replayCursor.isPresent() && replayCursor.getAsLong() < 1) {
            throw new IllegalArgumentException("replay cursor starts at 1: " + replayCursor.getAsLong());
        }
    }

    /** A rule acknowledged without observation: there is no cursor. */
    public static ArmedRule acknowledged(RuleId id) {
        return new ArmedRule(id, OptionalLong.empty());
    }
}
