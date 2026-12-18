// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;

/** A reference to an actor of one plan by its id. It carries the actor's kind of identity, so an actor id is never passed where an action, witness or checkpoint is meant. */
public record ActorRef(String id) {
    public ActorRef {
        Objects.requireNonNull(id, "actor");
        if (!id.matches("[A-Za-z][A-Za-z0-9_-]{0,63}")) throw new IllegalArgumentException("invalid actor id '" + id + "'");
    }

    public static ActorRef of(String id) { return new ActorRef(id); }

    @Override public String toString() { return id; }
}
