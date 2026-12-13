// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The one wire form of action identity (consolidation design 5.4, #525 S5 and S22): every action of a plan states its {@code id} and every
 * reference to an action is an {@code id}. A frozen catalogue action is the literal {@code #<n>}; an authored one has a name. A definition
 * therefore has one encoding and one digest, and inserting an action never retargets a reference.
 */
public final class ActionRefs {
    private ActionRefs() {}

    public static RemoteProto.ActionRef encode(ActionRef ref) {
        return RemoteProto.ActionRef.newBuilder().setId(ref.id().value()).build();
    }

    public static RemoteProto.ActionRef encode(ActionId id) { return encode(new ActionRef(id)); }

    public static ActionRef decode(RemoteProto.ActionRef ref) { return new ActionRef(idOf(ref)); }

    public static ActionId decodeId(RemoteProto.ActionRef ref) { return idOf(ref); }

    /** An optional reference: an unset message is none. */
    public static Optional<ActionRef> decodeOptional(boolean present, RemoteProto.ActionRef ref) {
        return present ? Optional.of(decode(ref)) : Optional.empty();
    }

    /** The id a wire reference names. */
    public static ActionId idOf(RemoteProto.ActionRef ref) {
        if (ref.getId().isEmpty()) throw new IllegalArgumentException("an action reference states no id");
        return ActionId.parse(ref.getId());
    }

    public static Optional<ActionId> idOf(boolean present, RemoteProto.ActionRef ref) { return present ? Optional.of(idOf(ref)) : Optional.empty(); }

    /** The text of the id a reference names, without validating it: the digest of any definition is total, validation is the codec's. */
    static String nameOf(RemoteProto.ActionRef ref) { return ref.getId(); }

    /** Every action of a wire plan states an id: there is no other way to identify one. */
    public static void requireIds(RemoteProto.ActorWorkload plan) {
        for (var action : plan.getActionsList()) {
            if (action.getId().isEmpty()) throw new IllegalArgumentException("an action of the plan states no id");
        }
    }
}
