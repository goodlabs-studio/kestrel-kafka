// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The two wire forms of a plan and the one canonical encoding per definition (consolidation design 5.4, #525 S5).
 *
 * <p>A plan whose ids are exactly {@code #1..#N} in plan order and which has no named id is published in the
 * {@linkplain Form#LEGACY_ORDINAL legacy-ordinal form}: no action has an {@code id} and every reference is an {@code ordinal}. That is
 * the shape (and the digest) of every pinned catalogue revision. Every other plan, including a frozen composite that keeps literal
 * {@code #<n>} ids beside named ones, is published in the {@linkplain Form#ID id form}: every action has an {@code id} and every
 * reference is an {@code id}. Mixed forms and non-canonical encodings are refused, so one definition can never have two digests.
 */
public final class ActionRefs {
    private ActionRefs() {}

    public enum Form { LEGACY_ORDINAL, ID }

    /** The canonical form of a domain plan. */
    public static Form formOf(List<PlannedAction> actions) {
        for (int i = 0; i < actions.size(); i++) {
            if (!actions.get(i).id().equals(ActionId.legacy(i + 1))) return Form.ID;
        }
        return Form.LEGACY_ORDINAL;
    }

    /** The form a definition's references take: the plan's own, and the legacy form when there is no plan (no action can be referenced). */
    public static Form formOf(Optional<studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload> plan) {
        return plan.map(p -> formOf(p.actions())).orElse(Form.LEGACY_ORDINAL);
    }

    /** The form of a wire plan, after checking that it is one of the two canonical encodings. */
    public static Form formOf(RemoteProto.ActorWorkload plan) {
        int withId = 0;
        boolean named = false;
        boolean legacyIds = false;
        for (var action : plan.getActionsList()) {
            if (!action.getId().isEmpty()) {
                withId++;
                if (action.getId().startsWith("#")) legacyIds = true; else named = true;
            }
        }
        if (withId == 0) return Form.LEGACY_ORDINAL;
        if (withId != plan.getActionsCount())
            throw new IllegalArgumentException("mixed action identities: some actions have an id and others do not");
        if (legacyIds && !named)
            throw new IllegalArgumentException("a plan of frozen legacy ids with no named id is encoded in the legacy-ordinal form, not with ids");
        return Form.ID;
    }

    public static RemoteProto.ActionRef encode(ActionRef ref, Form form) {
        return switch (form) {
            case LEGACY_ORDINAL -> RemoteProto.ActionRef.newBuilder().setOrdinal(ref.id().legacyOrdinal()).build();
            case ID -> RemoteProto.ActionRef.newBuilder().setId(ref.id().value()).build();
        };
    }

    public static RemoteProto.ActionRef encode(ActionId id, Form form) { return encode(new ActionRef(id), form); }

    public static ActionRef decode(RemoteProto.ActionRef ref, Form form) {
        switch (ref.getRefCase()) {
            case ORDINAL:
                if (form != Form.LEGACY_ORDINAL) throw new IllegalArgumentException("an ordinal reference in a plan whose actions have ids");
                if (ref.getOrdinal() < 1) throw new IllegalArgumentException("an action ordinal is one-based");
                return ActionRef.legacy(ref.getOrdinal());
            case ID:
                if (form != Form.ID) throw new IllegalArgumentException("an id reference in a plan whose actions have no ids");
                return new ActionRef(ActionId.parse(ref.getId()));
            default:
                throw new IllegalArgumentException("an action reference states neither an id nor an ordinal");
        }
    }

    public static ActionId decodeId(RemoteProto.ActionRef ref, Form form) { return decode(ref, form).id(); }

    /** An optional reference: an unset message is none. */
    public static Optional<ActionRef> decodeOptional(boolean present, RemoteProto.ActionRef ref, Form form) {
        return present ? Optional.of(decode(ref, form)) : Optional.empty();
    }

    /**
     * The id a wire reference names, whichever form it is in. A receipt is first checked against the plan's form with
     * {@link #requireForm}, so by the time it is decoded the form is known to be the plan's own; the ordinal of a legacy-ordinal plan
     * is the frozen {@code #<n>} id of that position.
     */
    public static ActionId idOf(RemoteProto.ActionRef ref) {
        switch (ref.getRefCase()) {
            case ORDINAL:
                if (ref.getOrdinal() < 1) throw new IllegalArgumentException("an action ordinal is one-based");
                return ActionId.legacy(ref.getOrdinal());
            case ID:
                return ActionId.parse(ref.getId());
            default:
                throw new IllegalArgumentException("an action reference states neither an id nor an ordinal");
        }
    }

    public static Optional<ActionId> idOf(boolean present, RemoteProto.ActionRef ref) { return present ? Optional.of(idOf(ref)) : Optional.empty(); }

    /** Every action reference anywhere in a message is in the given form: a receipt or an assertion never mixes the plan's form with the other. */
    public static void requireForm(com.google.protobuf.Message message, Form form) {
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            if (field.isRepeated()) for (Object item : (List<?>) entry.getValue()) check((com.google.protobuf.Message) item, form);
            else check((com.google.protobuf.Message) entry.getValue(), form);
        }
    }

    private static void check(com.google.protobuf.Message message, Form form) {
        if (message instanceof RemoteProto.ActionRef ref) {
            var expected = form == Form.ID ? RemoteProto.ActionRef.RefCase.ID : RemoteProto.ActionRef.RefCase.ORDINAL;
            if (ref.getRefCase() != expected)
                throw new IllegalArgumentException(form == Form.ID ? "an ordinal reference in a plan whose actions have ids" : "an id reference in a plan whose actions have no ids");
        } else requireForm(message, form);
    }
}
