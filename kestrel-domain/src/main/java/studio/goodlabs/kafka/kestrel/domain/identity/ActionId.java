// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * The stable identity of one planned action (consolidation design 5.2, #525 S5): a name an author chooses
 * ({@code [a-z][a-z0-9-]{0,63}}) or the frozen legacy form {@code #<digits>} that preserves the digest of a catalogue revision whose
 * actions were once identified by position.
 *
 * <p>The legacy form is reserved: {@link #named} refuses it, so an author can never write one. It is created by
 * {@link studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder#addLegacy}, by decoding the legacy-ordinal wire form and by freezing a legacy plan. In a plan that also has named
 * ids a {@code #<n>} id is an opaque literal: it no longer says anything about position, which is why a reference to it keeps resolving after
 * an action is inserted.
 */
public record ActionId(String value) {
    private static final Pattern NAMED = Pattern.compile("[a-z][a-z0-9-]{0,63}");
    private static final Pattern LEGACY = Pattern.compile("#[1-9][0-9]{0,8}");

    public ActionId {
        Objects.requireNonNull(value, "action id");
        if (!NAMED.matcher(value).matches() && !LEGACY.matcher(value).matches())
            throw new IllegalArgumentException("invalid action id '" + value + "': a name is [a-z][a-z0-9-]{0,63}");
    }

    /** A name an author chooses; the reserved legacy form is refused. */
    public static ActionId named(String name) {
        if (name != null && name.startsWith("#")) throw new IllegalArgumentException("the legacy action id form '" + name + "' is reserved and cannot be authored");
        return new ActionId(name);
    }

    /** The frozen legacy id of the action at this one-based plan position. */
    public static ActionId legacy(int ordinal) {
        if (ordinal < 1) throw new IllegalArgumentException("a legacy action id needs a positive ordinal");
        return new ActionId("#" + ordinal);
    }

    /** Any valid id, including the legacy form: what decoding the wire reads. */
    public static ActionId parse(String value) { return new ActionId(value); }

    public boolean isLegacy() { return value.startsWith("#"); }

    /** The ordinal a legacy id was frozen from. Only meaningful for the legacy-ordinal wire form, where it equals the plan position. */
    public int legacyOrdinal() {
        if (!isLegacy()) throw new IllegalStateException("not a legacy action id: " + value);
        return Integer.parseInt(value.substring(1));
    }

    @Override public String toString() { return value; }
}
