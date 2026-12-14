// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * The stable identity of one planned action (consolidation design 5.2, #525 S5): a name an author chooses
 * ({@code [a-z][a-z0-9-]{0,63}}) or an id the plan builder generates from the action's position, {@code #<digits>}.
 *
 * <p>The two are alternatives of one grammar, and a plan may hold both in any order. A name can never spell a generated id (a name does
 * not begin with {@code #}), so the two never collide. A generated id is the position the action had when it was added to its plan and
 * then an opaque literal: it keeps resolving after an action is inserted, because a reference to it never says where the action is. The
 * catalogue states its plans with generated ids because a recipe is a fixed sequence that no author edits by position; an author who
 * will insert, reorder or refer to an action from elsewhere names it.
 */
public record ActionId(String value) {
    private static final Pattern NAMED = Pattern.compile("[a-z][a-z0-9-]{0,63}");
    private static final Pattern GENERATED = Pattern.compile("#[1-9][0-9]{0,8}");

    public ActionId {
        Objects.requireNonNull(value, "action id");
        if (!NAMED.matcher(value).matches() && !GENERATED.matcher(value).matches())
            throw new IllegalArgumentException("invalid action id '" + value + "': a name is [a-z][a-z0-9-]{0,63}, a generated id is #<position>");
    }

    /** A name an author chooses; the generated form {@code #<position>} is not a name. */
    public static ActionId named(String name) {
        if (name != null && name.startsWith("#")) throw new IllegalArgumentException("'" + name + "' is not a name: a name does not begin with '#', which marks a generated id");
        return new ActionId(name);
    }

    /** The id generated for the action at this one-based plan position. */
    public static ActionId generated(int ordinal) {
        if (ordinal < 1) throw new IllegalArgumentException("a generated action id needs a positive position");
        return new ActionId("#" + ordinal);
    }

    /** Any valid id, generated or named: what decoding the wire reads. */
    public static ActionId parse(String value) { return new ActionId(value); }

    public boolean isGenerated() { return value.startsWith("#"); }

    /** The plan position a generated id was made for. It says where the action was added, not where it is once something is inserted before it. */
    public int generatedOrdinal() {
        if (!isGenerated()) throw new IllegalStateException("not a generated action id: " + value);
        return Integer.parseInt(value.substring(1));
    }

    @Override public String toString() { return value; }
}
