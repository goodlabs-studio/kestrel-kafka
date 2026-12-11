// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;

/**
 * A reference to an action of the same plan by its {@link ActionId}: what a later action or an oracle holds instead of a position, so
 * inserting an action never re-points a reference. It resolves at construction of the plan and of the definition (unknown id, an action
 * that is not yet planned, or an action of the wrong kind is refused with the same message in Java and over the wire).
 */
public record ActionRef(ActionId id) {
    public ActionRef { Objects.requireNonNull(id, "action reference"); }

    /** A reference to a name an author chose. */
    public static ActionRef of(String name) { return new ActionRef(ActionId.named(name)); }

    /** A reference to the frozen legacy id of a plan position (catalogue revisions whose digest must not change). */
    public static ActionRef legacy(int ordinal) { return new ActionRef(ActionId.legacy(ordinal)); }

    @Override public String toString() { return id.value(); }
}
