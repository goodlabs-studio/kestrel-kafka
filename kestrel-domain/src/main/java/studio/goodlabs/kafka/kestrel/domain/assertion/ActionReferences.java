// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * An assertion that judges named actions of the typed plan. It states which actions it refers to, so the definition can resolve every
 * reference by id when it is built (an unknown id is refused the same way in Java and over the wire), and the order its judgement
 * needs between them. A reference never says where an action is, so inserting an action cannot re-point it.
 */
public interface ActionReferences {
    /** Every action the assertion refers to. */
    List<ActionRef> references();

    /** References that must name actions in strictly increasing plan order; an assertion that states no order returns an empty list. */
    default List<ActionRef> inPlanOrder() { return List.of(); }
}
