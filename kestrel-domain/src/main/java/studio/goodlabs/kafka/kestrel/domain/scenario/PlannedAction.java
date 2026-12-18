// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.Objects;

/** One action of a plan with its stable identity; its position is only the execution order. */
public record PlannedAction(ActionId id, ActorWorkload.Action action) {
    public PlannedAction {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(action, "action");
    }
}
