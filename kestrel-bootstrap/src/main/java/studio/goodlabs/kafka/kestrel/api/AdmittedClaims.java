// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;

/**
 * What a Java binding has been admitted for so far (#525, S21). {@link OperationBinding.Session#reports()} is a cumulative snapshot, and a claim the engine admitted at one
 * invocation is not the binding's to withdraw or replace at a later one: a snapshot may add claims, never remove or change one it already held. The remote surface has the same
 * property by construction (a receipt is sent once for its invocation), so this is what makes the two equal. The one exception is a deferred or paired completion, which a report
 * states in its own structure (a claim that names the earlier action it completes), never by replacing what was admitted.
 *
 * <p>The terminal snapshot the completion rests on is held to the same rule. The order of the items of a list component is treated as a multiset: an item may move, so any
 * future family whose meaning depends on the order of its items must preserve that order explicitly here.
 */
final class AdmittedClaims {
    private List<WorkloadObservations> admitted = List.of();

    /** Records {@code snapshot} as admitted; @throws IllegalArgumentException when it removes or changes a claim of the previous snapshot. */
    void admit(List<WorkloadObservations> snapshot) {
        for (var before : admitted) {
            var after = snapshot.stream().filter(r -> r.getClass().equals(before.getClass())).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("the binding withdrew an admitted " + before.getClass().getSimpleName() + ": a claim is not the binding's to withdraw"));
            keeps(before, after);
        }
        admitted = List.copyOf(snapshot);
    }

    private static void keeps(WorkloadObservations before, WorkloadObservations after) {
        if (before.equals(after)) return;
        if (!before.getClass().isRecord()) throw changed(before);
        try {
            for (RecordComponent component : before.getClass().getRecordComponents()) {
                var old = component.getAccessor().invoke(before);
                var now = component.getAccessor().invoke(after);
                if (old instanceof List<?> oldList && now instanceof List<?> newList) {
                    var remaining = new ArrayList<Object>(newList);
                    for (var item : oldList)
                        if (!remaining.remove(item)) throw changed(before);
                } else if (!java.util.Objects.equals(old, now)) throw changed(before);
            }
        } catch (ReflectiveOperationException unreadable) {
            throw changed(before);
        }
    }

    private static IllegalArgumentException changed(WorkloadObservations before) {
        return new IllegalArgumentException("the binding replaced a claim it had been admitted for in " + before.getClass().getSimpleName() + ": a later snapshot may add claims, never change one");
    }
}
