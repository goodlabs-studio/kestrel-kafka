// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * The insertion points a catalogue revision declares (owner holistic API review, 2026-12-14, decision 1): the meaningful places in a recipe where
 * a consumer may add an independent read, each with a descriptive id and the interference footprint it covers. A consumer inserts at
 * {@code "after-retry"}; the recipe's internal action identities are resolved here, from the plan itself, and are never the consumer's concern.
 *
 * <p>Only the entries named here declare slots, and only at the anchors an author can name meaningfully. A slot is a contract the recipe's author
 * declares and the named neutrality fixture exercises against the reference implementations: <strong>it is not a proof of noninterference</strong>
 * for an arbitrary consumer implementation. A revision that declares slots is a different definition with a different digest, so it is registered
 * as the revision after the one that declared none.
 */
final class CatalogueSlots {
    private CatalogueSlots() {}

    /** What an independent reader of the recipe's topic does: metadata, offsets and records from a connection of its own. */
    private static Footprint reader(String topic) { return Footprint.requests(1, 2, 3).onTopics(topic).openingConnection(); }

    /** The ids of the entries that declare slots. A test holds this equal to the entries whose registered definition does. */
    static final Set<String> IDS = Set.of(ActorCatalogue.UNAPPLIED_IDEMPOTENT, ActorCatalogue.LOST_COMMIT, ActorCatalogue.COOPERATIVE);

    /** The registered fixtures: committed tests that exercise the declared slots, with a positive case and a deliberate negative one. */
    private static final Map<String, String> FIXTURES = Map.of(
            ActorCatalogue.UNAPPLIED_IDEMPOTENT, "neutrality/idempotent-produce-reader",
            ActorCatalogue.LOST_COMMIT, "neutrality/transaction-commit-reader",
            ActorCatalogue.COOPERATIVE, "neutrality/cooperative-group-reader");

    /** The entry with its slots declared, or the entry unchanged when its recipe declares none. */
    static Catalogue.Entry declare(Catalogue.Entry entry) {
        if (!IDS.contains(entry.id())) return entry;
        var plan = entry.actorWorkload().orElseThrow();
        var fixture = FIXTURES.get(entry.id());
        var covers = reader(entry.topic());
        var slots = new ArrayList<InsertionSlot>();
        switch (entry.id()) {
            case ActorCatalogue.UNAPPLIED_IDEMPOTENT -> {
                // After the retried send completed, before the pause that proves it; and after the recipe's own read, before the producer closes.
                slots.add(InsertionSlot.before("after-retry", only(plan, ActorWorkload.Checkpoint.class, c -> c.name().equals("retried")), covers, fixture));
                slots.add(InsertionSlot.before("before-close", only(plan, ActorWorkload.Close.class, c -> c.actor().equals("writer")), covers, fixture));
            }
            case ActorCatalogue.LOST_COMMIT -> {
                // While the transaction is open and the lost response is armed, and after the writer has finished, before the recipe's own final reads.
                slots.add(InsertionSlot.before("before-end-transaction", only(plan, ActorWorkload.EndTransaction.class, e -> true), covers, fixture));
                slots.add(InsertionSlot.before("before-final-reads", first(plan, ActorWorkload.Readback.class), covers, fixture));
            }
            case ActorCatalogue.COOPERATIVE -> {
                // After the group has recovered, before its members close.
                slots.add(InsertionSlot.before("after-group-recovery", only(plan, ActorWorkload.Close.class, c -> c.actor().equals("first")), covers, fixture));
            }
            default -> throw new IllegalStateException("no slots are declared for " + entry.id());
        }
        var definition = entry.definition();
        return new Catalogue.Entry(entry.id(), entry.revision(), entry.description(),
                new PortableScenario(definition.scenario(), definition.workload(), slots, definition.lineage()),
                entry.parameters(), entry.arguments(), entry.topic(), entry.group(), entry.instructions());
    }

    /** The slot ids and fixtures a catalogue id declares, for a descriptor; empty for an entry that declares none. */
    static List<Catalogue.SlotDescriptor> descriptors(Catalogue.Entry entry) {
        return entry.definition().slots().stream().map(s -> new Catalogue.SlotDescriptor(s.id(), s.fixture())).toList();
    }

    /** The one action of the plan that matches: a recipe that has none, or more than one, cannot anchor a meaningful slot there. */
    private static <A extends ActorWorkload.Action> ActionRef only(ActorWorkload plan, Class<A> type, Predicate<A> match) {
        var found = plan.actions().stream().filter(p -> type.isInstance(p.action()) && match.test(type.cast(p.action()))).toList();
        if (found.size() != 1) throw new IllegalStateException("the recipe has " + found.size() + " matching " + type.getSimpleName() + " actions; a slot is anchored at exactly one");
        return new ActionRef(found.get(0).id());
    }

    private static <A extends ActorWorkload.Action> ActionRef first(ActorWorkload plan, Class<A> type) {
        return plan.actions().stream().filter(p -> type.isInstance(p.action())).findFirst().map(p -> new ActionRef(p.id()))
                .orElseThrow(() -> new IllegalStateException("the recipe has no " + type.getSimpleName() + " to anchor a slot at"));
    }
}
