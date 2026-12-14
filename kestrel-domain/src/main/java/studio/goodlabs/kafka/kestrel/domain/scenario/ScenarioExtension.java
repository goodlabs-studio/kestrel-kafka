// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;

/** Additive composition of an already bound definition, not a replacement or a second DSL.
 * The output is a new authored definition; base steps, assertions, actor action ids and requirements remain intact, and so does the
 * experiment's execution contract: an inserted step or action is accepted only with an empty interference footprint or one covered by
 * an {@link InsertionSlot} the base declares (consolidation design 5.5, #525 S6). Actions are inserted <em>at a named slot</em>
 * ({@link SlotInsertion}), never at a position of the recipe's plan, so an author needs no knowledge of the recipe's internals.
 * Anything the slots do not cover is a {@link Derivation}.
 * Structural validation is performed by the canonical composition/admission service. */
public record ScenarioExtension(String name, List<Checkpoint> checkpoints, List<SlotInsertion> insertions, List<Assertion> assertions) {
    public ScenarioExtension {
        Objects.requireNonNull(name, "name");
        checkpoints = List.copyOf(checkpoints);
        insertions = List.copyOf(insertions);
        assertions = List.copyOf(assertions);
    }

    /** Start an extension. Add insertions with {@link Builder#at} and obligations with {@link Builder#assertThat}. */
    public static Builder named(String name) { return new Builder(name); }

    /** Where planned actions go: immediately before or after an existing action. */
    public enum Position { BEFORE, AFTER }

    /** Insert planned actions at the named slot of the base (the slot's own id, as the catalogue descriptor and the definition list it). New ids are
     * named, unique and never referenced by a base action; the actions may refer to base actions by id, so no reference of the base moves. */
    public record SlotInsertion(String slot, List<PlannedAction> actions) {
        public SlotInsertion {
            Objects.requireNonNull(slot, "slot");
            actions = List.copyOf(actions);
            if (slot.isBlank()) throw new IllegalArgumentException("an insertion names the slot it is made at");
            if (actions.isEmpty()) throw new IllegalArgumentException("an insertion inserts at least one action");
        }
    }

    /** Insert planned actions before or after an existing action of a plan, by its identity. Only a {@link Derivation} may do this: it addresses
     * a position the recipe's author did not offer, so it changes the experiment and promises nothing inherited. */
    public record ActionInsertion(ActionRef anchor, Position position, List<PlannedAction> actions) {
        public ActionInsertion {
            Objects.requireNonNull(anchor, "anchor");
            Objects.requireNonNull(position, "position");
            actions = List.copyOf(actions);
            if (actions.isEmpty()) throw new IllegalArgumentException("an action insertion inserts at least one action");
        }
    }

    /** Name an existing top-level await/resume pair. Insert steps immediately before its resume,
     * after the base steps within that pause. Declare an intervention only for an actor checkpoint:
     * the external binding performs it before arrival and reports the bound choice, not proof of effect.
     * For a definition with variants the anchor must be unambiguous in every variant. */
    public record Checkpoint(CheckpointRef at, List<Step> beforeResume, boolean declareIntervention) {
        public Checkpoint {
            Objects.requireNonNull(at, "at");
            beforeResume = List.copyOf(beforeResume);
        }

        /** The checkpoint's name: the wire form of {@link #at}. */
        public String name() { return at.name(); }
    }

    public static final class Builder {
        private final String name;
        private final List<Checkpoint> checkpoints = new ArrayList<>();
        private final List<SlotInsertion> insertions = new ArrayList<>();
        private final List<Assertion> assertions = new ArrayList<>();

        private Builder(String name) { this.name = Objects.requireNonNull(name, "name"); }

        /** Insert planned actions at a slot the base declares, by its descriptive id (for example {@code before-retry}). */
        public Builder at(String slot, PlannedAction... planned) { insertions.add(new SlotInsertion(slot, List.of(planned))); return this; }

        /** Insert steps before the resume of a named top-level pause of the base. */
        public Builder atCheckpoint(String checkpoint, Step... steps) {
            checkpoints.add(new Checkpoint(CheckpointRef.of(checkpoint), List.of(steps), false));
            return this;
        }

        /** An added obligation of the extended experiment; the base's obligations are kept. */
        public Builder assertThat(Assertion... added) { assertions.addAll(List.of(added)); return this; }

        public ScenarioExtension build() { return new ScenarioExtension(name, checkpoints, insertions, assertions); }
    }
}
