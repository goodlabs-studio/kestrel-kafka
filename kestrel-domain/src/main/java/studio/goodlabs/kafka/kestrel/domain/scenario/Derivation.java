// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;

/**
 * A deliberate behavioural change to a definition: a new experiment with recorded lineage and <strong>no inherited promise</strong>
 * (consolidation design 5.5, #525 S6).
 *
 * <p>Where an {@link ScenarioExtension} may only add what is neutral under a declared slot and so keeps the base's obligations and
 * execution contract, a derivation may add anything: an effectful action, a fault, a product intervention, an extra wait. In exchange it
 * claims nothing. It must be renamed; the base's assertions are <em>not</em> inherited unless the author restates them by name
 * ({@link Builder#restate}) or all of them explicitly ({@link Builder#restateAll}); it may declare extra cluster topics
 * ({@link Builder#withTopic}), because a changed topology is a changed experiment (owner holistic API review, 2026-12-14); the base's insertion slots are not inherited either
 * (a slot is a contract about the experiment the author declared it for); and the output records the digest of the base it was derived
 * from and is never presented as the original exact definition or catalogue revision.
 *
 * @param origin the catalogue entry the base was instantiated from, when it was: the base's digest is then the entry's (the one a
 *        remote client reads from the instantiation), not the digest of its label-free authored form
 */
public record Derivation(PortableScenario base, Optional<Catalogue.Entry> origin, String name, List<ScenarioExtension.Checkpoint> checkpoints,
        List<ScenarioExtension.ActionInsertion> actions, List<Assertion> assertions, Set<String> restated, boolean restateAll,
        List<InsertionSlot> slots, List<TopicSpec> topics) {
    public Derivation {
        Objects.requireNonNull(base, "base");
        Objects.requireNonNull(origin, "origin");
        Objects.requireNonNull(name, "name");
        checkpoints = List.copyOf(checkpoints);
        actions = List.copyOf(actions);
        assertions = List.copyOf(assertions);
        restated = java.util.Collections.unmodifiableSet(new TreeSet<>(restated));
        slots = List.copyOf(slots);
        topics = List.copyOf(topics);
        if (name.isBlank()) throw new IllegalArgumentException("a derived experiment needs a nonblank name of its own");
    }

    /** Start a derivation of a definition. Name it with {@link Builder#renamed} before building. */
    public static Builder from(PortableScenario base) { return new Builder(base, Optional.empty()); }

    /** Start a derivation of a catalogue entry's definition: the lineage then names the entry's own digest. */
    public static Builder from(Catalogue.Entry base) { return new Builder(base.definition(), Optional.of(base)); }

    public static final class Builder {
        private final PortableScenario base;
        private final Optional<Catalogue.Entry> origin;
        private String name = "";
        private final List<ScenarioExtension.Checkpoint> checkpoints = new ArrayList<>();
        private final List<ScenarioExtension.ActionInsertion> actions = new ArrayList<>();
        private final List<Assertion> assertions = new ArrayList<>();
        private final Set<String> restated = new TreeSet<>();
        private boolean restateAll;
        private final List<InsertionSlot> slots = new ArrayList<>();
        private final List<TopicSpec> topics = new ArrayList<>();

        private Builder(PortableScenario base, Optional<Catalogue.Entry> origin) {
            this.base = Objects.requireNonNull(base, "base");
            this.origin = origin;
        }

        /** The derived experiment's own name: a derivation is never the base under another label. */
        public Builder renamed(String name) { this.name = name; return this; }

        /** Insert steps immediately before the resume of an existing top-level pause. Any step but the workload's own lifecycle. */
        public Builder atCheckpoint(String checkpoint, boolean declareIntervention, Step... steps) {
            checkpoints.add(new ScenarioExtension.Checkpoint(CheckpointRef.of(checkpoint), List.of(steps), declareIntervention));
            return this;
        }

        /** Insert planned actions before or after an existing action; any action, effectful or not. */
        public Builder insertActions(ActionRef anchor, ScenarioExtension.Position position, PlannedAction... planned) {
            actions.add(new ScenarioExtension.ActionInsertion(anchor, position, List.of(planned)));
            return this;
        }

        /** An obligation of the derived experiment itself. */
        public Builder assertThat(Assertion... added) { assertions.addAll(List.of(added)); return this; }

        /** Restate base assertions by name: the derived experiment then judges them, as its own. */
        public Builder restate(String... assertionNames) { restated.addAll(List.of(assertionNames)); return this; }

        /** Restate every base assertion, deliberately and explicitly. */
        public Builder restateAll() { restateAll = true; return this; }

        /** Declare an insertion slot of the derived experiment (an authored revision may; see {@link InsertionSlot}). */
        public Builder declareSlot(InsertionSlot slot) { slots.add(slot); return this; }

        /** Declare a topic the derived cluster adds to the base's (a deliberate change of topology, which only a derivation may make). */
        public Builder withTopic(TopicSpec topic) { topics.add(topic); return this; }

        public Derivation build() {
            return new Derivation(base, origin, name, checkpoints, actions, assertions, restated, restateAll, slots, topics);
        }
    }
}
