// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;

/** Additive composition of an already bound definition, not a replacement or a second DSL.
 * The output is a new authored definition; base steps, assertions, actor action ids and requirements remain intact.
 * Structural validation is performed by the canonical composition/admission service. */
public record ScenarioExtension(String name, List<Checkpoint> checkpoints, List<Assertion> assertions) {
    public ScenarioExtension {
        Objects.requireNonNull(name, "name");
        checkpoints = List.copyOf(checkpoints);
        assertions = List.copyOf(assertions);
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
}
