// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * Which catalogue plans an exhaustive qualification sweep runs. A plan is an exact (id, revision), never an id: two admitted revisions of
 * one id are two plans, each carrying its own definition. The Java sweep and the remote-host sweep both select through here, so neither can
 * collapse revisions or run one revision's definition for another.
 */
final class AdmittedPlans {
    private AdmittedPlans() {}

    /** One exact revision to qualify, with the definition of that revision. */
    record Plan(Catalogue.Reference reference, PortableScenario definition) {
        String label() { return reference.id() + "@" + reference.revision(); }
    }

    /** Every entry of the catalogue that has an actor workload and that {@code admitted} accepts, one plan per registered revision. */
    static List<Plan> of(List<Catalogue.Entry> catalogue, Predicate<Catalogue.Entry> admitted) {
        return catalogue.stream().filter(e -> e.actorWorkload().isPresent()).filter(admitted)
                .map(e -> new Plan(new Catalogue.Reference(e.id(), e.revision()), e.definition())).toList();
    }

    static List<Plan> of(Predicate<Catalogue.Entry> admitted) {
        return of(Catalogue.list(), admitted);
    }
}
