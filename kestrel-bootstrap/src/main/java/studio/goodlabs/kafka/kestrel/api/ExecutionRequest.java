// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * One execution as a value: definition x target x binding x policy. It holds no resources and is what
 * {@link Kestrel.ScenarioAccess#preflight preflight} judges and {@link Kestrel.ScenarioAccess#start start} executes.
 *
 * <p>Build it through the typed drafts ({@link #of(PortableScenario)}, {@link #of(Catalogue.Entry)},
 * {@link #of(NativeDefinition)}), which leave a combination of definition and binding that cannot be executed unrepresentable
 * where the types can say so. A request assembled by hand that falls in such a combination, an external definition with no
 * binding for example, is not an exception: preflight reports it and a run started from it ends {@code Invalid}.
 */
public sealed interface ExecutionRequest {
    DefinitionSource definition();
    ExecutionTarget target();
    RunPolicy policy();

    /** A run whose lifecycle KESTREL drives to the end: there is no consumer control loop. */
    record Hosted<R extends WorkloadObservations>(DefinitionSource definition, ExecutionTarget target, HostedBinding<R> binding,
            RunPolicy policy) implements ExecutionRequest {
        public Hosted {
            Objects.requireNonNull(definition, "definition");
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(policy, "policy");
        }
    }

    /** Advanced mode: the consumer drives the control lane through the {@link ExternalRun} that starting it returns. */
    record External(DefinitionSource.Portable definition, ExecutionTarget target, ExternalWorkloadBinding binding,
            RunPolicy policy) implements ExecutionRequest {
        public External {
            Objects.requireNonNull(definition, "definition");
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(policy, "policy");
        }
    }

    /**
     * A draft of a catalogue entry. The entry is checked against the catalogue's own registration of its exact revision when the
     * definition source is built ({@link DefinitionSource.Portable}), so the run's provenance can name that revision and its bound arguments.
     */
    static Draft.Portable of(Catalogue.Entry entry) {
        return new Draft.Portable(new DefinitionSource.Portable(entry.definition(), Optional.of(entry)), null, RunPolicy.defaults());
    }

    /** A draft of a portable definition built by hand; its provenance carries no revision. */
    static Draft.Portable of(PortableScenario definition) {
        return new Draft.Portable(new DefinitionSource.Portable(definition, Optional.empty()), null, RunPolicy.defaults());
    }

    /** A draft of a Java-only native definition. */
    static <R extends WorkloadObservations> Draft.Native<R> of(NativeDefinition<R> definition) {
        return new Draft.Native<>(new DefinitionSource.Native<>(definition), null, RunPolicy.defaults());
    }
}
