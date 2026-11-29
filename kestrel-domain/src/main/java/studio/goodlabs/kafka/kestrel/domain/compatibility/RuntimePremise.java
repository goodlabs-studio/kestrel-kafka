// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.Objects;

/**
 * Something a variant assumes about what actually happens on the wire, checked against the
 * observed event trace after the run (ADR-0007, stage 5). A premise can only confirm or
 * contradict the selection; it never rescues an unsatisfied requirement. A violated premise means
 * the workload did not do what the variant assumed, a defect in the scenario or its workload
 * configuration: {@code Invalid}, not a failure of the property under test.
 */
public sealed interface RuntimePremise {

    /** At least one request of {@code api} was observed at a version within {@code versions}. */
    record ApiVersionObserved(KafkaApiKey api, ApiVersionRange versions) implements RuntimePremise {
        public ApiVersionObserved {
            Objects.requireNonNull(api, "api");
            Objects.requireNonNull(versions, "versions");
        }

        @Override
        public String toString() {
            return "a " + api + " request at version " + versions + " was observed";
        }
    }
}
