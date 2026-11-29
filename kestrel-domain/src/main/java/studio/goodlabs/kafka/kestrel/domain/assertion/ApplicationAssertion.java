// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;

/**
 * An assertion about what the application did, such as "no record was committed twice". It
 * needs the workload's own observations in addition to the backend trace.
 */
public non-sealed interface ApplicationAssertion extends Assertion {

    AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations workload);
}
