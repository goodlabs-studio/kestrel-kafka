// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;

/** An assertion decidable from the backend's event trace alone, such as "the fault was applied exactly once". */
public non-sealed interface ProtocolAssertion extends Assertion {

    AssertionResult evaluate(List<ScenarioEvent> trace);
}
