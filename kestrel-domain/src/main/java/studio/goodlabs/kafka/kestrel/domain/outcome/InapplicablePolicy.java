// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

/**
 * Whether an {@link ScenarioOutcome.Inapplicable} result fails the build. Configured separately
 * from {@link SuitePolicy}, because "the simulator cannot do this" and "this scenario does not
 * apply to this Kafka" are different facts. Either way the result keeps its own status.
 */
public enum InapplicablePolicy {
    INAPPLICABLE_IS_SKIP,
    INAPPLICABLE_IS_FAILURE
}
