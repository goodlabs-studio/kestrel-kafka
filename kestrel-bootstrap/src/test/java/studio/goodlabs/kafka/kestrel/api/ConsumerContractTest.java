// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import org.junit.jupiter.api.Test;

class ConsumerContractTest {
    @Test void allDefinitions() { ConsumerContractCases.allDefinitions(); }
    @Test void typedContractsAndTarget() { ConsumerContractCases.typedContractsAndTarget(); }
    @Test void validationBeforeProvider() throws Exception { ConsumerContractCases.validationBeforeProvider(); }
    @Test void retentionAndCancellation() throws Exception { ConsumerContractCases.retentionAndCancellation(); }
    @Test void borrowedOpeningRace() throws Exception { ConsumerContractCases.borrowedOpeningRace(); }
}
