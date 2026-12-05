// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import org.junit.jupiter.api.Test;
class LiveTopologyContractTest {
    @Test void liveTopologyEvidenceRejectsInvalidAndIncompletePremises(){LiveTopologyContractChecks.run();}
}
