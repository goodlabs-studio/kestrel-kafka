// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import org.junit.jupiter.api.Test;

class ReceiptAdmissionTest {
    @Test void batchAndDeparture(){ReceiptAdmissionCases.batchAndDeparture();}
    @Test void overlapping(){ReceiptAdmissionCases.overlapping();}
    @Test void keyed(){ReceiptAdmissionCases.keyed();}
    @Test void coordinator(){ReceiptAdmissionCases.coordinator();}
    @Test void external(){ReceiptAdmissionCases.external();}
    @Test void epoch(){ReceiptAdmissionCases.epoch();}
    @Test void namedTopicEpochs(){ReceiptAdmissionCases.namedTopicEpochs();}
    @Test void outstanding(){ReceiptAdmissionCases.outstanding();}
    @Test void transaction(){ReceiptAdmissionCases.transaction();}
    @Test void catalogue(){ReceiptAdmissionCases.catalogue();}
}
