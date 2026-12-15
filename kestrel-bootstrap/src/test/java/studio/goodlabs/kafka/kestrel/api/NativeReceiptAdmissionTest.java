// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import org.junit.jupiter.api.Test;

class NativeReceiptAdmissionTest {
    @Test void polls(){NativeReceiptAdmissionCases.polls();}
    @Test void namedTopicOffsetLookups(){NativeReceiptAdmissionCases.namedTopicOffsetLookups();}
    @Test void consumerLifecycle(){NativeReceiptAdmissionCases.consumerLifecycle();}
    @Test void protocolExchanges(){NativeReceiptAdmissionCases.protocolExchanges();}
    @Test void producerOutcomes(){NativeReceiptAdmissionCases.producerOutcomes();}
}
