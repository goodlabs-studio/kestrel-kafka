// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import org.junit.jupiter.api.Test;

class ControlReceiptAdmissionTest {
    @Test void controlLane(){ControlReceiptAdmissionCases.controlLane();}
    @Test void fetch(){ControlReceiptAdmissionCases.fetch();}
    @Test void namedReads(){ControlReceiptAdmissionCases.namedReads();}
}
