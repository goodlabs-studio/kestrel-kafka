// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import org.junit.jupiter.api.Test;

class ExternalRunTest {
    @Test void receipts(){ExternalRunCases.receipts();}
    @Test void managedExecution() throws Exception {ExternalRunCases.managedExecution();}
    @Test void readsAreJudgedFromTheReport() throws Exception {ExternalRunCases.readsAreJudgedFromTheReport();}
    @Test void authoredDefinitionsCannotOmitTheirJudgedObservations() throws Exception {ExternalRunCases.authoredDefinitionsCannotOmitTheirJudgedObservations();}
    @Test void aCompletionBeforeTheDeclaredIntervalsHavePassedIsRefusedWhateverItReports() throws Exception {ExternalRunCases.aCompletionBeforeTheDeclaredIntervalsHavePassedIsRefusedWhateverItReports();}
    @Test void execution() throws Exception {ExternalRunCases.execution();}
}
