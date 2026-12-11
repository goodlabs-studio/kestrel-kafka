// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import org.junit.jupiter.api.Test;

class NativeActorSupportTest {
    @Test void actualVocabularyIsExplicit() { NativeActorSupportCases.catalogue(); }
    @Test void unsupportedBehaviourIsRefusedWithItsReason() { NativeActorSupportCases.refusalsAreExplicit(); }
    @Test void identityBesideQueuedWorkReachesExactlyOnePlan() { NativeActorSupportCases.identityIsEstablishedBesideQueuedWorkForExactlyOnePlan(); }
    @Test void aRequiredReadReceiptTheExecutorCannotProduceIsRefused() { NativeActorSupportCases.readReceiptsTheExecutorCannotProduceAreRefused(); }
    @Test void aRequiredWireResponseReceiptTheExecutorCannotProduceIsRefused() { NativeActorSupportCases.wireResponsesTheExecutorCannotProduceAreRefused(); }
    @Test void kfakeRestrictionsApplyOnlyToKfake() { NativeActorSupportCases.kfakeRestrictionsAreScopedToKfake(); }
    @Test void everyKfakeQualificationBlockerNamesItsTrackingIssue() { NativeActorSupportCases.kfakeQualificationBlockersNameTheirIssue(); }
}
