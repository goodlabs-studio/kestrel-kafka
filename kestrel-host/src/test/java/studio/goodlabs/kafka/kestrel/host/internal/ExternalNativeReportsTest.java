// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

class ExternalNativeReportsTest {
    @Test void successfulInputIsNotAnAcknowledgmentUnlessRequiredAndReported() {
        var plan=ActorWorkload.newBuilder()
            .addActions(ActorAction.newBuilder().setId("#1").setExternalOpen(ActorExternalOpen.newBuilder().setTimeoutMillis(1000).setRole(ExternalNativeRole.EXTERNAL_NATIVE_ROLE_PRODUCER).setActor("writer").setRuntime("sarama:3.6-profile")))
            .addActions(ActorAction.newBuilder().setId("#2").setExternalSend(ActorExternalSend.newBuilder().setTimeoutMillis(1000).setActor("writer").addValues("r0").setRequireAcknowledgments(true)))
            .addActions(ActorAction.newBuilder().setId("#3").setExternalFinish(ActorExternalFinish.newBuilder().setTimeoutMillis(1000).setActor("writer"))).build();
        var opened=ActorExternalObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setRuntime("sarama:3.6-profile").setCompleted(true).build();
        var sent=opened.toBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).addValues("r0").addAcknowledgedValues("r0").build();
        var finished=opened.toBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).build();
        var observation=ActorObservation.newBuilder().setActor("writer").addExternalActions(opened).addExternalActions(sent).addExternalActions(finished).build();
        assertDoesNotThrow(()->ExternalNativeReports.validate(plan,observation));
        var projected=ExternalNativeReports.runtimeDomain(ActorCompletionReport.newBuilder().addActors(observation).build()).orElseThrow();
        assertEquals(java.util.List.of("r0"),projected.receipts().get(1).acknowledgedValues());
        assertEquals("sarama:3.6-profile",projected.receipts().get(1).runtime());
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setExternalActions(1,sent.toBuilder().clearAcknowledgedValues()).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setExternalActions(1,sent.toBuilder().clearCompleted()).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setExternalActions(1,sent.toBuilder().setRuntime("other")).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setExternalActions(1,sent.toBuilder().setValues(0,"r1")).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().addExternalActions(finished).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().clearExternalActions().build()));
        var submissionOnly=plan.toBuilder().setActions(1,plan.getActions(1).toBuilder().setExternalSend(plan.getActions(1).getExternalSend().toBuilder().setRequireAcknowledgments(false))).build();
        assertDoesNotThrow(()->ExternalNativeReports.validate(submissionOnly,observation.toBuilder().setExternalActions(1,sent.toBuilder().clearAcknowledgedValues()).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(submissionOnly,observation));
    }
    @Test void versionReceiptsRequireEveryDeclaredRange() {
        var plan=ActorWorkload.newBuilder().addActions(ActorAction.newBuilder().setId("#1").setProbeApiVersions(ActorProbeApiVersions.newBuilder().setTimeoutMillis(1000).setActor("wire").addApis(0))).build();
        var range=ApiVersionRangeObservation.newBuilder().setApi(0).setMinimum(0).setMaximum(12).build();
        var probe=ActorApiVersionsObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addRanges(range).build();
        var observation=ActorObservation.newBuilder().setActor("wire").addApiVersions(probe).build();
        assertDoesNotThrow(()->ExternalNativeReports.validate(plan,observation));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().clearApiVersions().build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setApiVersions(0,probe.toBuilder().setRanges(0,range.toBuilder().clearMinimum())).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setApiVersions(0,probe.toBuilder().setRanges(0,range.toBuilder().setApi(1))).build()));
        assertThrows(RuntimeException.class,()->ExternalNativeReports.validate(plan,observation.toBuilder().setApiVersions(0,probe.toBuilder().addRanges(range)).build()));
    }
}
