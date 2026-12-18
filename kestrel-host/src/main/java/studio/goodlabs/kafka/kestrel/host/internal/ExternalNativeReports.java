// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExternalNativeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApiVersionReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** Reject fabricated completion shape, omitted actions and contradictory runtime or output claims. */
final class ExternalNativeReports {
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasExternalOpen()||a.hasExternalSend()||a.hasExternalFinish()||a.hasProbeApiVersions();}
    private static ExternalNativeReport.Receipt receipt(String actor,RemoteProto.ActorExternalObservation r) {
        if(!r.hasCompleted())throw invalid("missing external completion");
        return new ExternalNativeReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getRuntime(),r.getCompleted(),r.getValuesList(),r.getAcknowledgedValuesList());
    }
    private static ApiVersionReport.Probe probe(String actor,RemoteProto.ActorApiVersionsObservation r) {
        return new ApiVersionReport.Probe(actor,ActionRefs.idOf(r.getAction()),ranges(r));
    }
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        ReportActions.admit(()->ActorReceiptFamilies.external(ReportActions.select(plan,a->a.hasExternalOpen() && a.getExternalOpen().getActor().equals(observed.getActor()) || a.hasExternalSend() && a.getExternalSend().getActor().equals(observed.getActor()) || a.hasExternalFinish() && a.getExternalFinish().getActor().equals(observed.getActor()) || a.hasProbeApiVersions() && a.getProbeApiVersions().getActor().equals(observed.getActor())),observed.getExternalActionsList().stream().map(r->receipt(observed.getActor(),r)).toList(),observed.getApiVersionsList().stream().map(r->probe(observed.getActor(),r)).toList()));
    }
    static Optional<ExternalNativeReport> runtimeDomain(RemoteProto.ActorCompletionReport report) {
        var result=new ArrayList<ExternalNativeReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getExternalActionsList())result.add(receipt(a.getActor(),r));
        return result.isEmpty()?Optional.empty():Optional.of(new ExternalNativeReport(result));
    }
    private static List<ApiVersionReport.Range> ranges(RemoteProto.ActorApiVersionsObservation r){
        var result=new ArrayList<ApiVersionReport.Range>();var seen=new HashSet<Integer>();for(var a:r.getRangesList()){if(!a.hasMinimum()||!a.hasMaximum()||!seen.add(a.getApi()))throw invalid("missing or duplicate API range");result.add(new ApiVersionReport.Range(a.getApi(),a.getMinimum(),a.getMaximum()));}return result;
    }
    static Optional<ApiVersionReport> domain(RemoteProto.ActorCompletionReport report){var result=new ArrayList<ApiVersionReport.Probe>();for(var a:report.getActorsList())for(var p:a.getApiVersionsList())result.add(probe(a.getActor(),p));return result.isEmpty()?Optional.empty():Optional.of(new ApiVersionReport(result));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
