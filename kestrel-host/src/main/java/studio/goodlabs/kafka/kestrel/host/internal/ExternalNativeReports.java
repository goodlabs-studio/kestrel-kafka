// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApiVersionReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** Reject fabricated completion shape, omitted actions and contradictory runtime or output claims. */
final class ExternalNativeReports {
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasExternalOpen()||a.hasExternalSend()||a.hasExternalFinish()||a.hasProbeApiVersions();}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        var receipts=new HashMap<Integer,RemoteProto.ActorExternalObservation>();for(var r:observed.getExternalActionsList())if(receipts.put(r.getActionOrdinal(),r)!=null)throw invalid("duplicate external action receipt");
        var probes=new HashMap<Integer,RemoteProto.ActorApiVersionsObservation>();for(var r:observed.getApiVersionsList())if(probes.put(r.getActionOrdinal(),r)!=null)throw invalid("duplicate ApiVersions receipt");
        String runtime=null;
        for(int i=0;i<plan.getActionsCount();i++){
            var a=plan.getActions(i);int ordinal=i+1;String actor;List<String> expected;
            switch(a.getKindCase()){
                case EXTERNAL_OPEN -> {actor=a.getExternalOpen().getActor();if(!actor.equals(observed.getActor()))continue;runtime=a.getExternalOpen().getRuntime();expected=List.of();}
                case EXTERNAL_SEND -> {actor=a.getExternalSend().getActor();expected=a.getExternalSend().getValuesList();}
                case EXTERNAL_FINISH -> {actor=a.getExternalFinish().getActor();expected=a.getExternalFinish().getValuesList();}
                case PROBE_API_VERSIONS -> {var p=a.getProbeApiVersions();if(!p.getActor().equals(observed.getActor()))continue;var r=probes.remove(ordinal);if(r==null)throw invalid("missing ApiVersions receipt");var ranges=ranges(r);if(!new HashSet<>(p.getApisList()).equals(new HashSet<>(ranges.stream().map(ApiVersionReport.Range::api).toList())))throw invalid("wrong API ranges");continue;}
                default -> {continue;}
            }
            if(!actor.equals(observed.getActor()))continue;
            var expectedAcks=a.hasExternalSend() && a.getExternalSend().getRequireAcknowledgments()?expected:List.<String>of();
            var r=receipts.remove(ordinal);if(r==null||!r.hasCompleted()||!r.getCompleted()||runtime==null||!runtime.equals(r.getRuntime())||!expected.equals(r.getValuesList())||!expectedAcks.equals(r.getAcknowledgedValuesList()))throw invalid("external lifecycle or output receipt contradicts declaration");
        }
        if(!receipts.isEmpty()||!probes.isEmpty())throw invalid("unexpected external native receipt");
    }
    private static List<ApiVersionReport.Range> ranges(RemoteProto.ActorApiVersionsObservation r){
        var result=new ArrayList<ApiVersionReport.Range>();var seen=new HashSet<Integer>();for(var a:r.getRangesList()){if(!a.hasMinimum()||!a.hasMaximum()||!seen.add(a.getApi()))throw invalid("missing or duplicate API range");result.add(new ApiVersionReport.Range(a.getApi(),a.getMinimum(),a.getMaximum()));}return result;
    }
    static Optional<ApiVersionReport> domain(RemoteProto.ActorCompletionReport report){var result=new ArrayList<ApiVersionReport.Probe>();for(var a:report.getActorsList())for(var p:a.getApiVersionsList())result.add(new ApiVersionReport.Probe(a.getActor(),p.getActionOrdinal(),ranges(p)));return result.isEmpty()?Optional.empty():Optional.of(new ApiVersionReport(result));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
