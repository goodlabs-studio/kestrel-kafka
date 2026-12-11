// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class WireAcksReports {
    private static WireAcksReport.Receipt receipt(String actor,RemoteProto.ActorWireAcksObservation r){if(!r.hasSent())throw invalid("missing sent verdict");return new WireAcksReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getSent(),r.hasErrorCode()?OptionalInt.of(r.getErrorCode()):OptionalInt.empty(),r.getTransport());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){var wanted=new HashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,RemoteProto.ActorWireAcksProduce>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasWireAcksProduce() && a.getWireAcksProduce().getActor().equals(observed.getActor()))wanted.put(ReportActions.planId(plan,i),a.getWireAcksProduce());}for(var r:observed.getWireAcksList()){var a=wanted.remove(ActionRefs.idOf(r.getAction()));if(a==null)throw invalid("unexpected acknowledgment receipt");try{var mode=studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.AcksMode.valueOf(a.getMode().name().replace("ACKS_MODE_",""));studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateAcks(a.getActor(),mode,receipt(observed.getActor(),r));}catch(IllegalArgumentException bad){throw invalid("wrong acknowledgment outcome");}}if(!wanted.isEmpty())throw invalid("missing acknowledgment receipt");}
    static Optional<WireAcksReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<WireAcksReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getWireAcksList())all.add(receipt(a.getActor(),r));return all.isEmpty()?Optional.empty():Optional.of(new WireAcksReport(all));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
