// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class WireAcksReports {
    private static WireAcksReport.Receipt receipt(String actor,RemoteProto.ActorWireAcksObservation r){if(!r.hasSent())throw invalid("missing sent verdict");return new WireAcksReport.Receipt(actor,r.getActionOrdinal(),r.getSent(),r.hasErrorCode()?OptionalInt.of(r.getErrorCode()):OptionalInt.empty(),r.getTransport());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){var wanted=new HashMap<Integer,RemoteProto.ActorWireAcksProduce>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasWireAcksProduce() && a.getWireAcksProduce().getActor().equals(observed.getActor()))wanted.put(i+1,a.getWireAcksProduce());}for(var r:observed.getWireAcksList()){var a=wanted.remove(r.getActionOrdinal());if(a==null)throw invalid("unexpected acknowledgment receipt");var actual=receipt(observed.getActor(),r);boolean valid=switch(a.getMode()){case ACKS_MODE_ACKED,ACKS_MODE_RECOVERED->actual.sent() && actual.transport().isEmpty() && actual.error().orElse(-1)==0;case ACKS_MODE_SEND_ONLY->actual.sent() && actual.error().isEmpty() && actual.transport().isEmpty();case ACKS_MODE_UNAVAILABLE->actual.error().orElse(0)>0 || !actual.transport().isEmpty();default->false;};if(!valid)throw invalid("wrong acknowledgment outcome");}if(!wanted.isEmpty())throw invalid("missing acknowledgment receipt");}
    static Optional<WireAcksReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<WireAcksReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getWireAcksList())all.add(receipt(a.getActor(),r));return all.isEmpty()?Optional.empty():Optional.of(new WireAcksReport(all));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
