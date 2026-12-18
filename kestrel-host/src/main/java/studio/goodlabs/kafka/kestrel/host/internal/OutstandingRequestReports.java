// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class OutstandingRequestReports {
    static final String FEATURE="scenario.outstanding-request.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasMemberRequest() || a.hasAwaitMemberRequest() || a.hasOpenRawProducer() || a.hasStartRawProduce() || a.hasAwaitRawProduce() || a.hasCheckRawConnection();}
    private static OutstandingRequestReport.Member member(String actor,RemoteProto.ActorMemberReceipt r){if(!r.hasErrorCode())throw invalid("missing member response error");return new OutstandingRequestReport.Member(actor,ActionRefs.idOf(r.getStart()),r.getMember(),r.hasGeneration()?OptionalInt.of(r.getGeneration()):OptionalInt.empty(),r.getErrorCode(),r.getJoinedMember(),r.hasJoinedGeneration()?OptionalInt.of(r.getJoinedGeneration()):OptionalInt.empty());}
    private static OutstandingRequestReport.Raw raw(String actor,RemoteProto.ActorRawProduceReceipt r){if(!r.hasPeerClosed() || !r.hasDisconnectsBefore() || !r.hasDisconnectsObserved() || !r.hasDisconnectsAfter() || !r.hasElapsedMillis())throw invalid("incomplete native raw outcome");return new OutstandingRequestReport.Raw(actor,ActionRefs.idOf(r.getStart()),r.hasResponseError()?OptionalInt.of(r.getResponseError()):OptionalInt.empty(),r.getPeerClosed(),r.getDisconnectsBefore(),r.getDisconnectsObserved(),r.getDisconnectsAfter(),r.getElapsedMillis());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        ReportActions.admit(()->ActorReceiptFamilies.outstanding(ReportActions.select(plan,a->a.hasMemberRequest() && a.getMemberRequest().getActor().equals(observed.getActor()) || a.hasStartRawProduce() && a.getStartRawProduce().getActor().equals(observed.getActor()) || a.hasAwaitRawProduce() && a.getAwaitRawProduce().getActor().equals(observed.getActor())),observed.getMemberReceiptsList().stream().map(r->member(observed.getActor(),r)).toList(),observed.getRawProduceReceiptsList().stream().map(r->raw(observed.getActor(),r)).toList()));
    }
    static Optional<OutstandingRequestReport> domain(RemoteProto.ActorCompletionReport report){var members=new ArrayList<OutstandingRequestReport.Member>();var raw=new ArrayList<OutstandingRequestReport.Raw>();for(var a:report.getActorsList()){for(var r:a.getMemberReceiptsList())members.add(member(a.getActor(),r));for(var r:a.getRawProduceReceiptsList())raw.add(raw(a.getActor(),r));}return members.isEmpty() && raw.isEmpty()?Optional.empty():Optional.of(new OutstandingRequestReport(members,raw));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
