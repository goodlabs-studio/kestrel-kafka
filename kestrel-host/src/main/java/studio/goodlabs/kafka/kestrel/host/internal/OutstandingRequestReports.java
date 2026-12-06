// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class OutstandingRequestReports {
    static final String FEATURE="scenario.outstanding-request.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasMemberRequest() || a.hasAwaitMemberRequest() || a.hasOpenRawProducer() || a.hasStartRawProduce() || a.hasAwaitRawProduce() || a.hasCheckRawConnection();}
    private static OutstandingRequestReport.Member member(String actor,RemoteProto.ActorMemberReceipt r){if(!r.hasErrorCode())throw invalid("missing member response error");return new OutstandingRequestReport.Member(actor,r.getStartOrdinal(),r.getMember(),r.hasGeneration()?OptionalInt.of(r.getGeneration()):OptionalInt.empty(),r.getErrorCode(),r.getJoinedMember(),r.hasJoinedGeneration()?OptionalInt.of(r.getJoinedGeneration()):OptionalInt.empty());}
    private static OutstandingRequestReport.Raw raw(String actor,RemoteProto.ActorRawProduceReceipt r){if(!r.hasPeerClosed() || !r.hasDisconnectsBefore() || !r.hasDisconnectsObserved() || !r.hasDisconnectsAfter() || !r.hasElapsedMillis())throw invalid("incomplete native raw outcome");return new OutstandingRequestReport.Raw(actor,r.getStartOrdinal(),r.hasResponseError()?OptionalInt.of(r.getResponseError()):OptionalInt.empty(),r.getPeerClosed(),r.getDisconnectsBefore(),r.getDisconnectsObserved(),r.getDisconnectsAfter(),r.getElapsedMillis());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        var memberRequests=new HashMap<Integer,RemoteProto.ActorMemberRequest>();var rawRequests=new HashMap<Integer,RemoteProto.ActorStartRawProduce>();var rawExpectations=new HashMap<Integer,RemoteProto.ActorAwaitRawProduce>();var actor=observed.getActor();
        for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasMemberRequest() && a.getMemberRequest().getActor().equals(actor))memberRequests.put(i+1,a.getMemberRequest());if(a.hasStartRawProduce() && a.getStartRawProduce().getActor().equals(actor))rawRequests.put(i+1,a.getStartRawProduce());if(a.hasAwaitRawProduce() && a.getAwaitRawProduce().getActor().equals(actor))rawExpectations.put(a.getAwaitRawProduce().getStartOrdinal(),a.getAwaitRawProduce());}
        for(var r:observed.getMemberReceiptsList()){var expected=memberRequests.remove(r.getStartOrdinal());if(expected==null)throw invalid("unexpected member receipt");var m=member(actor,r);if(m.error()!=expected.getExpectedError() || m.generation().isPresent()!=(expected.getOperation()==RemoteProto.MemberOperation.MEMBER_OPERATION_HEARTBEAT) || m.joinedGeneration().isPresent()!=(expected.getOperation()==RemoteProto.MemberOperation.MEMBER_OPERATION_JOIN && expected.getExpectedError()==0))throw invalid("member result differs from declared operation");}
        for(var r:observed.getRawProduceReceiptsList()){var start=rawRequests.remove(r.getStartOrdinal());var expected=rawExpectations.remove(r.getStartOrdinal());if(start==null || expected==null)throw invalid("unexpected native raw receipt");var result=raw(actor,r);if(result.elapsedMillis()>=start.getTimeoutMillis() || !result.peerClosed() && result.responseError().orElse(-1)!=expected.getResponseError())throw invalid("raw result differs from bounded outcome policy");}
        if(!memberRequests.isEmpty() || !rawRequests.isEmpty() || !rawExpectations.isEmpty())throw invalid("missing outstanding request receipts");
    }
    static Optional<OutstandingRequestReport> domain(RemoteProto.ActorCompletionReport report){var members=new ArrayList<OutstandingRequestReport.Member>();var raw=new ArrayList<OutstandingRequestReport.Raw>();for(var a:report.getActorsList()){for(var r:a.getMemberReceiptsList())members.add(member(a.getActor(),r));for(var r:a.getRawProduceReceiptsList())raw.add(raw(a.getActor(),r));}return members.isEmpty() && raw.isEmpty()?Optional.empty():Optional.of(new OutstandingRequestReport(members,raw));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
