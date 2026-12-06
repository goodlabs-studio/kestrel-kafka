// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.OffsetDepartureReport;
final class OffsetDepartureReports {
    static final String FEATURE="scenario.offset-departure.v1";
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        var expected=new HashMap<Integer,RemoteProto.ActorOffsetRequest>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasOffsetRequest()&&a.getOffsetRequest().getActor().equals(owner.getActor())&&a.getOffsetRequest().getMode()!=RemoteProto.OffsetMode.OFFSET_MODE_START_COMMIT)expected.put(i+1,a.getOffsetRequest());}
        for(var r:owner.getOffsetReceiptsList()){var a=expected.remove(r.getActionOrdinal());if(a==null||!r.getGroup().equals(a.getGroup()))throw invalid();switch(a.getMode()){
            case OFFSET_MODE_DEPART -> {if(r.hasErrorCode()||r.hasOffset()||r.getDepartedStartOrdinal()!=a.getStartOrdinal())throw invalid();}
            case OFFSET_MODE_FETCH -> {if(!r.hasErrorCode()||!r.hasOffset()||r.getOffset()!=a.getOffset()||r.getDepartedStartOrdinal()!=0||r.getErrorCode()!=0 && !(a.getOffset()==-1&&r.getErrorCode()==69))throw invalid();}
            case OFFSET_MODE_COMMIT -> {if(!r.hasErrorCode()||r.getErrorCode()!=a.getErrorCode()||r.hasOffset()||r.getDepartedStartOrdinal()!=0)throw invalid();}
            default -> throw invalid();}}
        if(!expected.isEmpty())throw invalid();
    }
    static Optional<OffsetDepartureReport> domain(RemoteProto.ActorCompletionReport report){var receipts=new ArrayList<OffsetDepartureReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getOffsetReceiptsList())receipts.add(new OffsetDepartureReport.Receipt(a.getActor(),r.getActionOrdinal(),r.getGroup(),r.hasErrorCode()?OptionalInt.of(r.getErrorCode()):OptionalInt.empty(),r.hasOffset()?OptionalLong.of(r.getOffset()):OptionalLong.empty(),r.getDepartedStartOrdinal()));return receipts.isEmpty()?Optional.empty():Optional.of(new OffsetDepartureReport(receipts));}
    private static RuntimeException invalid(){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"offset departure receipt differs from exact action");}
}
