// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.StateQueryCodec;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
final class ShareCoordinatorReports {
    static final String FEATURE="scenario.share-coordinator.v1";
    private static CoordinatorDiscoveryReport.Key key(RemoteProto.CoordinatorKeyObservation r){if(!r.hasErrorCode()||!r.hasNode())throw invalid();return new CoordinatorDiscoveryReport.Key(r.getKey(),r.getErrorCode(),r.getNode(),r.getEndpoint());}
    private static ShareCoordinatorReport.Receipt receipt(String actor,RemoteProto.ActorShareCoordinatorReceipt r){if(!r.hasKey()||!r.hasShare()||!r.hasGroup())throw invalid();return new ShareCoordinatorReport.Receipt(actor,ActionRefs.idOf(r.getAction()),StateQueryCodec.shareKey(r.getKey()),r.getTopicId(),key(r.getShare()),key(r.getGroup()));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){var expected=new HashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,RemoteProto.ShareCoordinatorKey>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasShareCoordinatorLookup()&&a.getShareCoordinatorLookup().getActor().equals(owner.getActor()))expected.put(ReportActions.planId(plan,i),a.getShareCoordinatorLookup().getKey());}for(var r:owner.getShareCoordinatorReceiptsList()){var key=expected.remove(ActionRefs.idOf(r.getAction()));if(key==null||!key.equals(r.getKey()))throw invalid();try{studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateShare(owner.getActor(),StateQueryCodec.shareKey(key),receipt(owner.getActor(),r));}catch(IllegalArgumentException bad){throw invalid();}}if(!expected.isEmpty())throw invalid();}
    static Optional<ShareCoordinatorReport> domain(RemoteProto.ActorCompletionReport report){var receipts=new ArrayList<ShareCoordinatorReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getShareCoordinatorReceiptsList())receipts.add(receipt(a.getActor(),r));return receipts.isEmpty()?Optional.empty():Optional.of(new ShareCoordinatorReport(receipts));}
    private static RuntimeException invalid(){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"invalid share coordinator receipt");}
}
