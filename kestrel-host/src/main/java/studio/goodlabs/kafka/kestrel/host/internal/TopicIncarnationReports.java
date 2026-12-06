// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport;

final class TopicIncarnationReports {
    static final String FEATURE="scenario.topic-incarnation.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasWirePartitionRead() && a.getWirePartitionRead().getVersion()==13 || a.hasPollRecords() && a.getPollRecords().getPositionsOnly();}
    static void validateFetch(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report,RemoteProto.ActorObservation owner,RemoteProto.ActorWireFetchObservation receipt){
        int ordinal=receipt.getActionOrdinal();var a=plan.getActions(ordinal-1).getWirePartitionRead();int source=a.getMetadataOrdinal();
        if(source<1 || source>=ordinal || !plan.getActions(source-1).hasWireMetadata())throw invalid("missing preceding Metadata source");
        var m=plan.getActions(source-1).getWireMetadata();
        var ids=report.getActorsList().stream().filter(x->x.getActor().equals(m.getActor())).flatMap(x->x.getWireMetadataList().stream()).filter(x->x.getActionOrdinal()==source && x.getTopic().equals(plan.getTopic()) && x.hasTopicError() && x.getTopicError()==0).toList();
        if(ids.size()!=1 || !a.getActor().equals(owner.getActor()) || !receipt.hasErrorCode() || receipt.getErrorCode()!=a.getExpectedError() || receipt.getPartition()!=a.getPartition() || receipt.getTopicId().size()!=16 || !HexFormat.of().formatHex(receipt.getTopicId().toByteArray()).equals(ids.get(0).getTopicId()) || receipt.getTopicId().equals(com.google.protobuf.ByteString.copyFrom(new byte[16])) || !receipt.hasHighWatermark() || !receipt.hasRecordBytes() || receipt.getRecordBytes()<0 || receipt.getRecordBytes()>1<<20 || a.hasExpectedHighWatermark() && receipt.getHighWatermark()!=a.getExpectedHighWatermark() || a.getRequireRecords() && receipt.getRecordBytes()==0 || !receipt.getMatchedToken().equals(a.getRequiredToken()))throw invalid("explicit topic-ID Fetch receipt differs");
    }
    static Optional<TopicIdFetchReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<TopicIdFetchReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getWireFetchesList())if(r.hasHighWatermark())receipts.add(new TopicIdFetchReport.Receipt(a.getActor(),r.getActionOrdinal(),r.getPartition(),HexFormat.of().formatHex(r.getTopicId().toByteArray()),r.getErrorCode(),r.getHighWatermark(),r.getRecordBytes(),r.getMatchedToken()));return receipts.isEmpty()?Optional.empty():Optional.of(new TopicIdFetchReport(receipts));
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
