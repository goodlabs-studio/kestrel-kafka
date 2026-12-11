// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.NativeConsumerAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.*;

final class NativeConsumerReports {
    private NativeConsumerReports() {}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation o){
        var id=o.getActor();
        ReportActions.admit(()->NativeConsumerAdmission.validate(ReportActions.select(plan,a->switch(a.getKindCase()){
            case POLL_RECORDS -> a.getPollRecords().getActor().equals(id) && plan.getActorsList().stream().anyMatch(x->x.getId().equals(id) && switch(x.getRole()){case WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER,WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER,WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER->true;default->false;});
            case POLL_NATIVE -> a.getPollNative().getActor().equals(id);
            case POLL_TOPIC_RECORDS -> a.getPollTopicRecords().getActor().equals(id);
            case COMMIT_CONSUMED -> a.getCommitConsumed().getActor().equals(id);
            case COMMIT_RECORD -> a.getCommitRecord().getActor().equals(id);
            case NATIVE_LIST_OFFSET -> a.getNativeListOffset().getActor().equals(id);
            case START_POLL_WINDOW -> a.getStartPollWindow().getActor().equals(id);
            case JOIN_POLL_WINDOW -> a.getJoinPollWindow().getActor().equals(id);
            case AWAIT_DIRECT_FETCH -> a.getAwaitDirectFetch().getActor().equals(id);
            case RESET_ABANDONABLE_POLL -> a.getResetAbandonablePoll().getActor().equals(id);
            case AWAIT_DISCOVERY -> a.getAwaitDiscovery().getActor().equals(id);
            case CHECK_CONSUMER_ERRORS -> a.getCheckConsumerErrors().getActor().equals(id);
            default -> false;
        }),domain(RemoteProto.ActorCompletionReport.newBuilder().addActors(o).build())));
    }
    static Optional<NativeConsumerReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<Receipt>();var terminal=new LinkedHashMap<String,List<String>>();
        for(var o:report.getActorsList()){
            var id=o.getActor();
            for(var r:o.getNativePollsList())receipts.add(new Poll(id,ActionRefs.idOf(r.getAction()),r.getRecordsList().stream().map(x->new NativeConsumerReport.Record(x.getPartition(),x.getOffset(),x.getValue())).toList(),r.getErrorsList(),r.getKafkaErrorCodesList()));
            for(var r:o.getTopicPollsList())receipts.add(new TopicPoll(id,ActionRefs.idOf(r.getAction()),r.getRecordsList().stream().map(x->{present(x.hasOffset());return new TopicRecord(x.getTopic(),x.getPartition(),x.getOffset(),x.getValue());}).toList(),r.getErrorsList()));
            for(var i:o.getCompletedCommitList())receipts.add(new Commit(id,ActionRefs.idOf(i)));
            for(var r:o.getCommittedRecordsList()){present(r.hasOffset());receipts.add(new SelectedCommit(id,ActionRefs.idOf(r.getAction()),r.getPartition(),r.getOffset()));}
            for(var r:o.getNativeListOffsetsList()){present(r.hasOffset());receipts.add(new ListOffset(id,ActionRefs.idOf(r.getAction()),r.getPartition(),r.getOffset()));}
            for(var r:o.getPollWindowsList())receipts.add(new Window(id,ActionRefs.idOf(r.getJoin()),ActionRefs.idOf(r.getStart()),r.getElapsedMillis(),r.getPolls()));
            for(var r:o.getFetchStartsList()){present(r.hasWritten());receipts.add(new FetchStart(id,ActionRefs.idOf(r.getAction()),r.getWritten(),r.getPollCalls()));}
            for(var r:o.getResetPollsList())receipts.add(new Reset(id,ActionRefs.idOf(r.getAction()),r.getSocketsReset(),r.getPollPending(),r.getJoined()));
            for(var r:o.getDiscoveryList())receipts.add(new Discovery(id,ActionRefs.idOf(r.getAction()),r.getMetadataReads(),r.hasPendingProduce()?Optional.of(r.getPendingProduce()):Optional.empty()));
            for(var r:o.getConsumerErrorsList())receipts.add(new Errors(id,ActionRefs.idOf(r.getAction()),r.getErrorsList().stream().map(x->new NativeConsumerReport.Error(x.getMessage(),x.hasKafkaCode()?OptionalInt.of(x.getKafkaCode()):OptionalInt.empty(),x.hasRetriable()?Optional.of(x.getRetriable()):Optional.empty())).toList()));
            if(o.getConsumerErrorsCount()!=0)terminal.put(id,o.getErrorsList());
        }
        return receipts.isEmpty()?Optional.empty():Optional.of(new NativeConsumerReport(receipts,terminal));
    }
    private static void present(boolean condition){if(!condition)throw new IllegalArgumentException("missing native consumer wire field");}
}
