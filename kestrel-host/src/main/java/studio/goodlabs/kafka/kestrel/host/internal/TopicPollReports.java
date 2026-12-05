// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** Validate exact per-topic-partition deliveries independently of consumer adapter verdict. */
final class TopicPollReports {
    private record Position(String topic,int partition) {}
    private static Map<Position,List<RemoteProto.TopicOffsetValue>> grouped(List<RemoteProto.TopicOffsetValue> records){
        var out=new HashMap<Position,List<RemoteProto.TopicOffsetValue>>();
        for(var r:records){if(r.getTopic().isBlank() || r.getPartition()<0 || !r.hasOffset() || r.getOffset()<0)throw invalid("invalid topic record observation");out.computeIfAbsent(new Position(r.getTopic(),r.getPartition()),k->new ArrayList<>()).add(r);}
        return out;
    }
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation observation){
        var expected=new HashMap<Integer,RemoteProto.ActorPollTopicRecords>();
        for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasPollTopicRecords() && a.getPollTopicRecords().getActor().equals(observation.getActor()))expected.put(i+1,a.getPollTopicRecords());}
        for(var actual:observation.getTopicPollsList()){
            var wanted=expected.remove(actual.getActionOrdinal());
            if(wanted==null || actual.getRecordsCount()!=wanted.getRecordsCount() || actual.getErrorsCount()>4096 || actual.getErrorsList().stream().anyMatch(String::isBlank) || !wanted.getTolerateErrors() && actual.getErrorsCount()!=0 || !grouped(actual.getRecordsList()).equals(grouped(wanted.getRecordsList())))throw invalid("topic poll differs from declared exact delivery");
        }
        if(!expected.isEmpty())throw invalid("missing topic poll observations");
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
