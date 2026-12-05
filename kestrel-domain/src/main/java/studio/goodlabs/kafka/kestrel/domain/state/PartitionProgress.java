// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
/** An ordered state frontier and optional positive, partition-attributed request premise. */
public final class PartitionProgress {
    private PartitionProgress(){}
    public static StateRequest request(TopicPartition p){return new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER);}
    public static long end(StateSnapshot snapshot,TopicPartition p){
        var q=request(p);if(snapshot==null || !snapshot.query().equals(q.query()) || !snapshot.guarantee().satisfies(q.minimum()) || snapshot.frontier().isEmpty() || !(snapshot.answer() instanceof StateAnswer.Present a) || !(a.value() instanceof StateValue.PartitionOffsetsValue v) || !v.offsets().containsKey(p))throw new IllegalArgumentException("missing ordered partition offset witness");return v.offsets().get(p).highWatermark();
    }
    public static boolean reached(StateSnapshot prior,StateSnapshot current,TopicPartition p,long expectedEnd,OptionalInt api,OptionalInt broker,List<ScenarioEvent> events){
        long first=end(prior,p),last=end(current,p);long lo=prior.frontier().orElseThrow(),hi=current.frontier().orElseThrow();
        if(hi<lo || last<first || last>expectedEnd || first>expectedEnd)throw new IllegalArgumentException("contradictory partition progress");
        if(last!=expectedEnd)return false;if(api.isEmpty())return true;
        var target=new PartitionReference(new TopicReference.Resolved(p.topic()),p.partition());
        var requests=new HashMap<RequestId,ScenarioEvent.RequestObserved>();
        for(var e:events)if(e instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && r.api().value()==api.getAsInt() && r.broker()==broker.orElseThrow() && !r.partitionsTruncated() && r.partitions().contains(target))requests.put(r.requestId(),r);
        if(api.getAsInt()!=0)return !requests.isEmpty();
        // A durable append can precede the wire response. The retained frontier must include both.
        for(var e:events)if(e instanceof ScenarioEvent.ResponseWritten r && r.sequence()<=hi && requests.containsKey(r.requestId())){
            var req=requests.get(r.requestId());if(req.responseAttributionUnknown()||r.sequence()<=req.sequence())continue;
            if(r.errors().isEmpty())continue;var errors=r.errors().orElseThrow();if(errors.topLevel().map(x->x.value()!=0).orElse(false))continue;
            var entities=errors.completeEntities().orElse(List.of());var selected=entities.stream().filter(x->x.group().isEmpty()&&x.entity().equals(new ResponseErrors.Entity.Partition(target))).toList();
            if(selected.size()==1&&selected.get(0).error().value()==0)return true;
        }return false;
    }
}
