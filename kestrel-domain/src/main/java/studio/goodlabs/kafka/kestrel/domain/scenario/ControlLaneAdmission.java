// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Validates snapshots taken at the declared action; later observations cannot satisfy an earlier action. */
public final class ControlLaneAdmission {
    private ControlLaneAdmission(){}
    private static void require(boolean ok,String why){if(!ok)throw new IllegalArgumentException(why);}
    public static boolean supports(Action a){return a instanceof QueueProduce || a instanceof AwaitAcks || a instanceof NoAcks || a instanceof AwaitAssignment || a instanceof BindPartition || a instanceof AwaitValues || a instanceof CheckRevocations || a instanceof FinalizedFeature || a instanceof ProcessOne;}
    private static <T extends Receipt> T take(Map<ActionId,Receipt> remaining,ActionId i,Class<T> type){var r=remaining.remove(i);require(type.isInstance(r),"missing or foreign control receipt "+i);return type.cast(r);}
    static int resolve(Partition p,Map<String,Integer> bindings){if(p instanceof Fixed f)return f.partition();var v=bindings.get(((Bound)p).name());require(v!=null,"missing prior partition binding");return v;}
    private record Queued(int partition,String value){}
    /** Return resolved partitions at each bound ProduceAttempt; callers must not resolve an earlier attempt using a later binding. */
    public static Map<ActionId,Integer> validate(String topic,Map<String,String> inputs,Map<ActionId,Action> actions,List<Receipt> receipts){
        return validate(topic,inputs,actions,receipts,true);
    }
    /**
     * As {@link #validate(String,Map,Map,List)}; with {@code complete} false the actions are only a prefix of a plan being reported one action at a
     * time, so sends still queued at its end are not yet an undrained scope (the whole plan is validated again, complete, when it ends).
     */
    public static Map<ActionId,Integer> validate(String topic,Map<String,String> inputs,Map<ActionId,Action> actions,List<Receipt> receipts,boolean complete){
        var remaining=new HashMap<ActionId,Receipt>();for(var r:receipts)require(remaining.put(r.action(),r)==null,"duplicate control receipt");
        // The control lane completes actions in plan order, so its receipts are reported in plan order.
        var position=new HashMap<ActionId,Integer>();for(var id:actions.keySet())position.put(id,position.size());
        int previousAt=-1;for(var r:receipts){var at=position.get(r.action());require(at!=null && at>previousAt,"unordered or foreign control receipts");previousAt=at;}
        var bound=new HashMap<String,Integer>();var resolved=new HashMap<ActionId,Integer>();var queued=new HashMap<String,List<Queued>>();
        for(var e:new LinkedHashMap<>(actions).entrySet()){
            var i=e.getKey();var action=e.getValue();
            if(action instanceof QueueProduce a){var q=queued.computeIfAbsent(a.actor(),x->new ArrayList<>());for(var r:a.records())q.add(new Queued(resolve(r.partition(),bound),r.value()));}
            else if(action instanceof AwaitAcks a){var r=take(remaining,i,Acknowledged.class);var q=queued.remove(a.actor());require(a.actor().equals(r.actor()) && q!=null && q.size()==r.callbacks().size(),"queued callback scope differs");for(int j=0;j<q.size();j++){var want=q.get(j);var got=r.callbacks().get(j);require(got.partition()==want.partition() && got.value().equals(want.value()) && got.error().isEmpty(),"queued callback differs");}}
            else if(action instanceof NoAcks a){var r=take(remaining,i,Quiet.class);require(a.actor().equals(r.actor()) && queued.containsKey(a.actor()) && r.completions()==0 && r.elapsedNanos()>=a.durationMillis()*1_000_000L,"quiet callback interval differs");}
            else if(action instanceof AwaitAssignment a){var r=take(remaining,i,ControlLaneReport.Assignment.class);var expected=new HashMap<String,Integer>();for(var m:a.assignments())expected.put(m.actor(),m.count());var seen=new HashSet<Integer>();for(var m:r.members()){var count=expected.remove(m.actor());require(count!=null && count==m.partitions().size(),"assignment actor/count differs");for(var p:m.partitions())require(p>=0 && seen.add(p),"overlapping or invalid assignment");}require(expected.isEmpty() && seen.equals(new HashSet<>(a.partitions())),"incomplete assignment");}
            else if(action instanceof BindPartition a){var r=take(remaining,i,PartitionBinding.class);require(a.actor().equals(r.actor()) && a.name().equals(r.name()) && r.owned().size()==1 && r.owned().get(0)>=0 && bound.putIfAbsent(a.name(),r.owned().get(0))==null,"invalid partition binding");}
            else if(action instanceof AwaitValues a){var r=take(remaining,i,Values.class);require(a.actor().equals(r.actor()) && (a.exact()?r.values().equals(a.values()) && r.errors().isEmpty():r.values().containsAll(a.values())),"consumer values differ");}
            else if(action instanceof CheckRevocations a){var r=take(remaining,i,Revocations.class);var expected=a.events().stream().map(event->event.stream().map(p->resolve(p,bound)).sorted().toList()).toList();require(a.actor().equals(r.actor()) && expected.equals(r.events()),"revocation callbacks differ");}
            else if(action instanceof FinalizedFeature a){var r=take(remaining,i,Feature.class);require(a.feature().equals(r.name()) && a.level()==r.level(),"finalized feature differs");}
            else if(action instanceof ProcessOne a){var r=take(remaining,i,Processed.class);require(a.actor().equals(r.actor()) && r.inputTopic().equals(inputs.get(a.actor())) && r.inputPartition()==0 && r.inputOffset()>=0 && a.input().equals(r.input()) && topic.equals(r.outputTopic()) && r.outputPartition()==0 && r.outputOffset()>=0 && a.output().equals(r.output()),"group transaction record differs");}
            else if(action instanceof ProduceAttempt a && a.record().partition() instanceof Bound)resolved.put(i,resolve(a.record().partition(),bound));
        }
        require(remaining.isEmpty() && (!complete || queued.isEmpty()),"foreign control receipt or undrained callbacks");return Map.copyOf(resolved);
    }
}
