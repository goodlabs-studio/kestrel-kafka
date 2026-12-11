// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Identity and exact extent checks common to both consumer APIs. */
public final class TopicIdFetchAdmission {
    private TopicIdFetchAdmission(){}
    private static void require(boolean ok,String why){if(!ok)throw new IllegalArgumentException(why);}
    public static boolean typed(Action a){return a instanceof WirePartitionRead w && (w.version()==13 || w.version()==16);}
    public static void validate(String topic,Map<ActionId,Action> actions,List<TopicIdFetchReport.Receipt> receipts,List<ProtocolExchangeReport.Metadata> metadata){
        var pending=new HashMap<ActionId,TopicIdFetchReport.Receipt>();for(var r:receipts)require(pending.put(r.action(),r)==null,"duplicate Fetch receipt");
        var ids=new HashMap<String,String>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()){
            if(!typed(entry.getValue()))continue;
            var a=(WirePartitionRead)entry.getValue();var r=pending.remove(entry.getKey());
            require(r!=null && a.actor().equals(r.actor()) && a.partition()==r.partition() && a.expectedError()==r.error(),"missing or foreign exact Fetch receipt");
            if(a.version()==13){
                var source=a.metadata().orElseThrow().id();require(actions.get(source) instanceof WireMetadata,"missing preceding Metadata source");
                var m=(WireMetadata)actions.get(source);
                var matching=metadata.stream().filter(x->x.action().equals(source) && x.actor().equals(m.actor()) && x.topic().equals(topic) && x.error()==0).toList();
                require(matching.size()==1 && r.topicId().equals(matching.get(0).topicId()) && r.extent().isPresent(),"explicit Fetch identity differs");
                var e=r.extent().orElseThrow();
                require((a.expectedHighWatermark().isEmpty() || a.expectedHighWatermark().getAsLong()==e.highWatermark()) && (!a.requireRecords() || e.recordBytes()>0) && a.requiredToken().equals(e.matchedToken()),"explicit Fetch extent differs");
            }else{
                require(r.extent().isEmpty(),"unexpected v16 extent");
                var prior=ids.putIfAbsent(r.actor(),r.topicId());require(prior==null || prior.equals(r.topicId()),"v16 Fetch identity changed");
            }
        }
        require(pending.isEmpty(),"foreign Fetch receipt");
    }
}
