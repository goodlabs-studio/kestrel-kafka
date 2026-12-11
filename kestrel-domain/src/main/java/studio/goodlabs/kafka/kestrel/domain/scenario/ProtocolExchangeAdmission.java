// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** One semantic contract for exact response observations, independent of protobuf presence. */
public final class ProtocolExchangeAdmission {
    private ProtocolExchangeAdmission(){}
    private static void require(boolean ok,String msg){if(!ok)throw new IllegalArgumentException(msg);}
    public static boolean supports(Action a){return a instanceof WireMetadata || a instanceof TopicAdmin || a instanceof CreateTopics || a instanceof MetadataPipeline || a instanceof WireThrottleProbe || a instanceof NativeTimedProduce || a instanceof WireInitProducerId;}
    private static boolean brokerIds(List<Integer> ids){return ids.size()<=256 && ids.stream().allMatch(i->i>=0) && new HashSet<>(ids).size()==ids.size();}
    private static void metadata(WireMetadata a,ProtocolExchangeReport.Metadata r){
        require(a.retryFreshTransport()==r.transportAttempts().isPresent() && r.transportAttempts().orElse(1)>0 && r.topic().equals(a.topic()) && r.error()==a.expectedTopicError() && r.partitions().size()==a.partitions().size() && !r.brokers().isEmpty() && brokerIds(r.brokers()) && Collections.disjoint(r.brokers(),a.absentBrokers()),"exact Metadata result differs");
        var expected=new HashMap<Integer,MetadataPartition>();for(var p:a.partitions())require(expected.put(p.partition(),p)==null,"duplicate Metadata expectation");
        for(var p:r.partitions()){
            var e=expected.remove(p.partition());require(e!=null && p.leader()>=-1 && p.error()==e.error() && (!e.leader().isPresent() || e.leader().getAsInt()==p.leader()) && brokerIds(p.replicas()) && brokerIds(p.offlineReplicas()) && p.replicas().containsAll(e.requiredReplicas()) && p.offlineReplicas().containsAll(e.requiredOfflineReplicas()),"exact Metadata partition differs");
        }
        require(expected.isEmpty(),"missing Metadata partition");
        require(r.topicId().isEmpty() || r.topicId().matches("[0-9a-f]{32}") && !r.topicId().equals("0".repeat(32)) && r.error()==0 && !r.partitions().isEmpty() && a.version()>=10,"invalid Metadata identity observation");
    }
    private static void admin(Map<String,Verdict> expected,Route route,OptionalInt version,Admin r){
        require(route==r.route() && version.equals(r.version()) && r.verdicts().size()==expected.size(),"topic admin route/version or scope differs");
        for(var v:r.verdicts())require(v.equals(expected.remove(v.topic())),"topic admin verdict differs");
        require(expected.isEmpty(),"missing topic admin verdict");
    }
    private static <T extends Receipt> T take(Map<ActionId,Receipt> receipts,ActionId i,String actor,Class<T> type){var r=receipts.remove(i);require(type.isInstance(r) && actor.equals(r.actor()),"missing or foreign protocol receipt "+i);return type.cast(r);}
    public static void validate(Map<ActionId,Action> actions,Optional<ProtocolExchangeReport> report){
        var remaining=new HashMap<ActionId,Receipt>();for(var r:report.map(ProtocolExchangeReport::receipts).orElse(List.of()))remaining.put(r.action(),r);
        var pending=new HashMap<String,List<Integer>>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()){
            var i=entry.getKey();var action=entry.getValue();
            if(action instanceof WireMetadata a)metadata(a,take(remaining,i,a.actor(),ProtocolExchangeReport.Metadata.class));
            else if(action instanceof CreateTopics a){var expected=new HashMap<String,Verdict>();for(var t:a.topics())expected.put(t.topic(),new Verdict(t.topic(),t.expectedError(),Optional.empty()));admin(expected,Route.NATIVE,OptionalInt.empty(),take(remaining,i,a.actor(),Admin.class));}
            else if(action instanceof TopicAdmin a){var expected=new HashMap<String,Verdict>();for(var t:a.resources())expected.put(t.topic(),new Verdict(t.topic(),t.expectedError(),a.kind()==TopicAdminKind.DESCRIBE_CONFIG?Optional.of(t.configValue()):Optional.empty()));admin(expected,Route.valueOf(a.route().name()),a.version(),take(remaining,i,a.actor(),Admin.class));}
            else if(action instanceof MetadataPipeline a){var r=take(remaining,i,a.actor(),Pipeline.class);var p=pending.getOrDefault(a.actor(),List.of());switch(a.mode()){
                case SEND -> {require(p.isEmpty() && r.quiet().isEmpty() && r.responses().isEmpty() && r.sent().size()==a.topics().size() && r.sent().stream().allMatch(c->c>0) && new HashSet<>(r.sent()).size()==r.sent().size(),"invalid pipeline send");pending.put(a.actor(),r.sent());}
                case QUIET -> require(!p.isEmpty() && r.quiet().orElse(false) && r.responses().isEmpty() && r.sent().isEmpty(),"invalid pipeline quiet");
                case DRAIN -> {require(p.size()==a.topics().size() && r.quiet().isEmpty() && r.sent().isEmpty() && r.responses().size()==p.size(),"invalid pipeline drain");for(int j=0;j<p.size();j++)require(r.responses().get(j).equals(new Response(p.get(j),a.topics().get(j))),"pipeline correlation or body mismatch");pending.remove(a.actor());}
            }}
            else if(action instanceof WireThrottleProbe a){var r=take(remaining,i,a.actor(),Throttle.class);require(r.millis()>=0 && a.expectedMillis().orElse(r.millis())==r.millis(),"unexpected throttle observation");}
            else if(action instanceof NativeTimedProduce a){var r=take(remaining,i,a.actor(),TimedProduce.class);require(r.elapsedNanos()>=a.minimumMillis()*1_000_000L && r.elapsedNanos()<a.timeoutMillis()*1_000_000L && (a.maximumExclusiveMillis().isEmpty() || r.elapsedNanos()<a.maximumExclusiveMillis().getAsInt()*1_000_000L) && r.offset()>=0 && r.observedThrottles().size()<=64 && r.observedThrottles().stream().allMatch(x->x>0) && (a.observedThrottleMillis().isEmpty() || r.observedThrottles().contains(a.observedThrottleMillis().getAsInt())),"invalid native timing observation");}
            else if(action instanceof WireInitProducerId a){var r=take(remaining,i,a.actor(),InitIdentity.class);require(r.producerId()>=0 && r.version()==a.version(),"invalid producer identity observation");}
        }
        require(remaining.isEmpty() && pending.isEmpty(),"foreign protocol receipt or unfinished pipeline");
    }
}
