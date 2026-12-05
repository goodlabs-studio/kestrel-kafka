// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Positive attributable group response, optionally forbidding subsequent group API requests. */
public record GroupResponseOracle(String group,String before,String after,String route,List<Integer> apis,int error,List<Integer> forbiddenAfter) implements EvidenceAssertion {
    public GroupResponseOracle {
        if(group.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || route.isBlank() || error<0 || error>Short.MAX_VALUE)throw new IllegalArgumentException("invalid group response window");
        apis=List.copyOf(apis);forbiddenAfter=List.copyOf(forbiddenAfter);
        if(apis.isEmpty() || new HashSet<>(apis).size()!=apis.size() || !Set.of(11,12,14).containsAll(apis) || new HashSet<>(forbiddenAfter).size()!=forbiddenAfter.size() || !Set.of(8,9,10,11,12,13,14).containsAll(forbiddenAfter))throw new IllegalArgumentException("invalid group response APIs");
    }
    @Override public String name(){return "group response "+group+" "+apis+" error="+error+" "+before+".."+after;}
    @Override public List<WitnessRequirement> witnesses(){return java.util.stream.Stream.of(before,after,route).distinct().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new HashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.GROUPS,ObservationCapabilities.COORDINATOR_KEYS))r.add(new CapabilityRequirement(c));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=GroupTrafficOracle.frontier(e,before),hi=GroupTrafficOracle.frontier(e,after);
        if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid group response frontier");
        int broker=GroupTrafficOracle.coordinator(e,route,group);
        var requests=new HashMap<RequestId,ScenarioEvent.RequestObserved>();var answered=new HashSet<RequestId>();long first=Long.MAX_VALUE;
        for(var event:e.trace()){
            if(event.sequence()>hi)break;
            if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.broker()==broker && apis.contains((int)r.api().value()) && GroupTrafficOracle.names(r,group))requests.put(r.requestId(),r);
            if(event instanceof ScenarioEvent.ResponseWritten r && requests.containsKey(r.requestId())){
                var req=requests.get(r.requestId());if(req.responseAttributionUnknown() || !answered.add(r.requestId()) || req.sequence()>=r.sequence())throw new AssertionEvidenceException("ambiguous group response");
                var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing group response codes"));
                var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated group response codes"));
                // JoinGroup, SyncGroup, Heartbeat carry their verdict at top level.
                int actual=errors.topLevel().orElseThrow(()->new AssertionEvidenceException("missing top-level group response")).value();
                if(actual==error && entities.stream().allMatch(x->x.error().value()==0 || x.error().value()==error))first=Math.min(first,r.sequence());
            }
        }
        if(first==Long.MAX_VALUE)return AssertionResult.fail(name(),"no attributable required response");
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>first && r.sequence()<=hi && forbiddenAfter.contains((int)r.api().value()) && GroupTrafficOracle.names(r,group))return AssertionResult.fail(name(),"forbidden API after observed response: "+r.api());
        return AssertionResult.pass(name());
    }
}
