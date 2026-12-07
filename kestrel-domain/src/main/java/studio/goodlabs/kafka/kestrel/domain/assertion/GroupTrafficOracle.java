// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** A window of group protocol traffic. Bounds, order, routes and response codes are independent
 * obligations over the backend trace, not observations reported by a client. */
public record GroupTrafficOracle(String group, String from, String to, List<Expected> expectations,
                                 List<Integer> order, boolean coordinatorChanged, boolean joinBeforeSync) implements EvidenceAssertion {
    public GroupTrafficOracle(String group,String from,String to,List<Expected> expectations,List<Integer> order,boolean coordinatorChanged) { this(group,from,to,expectations,order,coordinatorChanged,false); }
    public record Expected(int api, int minimum, int maximum, String coordinatorWitness, Set<Integer> errors, boolean selectCoordinator) {
        public Expected(int api,int minimum,int maximum,String coordinatorWitness,Set<Integer> errors) { this(api,minimum,maximum,coordinatorWitness,errors,false); }
        public Expected {
            if(!Set.of(8,9,10,11,12,13,14).contains(api) || minimum<0 || maximum<minimum || coordinatorWitness==null
                    || selectCoordinator && coordinatorWitness.isBlank() || errors.stream().anyMatch(e->e<0 || e>Short.MAX_VALUE)) throw new IllegalArgumentException("invalid group traffic expectation");
            errors=Set.copyOf(errors);
        }
    }
    public GroupTrafficOracle {
        if(group.isBlank() || from.isBlank() || to.isBlank()) throw new IllegalArgumentException("missing group window");
        expectations=List.copyOf(expectations); order=List.copyOf(order);
        if(joinBeforeSync && !expectations.stream().map(Expected::api).collect(java.util.stream.Collectors.toSet()).containsAll(Set.of(11,14))) throw new IllegalArgumentException("join-before-sync needs both APIs");
        if(expectations.isEmpty() || expectations.stream().map(Expected::api).distinct().count()!=expectations.size()
                || !expectations.stream().map(Expected::api).collect(java.util.stream.Collectors.toSet()).containsAll(order)) throw new IllegalArgumentException("invalid group traffic plan");
    }
    @Override public String name() { return "group "+group+" traffic "+from+".."+to+" "+expectations; }
    @Override public List<WitnessRequirement> witnesses() {
        var r=new LinkedHashSet<WitnessRequirement>();
        r.add(new WitnessRequirement(from,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        r.add(new WitnessRequirement(to,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        for(var e:expectations) if(!e.coordinatorWitness().isEmpty()) r.add(new WitnessRequirement(e.coordinatorWitness(),"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        return List.copyOf(r);
    }
    @Override public Set<CapabilityRequirement> requires() {
        var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for(var e:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,
                ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.GROUPS,ObservationCapabilities.COORDINATOR_KEYS)) r.add(new CapabilityRequirement(e));
        return Set.copyOf(r);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=frontier(evidence,from), hi=frontier(evidence,to);
        if(lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid group window frontier");
        if(coordinatorChanged && coordinator(evidence,from,group)==coordinator(evidence,to,group)) return fail("coordinator did not change");
        var responses=new HashMap<RequestId,ScenarioEvent.ResponseWritten>();
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.ResponseWritten r && responses.put(r.requestId(),r)!=null)
            throw new AssertionEvidenceException("duplicate response identity");
        var byApi=new HashMap<Integer,Expected>(); expectations.forEach(e->byApi.put(e.api(),e));
        var counts=new HashMap<Integer,Integer>(); var seen=new ArrayList<Integer>();
        for(var event:evidence.trace()) {
            if(!(event instanceof ScenarioEvent.RequestObserved r) || r.sequence()<=lo || r.sequence()>hi || !Set.of(8,9,10,11,12,13,14).contains((int) r.api().value()) || !names(r,group)) continue;
            int api=r.api().value(); var e=byApi.get(api);
            if(e==null) return fail("unexpected group API "+api);
            if(!e.coordinatorWitness().isEmpty() && r.broker()!=coordinator(evidence,e.coordinatorWitness(),group)) {
                if(e.selectCoordinator()) continue;
                return fail("wrong coordinator for API "+api);
            }
            seen.add(api); counts.merge(api,1,Integer::sum);
            if(!e.errors().isEmpty()) {
                var response=responses.get(r.requestId());
                if(response==null) throw new AssertionEvidenceException("no completed response for admitted group request API "+api);
                if(r.responseAttributionUnknown() || response.sequence()<=r.sequence())
                    throw new AssertionEvidenceException("ambiguous group response attribution for "+api);
                var codes=response.errors().orElseThrow(()->new AssertionEvidenceException("unreported group response errors"));
                var actual=new HashSet<Integer>(); codes.topLevel().ifPresent(c->actual.add((int)c.value()));
                codes.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated group response")).forEach(x->actual.add((int)x.error().value()));
                if(actual.isEmpty()) throw new AssertionEvidenceException("empty group response error evidence");
                if(!e.errors().contains(0) && actual.size()>1) actual.remove(0);
                if(!e.errors().containsAll(actual)) return fail("API "+api+" returned "+actual+", expected only "+e.errors());
                // If 0 is not an allowed result, a top-level zero with no selected error cannot satisfy the assertion.
                if(e.errors().stream().noneMatch(actual::contains)) return fail("no expected response code for "+api);
            }
        }
        for(var e:expectations) { int n=counts.getOrDefault(e.api(),0); if(n<e.minimum() || n>e.maximum()) return fail("API "+e.api()+" count "+n+" outside ["+e.minimum()+","+e.maximum()+"]"); }
        if(joinBeforeSync && (seen.indexOf(11)<0 || seen.indexOf(14)<0 || seen.indexOf(11)>seen.indexOf(14))) return fail("SyncGroup must follow JoinGroup");
        if(!order.isEmpty() && !seen.equals(order)) return fail("observed group sequence "+seen+", expected "+order);
        return AssertionResult.pass(name());
    }
    static boolean names(ScenarioEvent.RequestObserved r,String group) {
        if(r.api().value()==10) {
            var keys=r.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("unreported coordinator keys"));
            if(keys.completeKeys().isEmpty() || r.version()>0 && keys.keyType().isEmpty()) throw new AssertionEvidenceException("incomplete coordinator keys");
            return keys.keyType().orElse(0)==0 && keys.completeKeys().orElseThrow().contains(group);
        }
        if(r.api().value()==9 || r.api().value()==13) {
            var groups=r.details().groups().orElseThrow(()->new AssertionEvidenceException("unreported group keys"));
            if(groups.completeGroups().isEmpty()) throw new AssertionEvidenceException("incomplete group keys");
            return groups.names(group);
        }
        return r.groupMember().orElseThrow(()->new AssertionEvidenceException("unreported group member")).groupId().equals(group);
    }
    static long frontier(Evidence e,String name) { return e.witness(name).frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier "+name)); }
    static int coordinator(Evidence e,String witness,String group) {
        if(!(e.witness(witness).answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t)) throw new AssertionEvidenceException("missing topology "+witness);
        var matches=t.coordinators().stream().filter(c->c.group().equals(group)).toList();
        if(matches.size()!=1 || matches.get(0).coordinator()<0) throw new AssertionEvidenceException("missing group coordinator "+group);
        return matches.get(0).coordinator();
    }
    private AssertionResult fail(String reason) { return AssertionResult.fail(name(),reason); }
}
