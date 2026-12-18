// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Actual decoded initialization and stale-identity probe receipts, never inferred from response writing. */
public record OverlappingInitReport(List<Init> inits,List<Probe> probes) implements WorkloadObservations {
    public record Init(String actor,ActionId action,ActionId start,int error,OptionalLong producerId,OptionalInt epoch){
        public Init{Objects.requireNonNull(producerId);Objects.requireNonNull(epoch);if(actor.isBlank()||action.equals(start)||error<0||error>32767||(error==0)!=producerId.isPresent()||(error==0)!=epoch.isPresent()||producerId.orElse(0)<0||epoch.orElse(0)<0||epoch.orElse(0)>32767)throw new IllegalArgumentException("invalid InitProducerID receipt");}
        public boolean sameIdentity(Init other){return error==0&&other.error==0&&producerId.equals(other.producerId)&&epoch.equals(other.epoch);}
    }
    public record Probe(String actor,ActionId action,List<Integer> codes){
        public Probe{codes=List.copyOf(codes);if(actor.isBlank()||!codes.isEmpty()&&(codes.size()!=3||codes.stream().anyMatch(c->c<0||c>32767)||codes.get(1)==0||codes.get(2)==0))throw new IllegalArgumentException("invalid retired transaction probe receipt");}
    }
    public OverlappingInitReport{inits=List.copyOf(inits);probes=List.copyOf(probes);var keys=new HashSet<ActionId>();for(var i:inits)if(!keys.add(i.action()))throw new IllegalArgumentException("duplicate init receipt");for(var p:probes)if(!keys.add(p.action()))throw new IllegalArgumentException("duplicate probe receipt");}
    public Init init(String actor,ActionRef action){return inits.stream().filter(i->i.actor().equals(actor)&&i.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing init receipt"));}
    public Probe probe(String actor,ActionRef action){return probes.stream().filter(i->i.actor().equals(actor)&&i.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing retired probe receipt"));}
}
