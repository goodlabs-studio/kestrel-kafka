// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

/** Action-indexed client claims; independent topology and trace verification belong to oracles. */
public record CoordinatorDiscoveryReport(List<Lookup> lookups,List<Init> inits,List<GroupBinding> groupBindings) implements WorkloadObservations {
    public record Key(String key,int error,int node,String endpoint) {
        public Key {
            if(key.isBlank() || error<0 || error>Short.MAX_VALUE || error==0 && (node<0 || endpoint.isBlank()) || error!=0 && (node!=-1 || !endpoint.isEmpty()))throw new IllegalArgumentException("invalid coordinator key receipt");
        }
    }
    public record Lookup(String actor,int ordinal,CoordinatorKind kind,int version,int attempts,List<Integer> precedingErrors,List<Key> keys) {
        public Lookup {
            Objects.requireNonNull(kind);keys=List.copyOf(keys);precedingErrors=List.copyOf(precedingErrors);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || version!=3 && version!=4 || attempts<1 || attempts>256 || precedingErrors.size()!=attempts-1 || precedingErrors.stream().anyMatch(c->c<=0 || c>Short.MAX_VALUE) || version==4 && attempts!=1 || keys.isEmpty() || keys.size()>64 || version==3 && keys.size()!=1 || keys.stream().map(Key::key).distinct().count()!=keys.size())throw new IllegalArgumentException("invalid lookup receipt");
        }
        public Key key(String key){return keys.stream().filter(k->k.key().equals(key)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator key "+key));}
    }
    public record Init(String actor,int ordinal,int lookupOrdinal,String key,int node,int error,String endpoint) {
        public Init {
            if(actor.isBlank() || ordinal<1 || ordinal>256 || lookupOrdinal<1 || lookupOrdinal>=ordinal || key.isBlank() || node<0 || error<0 || error>Short.MAX_VALUE || endpoint.isBlank())throw new IllegalArgumentException("invalid coordinator Init receipt");
        }
    }
    public record GroupBinding(String actor,int ordinal,String lookupActor,int lookupOrdinal,String group,int node,String endpoint) {
        public GroupBinding {if(actor.isBlank() || lookupActor.isBlank() || actor.equals(lookupActor) || ordinal<1 || ordinal>256 || lookupOrdinal<1 || lookupOrdinal>=ordinal || group.isBlank() || node<0 || endpoint.isBlank())throw new IllegalArgumentException("invalid group binding receipt");}
    }
    public CoordinatorDiscoveryReport(List<Lookup> lookups,List<Init> inits){this(lookups,inits,List.of());}
    public CoordinatorDiscoveryReport {
        lookups=List.copyOf(lookups);inits=List.copyOf(inits);groupBindings=List.copyOf(groupBindings);
        var ordinals=new HashSet<Integer>();
        if(lookups.stream().anyMatch(x->!ordinals.add(x.ordinal())) || inits.stream().anyMatch(x->!ordinals.add(x.ordinal())) || groupBindings.stream().anyMatch(x->!ordinals.add(x.ordinal())))throw new IllegalArgumentException("duplicate coordinator action ordinal");
    }
    public Lookup lookup(String actor,int ordinal){return lookups.stream().filter(x->x.actor().equals(actor) && x.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator lookup receipt"));}
    public GroupBinding groupBinding(String actor,int ordinal){return groupBindings.stream().filter(x->x.actor().equals(actor) && x.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing group binding receipt"));}
    public Init init(String actor,int ordinal){return inits.stream().filter(x->x.actor().equals(actor) && x.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator Init receipt"));}
}
