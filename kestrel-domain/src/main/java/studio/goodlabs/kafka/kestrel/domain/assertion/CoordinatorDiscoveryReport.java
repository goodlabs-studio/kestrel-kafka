// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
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
    public record Lookup(String actor,ActionId action,CoordinatorKind kind,int version,int attempts,List<Integer> precedingErrors,List<Key> keys) {
        public Lookup {
            Objects.requireNonNull(kind);keys=List.copyOf(keys);precedingErrors=List.copyOf(precedingErrors);
            if(actor.isBlank() || version!=3 && version!=4 || attempts<1 || attempts>256 || precedingErrors.size()!=attempts-1 || precedingErrors.stream().anyMatch(c->c<=0 || c>Short.MAX_VALUE) || version==4 && attempts!=1 || keys.isEmpty() || keys.size()>64 || version==3 && keys.size()!=1 || keys.stream().map(Key::key).distinct().count()!=keys.size())throw new IllegalArgumentException("invalid lookup receipt");
        }
        public Key key(String key){return keys.stream().filter(k->k.key().equals(key)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator key "+key));}
    }
    public record Init(String actor,ActionId action,ActionId lookup,String key,int node,int error,String endpoint) {
        public Init {
            if(actor.isBlank() || lookup.equals(action) || key.isBlank() || node<0 || error<0 || error>Short.MAX_VALUE || endpoint.isBlank())throw new IllegalArgumentException("invalid coordinator Init receipt");
        }
    }
    public record GroupBinding(String actor,ActionId action,String lookupActor,ActionId lookup,String group,int node,String endpoint) {
        public GroupBinding {if(actor.isBlank() || lookup.equals(action) || lookupActor.isBlank() || actor.equals(lookupActor) || group.isBlank() || node<0 || endpoint.isBlank())throw new IllegalArgumentException("invalid group binding receipt");}
    }
    public CoordinatorDiscoveryReport(List<Lookup> lookups,List<Init> inits){this(lookups,inits,List.of());}
    public CoordinatorDiscoveryReport {
        lookups=List.copyOf(lookups);inits=List.copyOf(inits);groupBindings=List.copyOf(groupBindings);
        var ordinals=new HashSet<ActionId>();
        if(lookups.stream().anyMatch(x->!ordinals.add(x.action())) || inits.stream().anyMatch(x->!ordinals.add(x.action())) || groupBindings.stream().anyMatch(x->!ordinals.add(x.action())))throw new IllegalArgumentException("duplicate coordinator action action");
    }
    public Lookup lookup(String actor,ActionRef action){return lookups.stream().filter(x->x.actor().equals(actor) && x.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator lookup receipt"));}
    public GroupBinding groupBinding(String actor,ActionRef action){return groupBindings.stream().filter(x->x.actor().equals(actor) && x.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing group binding receipt"));}
    public Init init(String actor,ActionRef action){return inits.stream().filter(x->x.actor().equals(actor) && x.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing coordinator Init receipt"));}
}
