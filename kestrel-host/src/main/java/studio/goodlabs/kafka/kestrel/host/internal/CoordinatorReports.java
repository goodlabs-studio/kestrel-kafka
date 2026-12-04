// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class CoordinatorReports {
    private CoordinatorReports(){}
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation actor){
        var lookups=new HashMap<Integer,RemoteProto.ActorLookupCoordinator>();var inits=new HashMap<Integer,RemoteProto.ActorInitAtCoordinator>();
        for(int i=0;i<workload.getActionsCount();i++){
            var a=workload.getActions(i);
            if(a.hasLookupCoordinator() && a.getLookupCoordinator().getActor().equals(actor.getActor()))lookups.put(i+1,a.getLookupCoordinator());
            if(a.hasInitAtCoordinator() && a.getInitAtCoordinator().getActor().equals(actor.getActor()))inits.put(i+1,a.getInitAtCoordinator());
        }
        var observed=new HashMap<Integer,RemoteProto.ActorCoordinatorLookupObservation>();
        for(var x:actor.getCoordinatorLookupsList()){
            var a=lookups.remove(x.getActionOrdinal());
            if(a==null || x.getKind()!=a.getKind() || x.getVersion()!=a.getVersion() || x.getKeysCount()!=a.getKeysCount() || x.getAttempts()<1 || x.getAttempts()>256 || x.getPrecedingErrorsCount()!=x.getAttempts()-1 || !a.getRetryRetriable() && x.getAttempts()!=1 || x.getPrecedingErrorsList().stream().anyMatch(c->c<=0 || c>Short.MAX_VALUE))throw invalid("invalid coordinator lookup receipt");
            for(int i=0;i<a.getKeysCount();i++){
                var want=a.getKeys(i);var got=x.getKeys(i);
                if(!got.hasErrorCode() || !got.hasNode() || !got.getKey().equals(want.getKey()) || got.getErrorCode()!=want.getExpectedError() || got.getErrorCode()==0 && (got.getNode()<0 || !endpoint(got.getEndpoint())) || got.getErrorCode()!=0 && (got.getNode()!=-1 || !got.getEndpoint().isEmpty()))throw invalid("invalid coordinator key receipt");
            }
            observed.put(x.getActionOrdinal(),x);
        }
        for(var x:actor.getCoordinatorInitsList()){
            var a=inits.remove(x.getActionOrdinal());
            if(a==null || !x.hasNode() || x.getNode()<0 || !x.hasErrorCode() || x.getErrorCode()!=a.getExpectedError() || x.getLookupOrdinal()!=a.getLookupOrdinal() || !x.getKey().equals(a.getKey()) || !endpoint(x.getEndpoint()))throw invalid("invalid coordinator Init receipt");
            var lookup=observed.get(x.getLookupOrdinal());if(lookup==null)throw invalid("Init receipt lacks bound lookup");
            var key=lookup.getKeysList().stream().filter(k->k.getKey().equals(x.getKey()) && k.getErrorCode()==0).findFirst().orElseThrow(()->invalid("Init bound to failed lookup"));
            if(a.getRoute()==RemoteProto.CoordinatorRoute.COORDINATOR_ROUTE_ADVERTISED && (x.getNode()!=key.getNode() || !x.getEndpoint().equals(key.getEndpoint())) || a.getRoute()==RemoteProto.CoordinatorRoute.COORDINATOR_ROUTE_OTHER && (x.getNode()==key.getNode() || x.getEndpoint().equals(key.getEndpoint())))throw invalid("Init route contradicts lookup");
        }
        if(!lookups.isEmpty() || !inits.isEmpty())throw invalid("missing coordinator receipts");
    }
    private static boolean endpoint(String value){return !value.isBlank() && value.length()<=1024 && value.chars().noneMatch(Character::isWhitespace);}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
    static Optional<CoordinatorDiscoveryReport> domain(RemoteProto.ActorCompletionReport report){
        var lookups=new ArrayList<CoordinatorDiscoveryReport.Lookup>();var inits=new ArrayList<CoordinatorDiscoveryReport.Init>();
        for(var actor:report.getActorsList()){
            for(var x:actor.getCoordinatorLookupsList())lookups.add(new CoordinatorDiscoveryReport.Lookup(actor.getActor(),x.getActionOrdinal(),RemoteActorWorkloads.coordinatorKind(x.getKind()),x.getVersion(),x.getAttempts(),x.getPrecedingErrorsList(),x.getKeysList().stream().map(k->new CoordinatorDiscoveryReport.Key(k.getKey(),k.getErrorCode(),k.getNode(),k.getEndpoint())).toList()));
            for(var x:actor.getCoordinatorInitsList())inits.add(new CoordinatorDiscoveryReport.Init(actor.getActor(),x.getActionOrdinal(),x.getLookupOrdinal(),x.getKey(),x.getNode(),x.getErrorCode(),x.getEndpoint()));
        }
        return lookups.isEmpty() && inits.isEmpty()?Optional.empty():Optional.of(new CoordinatorDiscoveryReport(lookups,inits));
    }
}
