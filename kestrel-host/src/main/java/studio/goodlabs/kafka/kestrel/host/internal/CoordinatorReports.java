// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class CoordinatorReports {
    private CoordinatorReports(){}
    private static CoordinatorDiscoveryReport.Lookup lookup(String actor,RemoteProto.ActorCoordinatorLookupObservation x) {
        return new CoordinatorDiscoveryReport.Lookup(actor,ActionRefs.idOf(x.getAction()),ActorWorkloadCodec.coordinatorKind(x.getKind()),x.getVersion(),x.getAttempts(),x.getPrecedingErrorsList(),x.getKeysList().stream().map(k->{
            if(!k.hasErrorCode() || !k.hasNode())throw invalid("missing coordinator key verdict");
            return new CoordinatorDiscoveryReport.Key(k.getKey(),k.getErrorCode(),k.getNode(),k.getEndpoint());
        }).toList());
    }
    private static CoordinatorDiscoveryReport.Init init(String actor,RemoteProto.ActorCoordinatorInitObservation x) {
        if(!x.hasNode() || !x.hasErrorCode())throw invalid("missing coordinator Init verdict");
        return new CoordinatorDiscoveryReport.Init(actor,ActionRefs.idOf(x.getAction()),ActionRefs.idOf(x.getLookup()),x.getKey(),x.getNode(),x.getErrorCode(),x.getEndpoint());
    }
    private static CoordinatorDiscoveryReport.GroupBinding binding(String actor,RemoteProto.ActorGroupBindingObservation x) {
        if(!x.hasNode())throw invalid("missing bound node");
        return new CoordinatorDiscoveryReport.GroupBinding(actor,ActionRefs.idOf(x.getAction()),x.getLookupActor(),ActionRefs.idOf(x.getLookup()),x.getGroup(),x.getNode(),x.getEndpoint());
    }
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation actor){
        ReportActions.admit(()->ActorReceiptFamilies.coordinator(ReportActions.select(workload,a->a.hasLookupCoordinator() && a.getLookupCoordinator().getActor().equals(actor.getActor()) || a.hasInitAtCoordinator() && a.getInitAtCoordinator().getActor().equals(actor.getActor())),actor.getCoordinatorLookupsList().stream().map(x->lookup(actor.getActor(),x)).toList(),actor.getCoordinatorInitsList().stream().map(x->init(actor.getActor(),x)).toList()));
    }
    static void validateBindings(RemoteProto.ActorWorkload workload,RemoteProto.ActorCompletionReport report){
        ReportActions.admit(()->{
            var groups=new HashMap<String,String>();for(var a:workload.getActorsList())groups.put(a.getId(),a.getGroup());
            var lookups=new ArrayList<CoordinatorDiscoveryReport.Lookup>();var bindings=new ArrayList<CoordinatorDiscoveryReport.GroupBinding>();
            for(var a:report.getActorsList()) {for(var r:a.getCoordinatorLookupsList())lookups.add(lookup(a.getActor(),r));for(var r:a.getGroupBindingsList())bindings.add(binding(a.getActor(),r));}
            ActorReceiptFamilies.groupBindings(ReportActions.select(workload,RemoteProto.ActorAction::hasBindGroupCoordinator),groups,lookups,bindings);
        });
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
    static Optional<CoordinatorDiscoveryReport> domain(RemoteProto.ActorCompletionReport report){
        var lookups=new ArrayList<CoordinatorDiscoveryReport.Lookup>();var inits=new ArrayList<CoordinatorDiscoveryReport.Init>();var bindings=new ArrayList<CoordinatorDiscoveryReport.GroupBinding>();
        for(var actor:report.getActorsList()){
            for(var x:actor.getCoordinatorLookupsList())lookups.add(lookup(actor.getActor(),x));
            for(var x:actor.getGroupBindingsList())bindings.add(binding(actor.getActor(),x));
            for(var x:actor.getCoordinatorInitsList())inits.add(init(actor.getActor(),x));
        }
        return lookups.isEmpty() && inits.isEmpty() && bindings.isEmpty()?Optional.empty():Optional.of(new CoordinatorDiscoveryReport(lookups,inits,bindings));
    }
}
