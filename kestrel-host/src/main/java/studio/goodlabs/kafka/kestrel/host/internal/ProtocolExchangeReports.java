// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ProtocolExchangeAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.*;

final class ProtocolExchangeReports {
    private ProtocolExchangeReports(){}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation o){
        var id=o.getActor();ReportActions.admit(()->ProtocolExchangeAdmission.validate(ReportActions.select(plan,a->switch(a.getKindCase()){
            case WIRE_METADATA -> a.getWireMetadata().getActor().equals(id);
            case TOPIC_ADMIN -> a.getTopicAdmin().getActor().equals(id);
            case CREATE_TOPICS -> a.getCreateTopics().getActor().equals(id);
            case METADATA_PIPELINE -> a.getMetadataPipeline().getActor().equals(id);
            case WIRE_THROTTLE_PROBE -> a.getWireThrottleProbe().getActor().equals(id);
            case NATIVE_TIMED_PRODUCE -> a.getNativeTimedProduce().getActor().equals(id);
            case WIRE_INIT_PRODUCER_ID -> a.getWireInitProducerId().getActor().equals(id);
            default -> false;
        }),domain(plan,RemoteProto.ActorCompletionReport.newBuilder().addActors(o).build())));
    }
    static Optional<ProtocolExchangeReport> domain(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var values=new ArrayList<Receipt>();
        for(var o:report.getActorsList()){
            var id=o.getActor();
            for(var r:o.getWireMetadataList()){
                present(r.hasTopicError());values.add(new Metadata(id,ActionRefs.idOf(r.getAction()),r.getTopic(),r.getTopicError(),r.getPartitionsList().stream().map(p->{present(p.hasErrorCode() && p.hasLeader());return new Partition(p.getPartition(),p.getErrorCode(),p.getLeader(),p.getReplicasList(),p.getOfflineReplicasList());}).toList(),r.getBrokersList(),r.getTopicId(),r.hasTransportAttempts()?OptionalInt.of(r.getTransportAttempts()):OptionalInt.empty()));
            }
            for(var r:o.getTopicAdminObservationsList()){
                var route=switch(r.getRoute()){case ADMIN_ROUTE_UNSPECIFIED->Route.NATIVE;case ADMIN_ROUTE_CONTROLLER->Route.CONTROLLER;case ADMIN_ROUTE_DIRECT_CONTROLLER->Route.DIRECT_CONTROLLER;default->throw new IllegalArgumentException("unknown admin route");};
                values.add(new Admin(id,ActionRefs.idOf(r.getAction()),r.getVerdictsList().stream().map(v->{present(v.hasErrorCode());return new Verdict(v.getTopic(),v.getErrorCode(),v.hasConfigValue()?Optional.of(v.getConfigValue()):Optional.empty());}).toList(),route,r.hasWireVersion()?OptionalInt.of(r.getWireVersion()):OptionalInt.empty()));
            }
            for(var r:o.getMetadataPipelinesList())values.add(new Pipeline(id,ActionRefs.idOf(r.getAction()),r.getSentCorrelationsList(),r.getResponsesList().stream().map(x->new Response(x.getCorrelation(),x.getTopic())).toList(),r.hasQuiet()?Optional.of(r.getQuiet()):Optional.empty()));
            for(var r:o.getThrottleProbesList()){present(r.hasMillis());values.add(new Throttle(id,ActionRefs.idOf(r.getAction()),r.getMillis()));}
            for(var r:o.getTimedProducesList()){present(r.hasElapsedNanos() && r.hasOffset());values.add(new TimedProduce(id,ActionRefs.idOf(r.getAction()),r.getElapsedNanos(),r.getOffset(),r.getObservedThrottlesList()));}
            var initOrdinals=new ArrayList<studio.goodlabs.kafka.kestrel.domain.identity.ActionId>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasWireInitProducerId() && a.getWireInitProducerId().getActor().equals(id))initOrdinals.add(ReportActions.planId(plan,i));}
            present(initOrdinals.size()==o.getProducerIdentitiesCount());for(int i=0;i<initOrdinals.size();i++){var r=o.getProducerIdentities(i);values.add(new InitIdentity(id,initOrdinals.get(i),r.getProducerId(),r.getProducerEpoch(),r.getVersion()));}
        }
        return values.isEmpty()?Optional.empty():Optional.of(new ProtocolExchangeReport(values));
    }
    private static void present(boolean ok){if(!ok)throw new IllegalArgumentException("missing protocol receipt field or identity");}
}
