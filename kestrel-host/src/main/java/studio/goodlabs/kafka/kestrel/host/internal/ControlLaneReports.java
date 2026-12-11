// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ControlLaneAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class ControlLaneReports {
    private ControlLaneReports(){}
    static boolean requiresBinding(RemoteProto.ActorAction a){return switch(a.getKindCase()){
        case QUEUE_PRODUCE,AWAIT_ACKS,NO_ACKS,AWAIT_ASSIGNMENT,BIND_PARTITION,AWAIT_VALUES,CHECK_REVOCATIONS,FINALIZED_FEATURE,PROCESS_ONE,PRODUCE_ATTEMPT -> true;
        case READ_VALUES_WINDOW -> !a.getReadValuesWindow().getLogWitness().isEmpty();
        case WIRE_PARTITION_READ -> a.getWirePartitionRead().getVersion()==13 || a.getWirePartitionRead().getVersion()==16;
        default -> false;
    };}
    static Optional<ControlLaneReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<Receipt>();
        for(var r:report.getControlReceiptsList()){
            var i=ActionRefs.idOf(r.getAction());
            receipts.add(switch(r.getObservationCase()){
                case ACKNOWLEDGED -> {var x=r.getAcknowledged();yield new Acknowledged(i,x.getActor(),x.getCallbacksList().stream().map(v->{if(!v.hasPartition() || !v.hasOffset() || !v.hasValue())throw new IllegalArgumentException("missing callback field");return new Ack(v.getPartition(),v.getOffset(),v.getValue(),v.getError());}).toList());}
                case QUIET -> {var x=r.getQuiet();if(!x.hasElapsedNanos() || !x.hasCompletions())throw new IllegalArgumentException("missing quiet observation");yield new Quiet(i,x.getActor(),x.getElapsedNanos(),x.getCompletions());}
                case ASSIGNMENT -> new Assignment(i,r.getAssignment().getMembersList().stream().map(m->new Member(m.getActor(),m.getPartitionsList())).toList());
                case PARTITION_BINDING -> {var x=r.getPartitionBinding();yield new PartitionBinding(i,x.getActor(),x.getName(),x.getOwnedList());}
                case VALUES -> {var x=r.getValues();yield new Values(i,x.getActor(),x.getValuesList(),x.getErrorsList());}
                case REVOCATIONS -> {var x=r.getRevocations();yield new Revocations(i,x.getActor(),x.getEventsList().stream().map(RemoteProto.ActorRevocationObservation::getPartitionsList).toList());}
                case FEATURE -> {var x=r.getFeature();if(!x.hasLevel())throw new IllegalArgumentException("missing feature level");yield new Feature(i,x.getName(),x.getLevel());}
                case PROCESSED -> {var x=r.getProcessed();if(!x.hasInput() || !x.hasOutput())throw new IllegalArgumentException("missing processed record");var in=x.getInput();var out=x.getOutput();if(!in.hasPartition() || !in.hasOffset() || !in.hasValue() || !out.hasPartition() || !out.hasOffset() || !out.hasValue())throw new IllegalArgumentException("missing processed position");yield new Processed(i,x.getActor(),x.getInputTopic(),in.getPartition(),in.getOffset(),in.getValue(),x.getOutputTopic(),out.getPartition(),out.getOffset(),out.getValue());}
                default -> throw new IllegalArgumentException("missing control observation");
            });
        }
        return receipts.isEmpty()?Optional.empty():Optional.of(new ControlLaneReport(receipts));
    }
    static Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Integer> validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var inputs=new HashMap<String,String>();for(var a:plan.getActorsList())inputs.put(a.getId(),a.getInputTopic());
        return ControlLaneAdmission.validate(plan.getTopic(),inputs,ReportActions.select(plan,a->switch(a.getKindCase()){
            case QUEUE_PRODUCE,AWAIT_ACKS,NO_ACKS,AWAIT_ASSIGNMENT,BIND_PARTITION,AWAIT_VALUES,CHECK_REVOCATIONS,FINALIZED_FEATURE,PROCESS_ONE,PRODUCE_ATTEMPT -> true;
            default -> false;
        }),domain(report).map(ControlLaneReport::receipts).orElse(List.of()));
    }
}
