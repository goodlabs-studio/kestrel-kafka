// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ProducerOutcomeAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.*;

final class ProducerOutcomeReports {
    private ProducerOutcomeReports(){}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation o){
        validate(plan,o,Map.of());
    }
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation o,Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Integer> resolved){
        var id=o.getActor();var single=RemoteProto.ActorCompletionReport.newBuilder().addActors(o).build();
        ReportActions.admit(()->ProducerOutcomeAdmission.validate(plan.getTopic(),ReportActions.select(plan,a->switch(a.getKindCase()){
            case PRODUCE_ATTEMPT -> a.getProduceAttempt().getActor().equals(id);
            case COMMIT_ATTEMPT -> a.getCommitAttempt().getActor().equals(id);
            case STAGE_TRANSACTIONAL_OFFSET -> a.getStageTransactionalOffset().getTransactionActor().equals(id);
            case STABLE_OFFSET_FETCH -> a.getStableOffsetFetch().getActor().equals(id);
            case OBSERVE_PRODUCER_IDENTITY -> a.getObserveProducerIdentity().getActor().equals(id);
            default -> false;
        }),domain(single),identities(single).map(NativeProducerIdentityReport::observations).orElse(List.of()),resolved));
    }
    static Optional<ProducerOutcomeReport> domain(RemoteProto.ActorCompletionReport report){
        var values=new ArrayList<Receipt>();for(var o:report.getActorsList()){
            var id=o.getActor();
            for(var r:o.getProduceAttemptsList()){present(r.hasSucceeded());values.add(new Attempt(id,ActionRefs.idOf(r.getAction()),r.getTopic(),r.getPartition(),r.getSucceeded(),r.getError(),r.hasKafkaErrorCode()?OptionalInt.of(r.getKafkaErrorCode()):OptionalInt.empty(),r.getNativeCallback()));}
            for(var r:o.getCommitAttemptsList()){present(r.hasReturnedBeforeDeadline());values.add(new CommitAttempt(id,ActionRefs.idOf(r.getAction()),r.getError(),r.hasKafkaErrorCode()?OptionalInt.of(r.getKafkaErrorCode()):OptionalInt.empty(),r.getReturnedBeforeDeadline()));}
            for(var r:o.getStagedOffsetsList()){present(r.hasProducerId() && r.hasProducerEpoch() && r.hasAddOffsetsError() && r.hasTxnOffsetCommitError());values.add(new StagedOffset(id,ActionRefs.idOf(r.getAction()),r.getGroupActor(),r.getProducerId(),r.getProducerEpoch(),r.getAddOffsetsError(),r.getTxnOffsetCommitError()));}
            for(var r:o.getStableOffsetsList()){present(r.hasTopError() && r.hasPartitionError());values.add(new StableOffset(id,ActionRefs.idOf(r.getAction()),r.getTopError(),r.getPartitionError(),r.hasOffset()?OptionalLong.of(r.getOffset()):OptionalLong.empty(),r.getAttempts()));}
        }
        return values.isEmpty()?Optional.empty():Optional.of(new ProducerOutcomeReport(values));
    }
    static Optional<NativeProducerIdentityReport> identities(RemoteProto.ActorCompletionReport report){
        var values=new ArrayList<NativeProducerIdentityReport.Observation>();for(var o:report.getActorsList())for(var r:o.getNativeProducerIdentitiesList()){present(r.hasProducerId() && r.hasProducerEpoch());values.add(new NativeProducerIdentityReport.Observation(o.getActor(),ActionRefs.idOf(r.getAction()),r.getProducerId(),r.getProducerEpoch()));}
        return values.isEmpty()?Optional.empty():Optional.of(new NativeProducerIdentityReport(values));
    }
    private static void present(boolean ok){if(!ok)throw new IllegalArgumentException("missing producer receipt field");}
}
