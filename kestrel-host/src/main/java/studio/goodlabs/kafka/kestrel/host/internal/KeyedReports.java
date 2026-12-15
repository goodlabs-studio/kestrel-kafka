// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedBatchReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class KeyedReports {
    private static KeyedBatchReport.Receipt receipt(String actor,RemoteProto.ActorKeyedBatchObservation r){
        if(r.getRecordsList().stream().anyMatch(v->!v.hasOffset()))throw invalid("missing keyed offset");
        try{return new KeyedBatchReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getTopic(),r.getRecordsList().stream().map(v->new KeyedBatchReport.Record(v.getPartition(),v.getOffset(),v.getKey(),v.getValue())).toList());}catch(IllegalArgumentException e){throw invalid(e.getMessage());}
    }
    static Optional<KeyedBatchReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<KeyedBatchReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getKeyedBatchesList())all.add(receipt(a.getActor(),r));return all.isEmpty()?Optional.empty():Optional.of(new KeyedBatchReport(all));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        ReportActions.admit(()->ActorReceiptFamilies.keyed(plan.getTopic(),ReportActions.select(plan,a->a.hasProduceKeyed() || a.hasPollProduced()),domain(report).map(KeyedBatchReport::receipts).orElse(List.of())));
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
