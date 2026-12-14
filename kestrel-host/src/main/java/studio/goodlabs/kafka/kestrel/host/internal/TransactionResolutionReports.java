// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** Validate complete typed receipts against both the action plan and the prior outcome. */
final class TransactionResolutionReports {
    private static TransactionResolutionReport.Resolution receipt(String actor,RemoteProto.ActorTransactionResolutionObservation r){
        if(!r.hasProduced() || !r.hasCommitAttempted() || !r.hasCommitted() || !r.hasAbortAttempted())throw invalid("missing resolution verdict");
        return new TransactionResolutionReport.Resolution(actor,ActionRefs.idOf(r.getAction()),r.getProduced(),r.getProduceError(),r.getCommitAttempted(),r.getCommitted(),r.getCommitError(),r.getAbortAttempted(),r.getAbortError());
    }
    private static TransactionResolutionReport.Recovery recovery(String actor,RemoteProto.ActorTransactionRecoveryObservation r) {
        if(!r.hasSkipped() || !r.hasCommitted())throw invalid("missing recovery verdict");
        return new TransactionResolutionReport.Recovery(actor,ActionRefs.idOf(r.getAction()),ActionRefs.idOf(r.getPrior()),r.getSkipped(),r.getCommitted(),r.hasConsumed()?java.util.Optional.of(r.getConsumed()):java.util.Optional.empty());
    }
    private static List<TransactionResolutionReport.Resolution> resolutions(RemoteProto.ActorCompletionReport report) {
        var result=new ArrayList<TransactionResolutionReport.Resolution>();for(var a:report.getActorsList())for(var r:a.getTransactionResolutionsList())result.add(receipt(a.getActor(),r));return result;
    }
    private static List<TransactionResolutionReport.Recovery> recoveries(RemoteProto.ActorCompletionReport report) {
        var result=new ArrayList<TransactionResolutionReport.Recovery>();for(var a:report.getActorsList())for(var r:a.getTransactionRecoveriesList())result.add(recovery(a.getActor(),r));return result;
    }
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report) {
        ReportActions.admit(()->{
            var resolved=resolutions(report);
            ActorReceiptFamilies.transactionResolution(ReportActions.select(plan,a->a.hasResolveTransaction() || a.hasRecoverTransaction() || a.hasSettleTransaction()),resolved,recoveries(report));
        });
    }
    static Optional<TransactionResolutionReport> domain(RemoteProto.ActorCompletionReport report) {
        var resolved=resolutions(report);var recovered=recoveries(report);return resolved.isEmpty() && recovered.isEmpty()?Optional.empty():Optional.of(new TransactionResolutionReport(resolved,recovered));
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
