// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport;
final class OverlappingInitReports {
    static final String FEATURE="scenario.overlapping-init.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasStartTransactionInit()||a.hasAwaitTransactionInit()||a.hasProbeSupersededTransaction();}
    private static OverlappingInitReport.Init init(String actor,RemoteProto.ActorTransactionInitReceipt r){if(!r.hasErrorCode())throw invalid();return new OverlappingInitReport.Init(actor,ActionRefs.idOf(r.getAction()),ActionRefs.idOf(r.getStart()),r.getErrorCode(),r.hasProducerId()?OptionalLong.of(r.getProducerId()):OptionalLong.empty(),r.hasEpoch()?OptionalInt.of(r.getEpoch()):OptionalInt.empty());}
    private static OverlappingInitReport.Probe probe(String actor,RemoteProto.ActorSupersededTransactionReceipt r){return new OverlappingInitReport.Probe(actor,ActionRefs.idOf(r.getAction()),r.getCodesList());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        ReportActions.admit(()->ActorReceiptFamilies.overlappingInit(ReportActions.select(plan,a->a.hasAwaitTransactionInit() && a.getAwaitTransactionInit().getActor().equals(owner.getActor()) || a.hasProbeSupersededTransaction() && a.getProbeSupersededTransaction().getActor().equals(owner.getActor())),owner.getTransactionInitReceiptsList().stream().map(r->init(owner.getActor(),r)).toList(),owner.getSupersededTransactionReceiptsList().stream().map(r->probe(owner.getActor(),r)).toList()));
    }
    static Optional<OverlappingInitReport> domain(RemoteProto.ActorCompletionReport report){var inits=new ArrayList<OverlappingInitReport.Init>();var probes=new ArrayList<OverlappingInitReport.Probe>();for(var a:report.getActorsList()){for(var r:a.getTransactionInitReceiptsList())inits.add(init(a.getActor(),r));for(var r:a.getSupersededTransactionReceiptsList())probes.add(probe(a.getActor(),r));}return inits.isEmpty()&&probes.isEmpty()?Optional.empty():Optional.of(new OverlappingInitReport(inits,probes));}
    private static RuntimeException invalid(){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"overlapping init receipt differs from declared action");}
}
