// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.OffsetDepartureReport;
final class OffsetDepartureReports {
    static final String FEATURE="scenario.offset-departure.v1";
    private static OffsetDepartureReport.Receipt receipt(String actor,RemoteProto.ActorOffsetReceipt r) {
        return new OffsetDepartureReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getGroup(),r.hasErrorCode()?OptionalInt.of(r.getErrorCode()):OptionalInt.empty(),r.hasOffset()?OptionalLong.of(r.getOffset()):OptionalLong.empty(),ActionRefs.idOf(r.hasDepartedStart(),r.getDepartedStart()));
    }
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        ReportActions.admit(()->ActorReceiptFamilies.offsetDeparture(ReportActions.select(plan,a->a.hasOffsetRequest() && a.getOffsetRequest().getActor().equals(owner.getActor())),owner.getOffsetReceiptsList().stream().map(r->receipt(owner.getActor(),r)).toList()));
    }
    static Optional<OffsetDepartureReport> domain(RemoteProto.ActorCompletionReport report){var receipts=new ArrayList<OffsetDepartureReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getOffsetReceiptsList())receipts.add(receipt(a.getActor(),r));return receipts.isEmpty()?Optional.empty():Optional.of(new OffsetDepartureReport(receipts));}
}
