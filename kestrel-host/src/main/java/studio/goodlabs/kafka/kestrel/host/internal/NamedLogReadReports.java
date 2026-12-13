// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.NamedLogReadAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class NamedLogReadReports {
    private NamedLogReadReports(){}
    static Optional<NamedLogReadReport> domain(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var reads=decode(plan,report);
        NamedLogReadAdmission.validate(plan.getTopic(),ReportActions.select(plan,RemoteProto.ActorAction::hasReadValuesWindow),reads.map(NamedLogReadReport::reads).orElse(List.of()));
        return reads;
    }
    /** The reads a fragment reports, each attributed to the window of the plan that names its witness; whether every window of a prefix has its read is the admission's. */
    static Optional<NamedLogReadReport> decode(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var expected=NamedLogReadAdmission.expected(ReportActions.select(plan,RemoteProto.ActorAction::hasReadValuesWindow));var reads=new ArrayList<NamedLogReadReport.Read>();
        for(var r:report.getLogsList()){
            var w=expected.get(r.getWitness());if(w==null)throw new IllegalArgumentException("foreign named read witness");
            reads.add(new NamedLogReadReport.Read(r.getWitness(),NamedLogReadAdmission.partition(plan.getTopic(),w),w.isolation(),r.getElapsedMillis(),r.getValuesList()));
        }
        return reads.isEmpty()?Optional.empty():Optional.of(new NamedLogReadReport(reads));
    }
}
