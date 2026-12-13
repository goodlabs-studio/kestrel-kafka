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
        var actions=ReportActions.select(plan,RemoteProto.ActorAction::hasReadValuesWindow);
        var expected=NamedLogReadAdmission.expected(actions);var reads=new ArrayList<NamedLogReadReport.Read>();
        for(var r:report.getLogsList()){
            var w=expected.get(r.getWitness());if(w==null)throw new IllegalArgumentException("foreign named read witness");
            reads.add(new NamedLogReadReport.Read(r.getWitness(),NamedLogReadAdmission.partition(plan.getTopic(),w),w.isolation(),r.getElapsedMillis(),r.getValuesList()));
        }
        NamedLogReadAdmission.validate(plan.getTopic(),actions,reads);
        return reads.isEmpty()?Optional.empty():Optional.of(new NamedLogReadReport(reads));
    }
}
