// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Multiple independent typed claims from one workload. No two claims of the same type. */
public record WorkloadObservationBundle(List<WorkloadObservations> reports) implements WorkloadObservations {
    public WorkloadObservationBundle {
        reports=List.copyOf(reports);
        if(reports.isEmpty() || reports.stream().anyMatch(WorkloadObservationBundle.class::isInstance) || reports.stream().map(Object::getClass).distinct().count()!=reports.size())throw new IllegalArgumentException("invalid workload observation bundle");
    }
    public <T extends WorkloadObservations> Optional<T> find(Class<T> type) {
        var matches=reports.stream().filter(type::isInstance).map(type::cast).toList();
        if(matches.size()>1)throw new AssertionEvidenceException("ambiguous workload report type "+type.getSimpleName());
        return matches.stream().findFirst();
    }
}
