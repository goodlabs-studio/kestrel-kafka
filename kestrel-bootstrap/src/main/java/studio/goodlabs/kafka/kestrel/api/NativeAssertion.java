// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/** A typed Java assertion adapts to the canonical engine; no unchecked consumer cast. */
public record NativeAssertion<R extends WorkloadObservations>(String name, Class<R> reportType, Check<R> check)
        implements ApplicationAssertion {
    public NativeAssertion {
        if (Objects.requireNonNull(name).isBlank()) throw new IllegalArgumentException("assertion name required");
        Objects.requireNonNull(reportType);
        Objects.requireNonNull(check);
    }
    @FunctionalInterface public interface Check<R> {
        AssertionResult evaluate(List<ScenarioEvent> trace, R report);
    }
    @Override public AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations report) {
        if (!reportType.isInstance(report)) return AssertionResult.fail(name, "missing or wrong native report type");
        return Objects.requireNonNull(check.evaluate(trace, reportType.cast(report)));
    }
}
