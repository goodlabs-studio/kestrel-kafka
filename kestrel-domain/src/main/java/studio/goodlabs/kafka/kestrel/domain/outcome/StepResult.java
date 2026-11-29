// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.Objects;

/**
 * What became of one step (D8-16). {@code path} names it: the 1-based position in its list, joined by dots through the
 * composites that contain it ({@code 3}, {@code 3.fast.2}, {@code 4.then.1}, {@code 5.i2.1} for the first step of the
 * second iteration of a repetition). {@code detail} is human text and never a contract.
 */
public record StepResult(String path, String kind, StepStatus status, String detail) {
    public StepResult {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(detail, "detail");
    }
}
