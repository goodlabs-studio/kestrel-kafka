// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.Objects;

public record AssertionResult(String assertion, boolean passed, String detail) {

    public AssertionResult {
        Objects.requireNonNull(assertion, "assertion");
        Objects.requireNonNull(detail, "detail");
    }

    public static AssertionResult pass(String assertion) {
        return new AssertionResult(assertion, true, "");
    }

    public static AssertionResult fail(String assertion, String detail) {
        return new AssertionResult(assertion, false, detail);
    }
}
