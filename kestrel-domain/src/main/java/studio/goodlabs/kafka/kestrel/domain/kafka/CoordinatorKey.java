// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

/** One key in a scalar or batched FindCoordinator request. Errors are explicit, including zero. */
public record CoordinatorKey(String key,int expectedError) {
    public CoordinatorKey { if(key.isBlank() || key.length()>256 || expectedError<0 || expectedError>Short.MAX_VALUE)throw new IllegalArgumentException("invalid coordinator key expectation"); }
}
