// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

/**
 * An {@link EvidenceAssertion} could not make its check on the evidence it was given: a witness covers too
 * little, a read stopped at its bound, the run did not exercise what the check is about. The run ends
 * {@code Invalid}: an assertion that cannot decide never passes and never fails the system under test.
 */
public final class AssertionEvidenceException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public AssertionEvidenceException(String message) {
        super(message);
    }
}
