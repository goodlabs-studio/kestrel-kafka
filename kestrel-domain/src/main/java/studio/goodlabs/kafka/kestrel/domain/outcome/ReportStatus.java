// -- KESTREL License --------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- End KESTREL License ----------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

/** How a scenario is shown in a report. Exactly one status is {@link #PASSED}. */
public enum ReportStatus {
    PASSED,
    FAILED,
    UNSUPPORTED,
    INAPPLICABLE,
    INVALID,
    CANCELLED,
    ERROR
}
