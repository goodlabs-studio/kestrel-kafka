// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;

/** Target and diagnostic retention are execution choices, not part of definition identity. */
public record RunOptions(ExecutionTarget target, EvidenceRetention evidenceRetention) {
    public enum EvidenceRetention { SUMMARY_ONLY, RETAIN_JUDGED_EVIDENCE }
    public RunOptions {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(evidenceRetention, "evidenceRetention");
    }
    public RunOptions(ExecutionTarget target) { this(target, EvidenceRetention.SUMMARY_ONLY); }
}
