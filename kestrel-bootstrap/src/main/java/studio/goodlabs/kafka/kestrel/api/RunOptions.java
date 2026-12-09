// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;

/**
 * How and where one run executes. Neither choice changes what the definition means or how it is identified; the
 * same definition can run with different options.
 *
 * @param target where the run executes
 * @param evidenceRetention what the terminal result keeps of the evidence the verdict was judged on
 */
public record RunOptions(ExecutionTarget target, EvidenceRetention evidenceRetention) {
    /** What {@link RunHandle.Result#judgedEvidence()} keeps. It never affects the outcome. */
    public enum EvidenceRetention {
        /** Keep only the evidence summary on the scenario result; {@code judgedEvidence} stays empty. The default. */
        SUMMARY_ONLY,
        /** Also keep the full evidence the verdict was judged on, when the run captured a complete trace. Held for
         * as long as the result is referenced. */
        RETAIN_JUDGED_EVIDENCE
    }
    public RunOptions {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(evidenceRetention, "evidenceRetention");
    }
    /** Options with {@link EvidenceRetention#SUMMARY_ONLY}. */
    public RunOptions(ExecutionTarget target) { this(target, EvidenceRetention.SUMMARY_ONLY); }
}
