// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.Objects;

/**
 * How a run treats its evidence and how long its cleanup may take. It is the policy part of an {@link ExecutionRequest}; a suite
 * policy ({@code SuitePolicy}, {@code InapplicablePolicy}) stays outside it because it decides a build status, never an outcome.
 *
 * @param evidence what {@link RunHandle.Result#judgedEvidence()} keeps; it never affects the outcome
 * @param cleanupBound how long {@link RunHandle#close()} waits for the run to finish its own cleanup before it reports
 *        that the cleanup did not finish; positive
 */
public record RunPolicy(EvidenceRetention evidence, Duration cleanupBound) {
    /** What {@link RunHandle.Result#judgedEvidence()} keeps. It never affects the outcome. */
    public enum EvidenceRetention {
        /** Keep only the evidence summary on the scenario result; {@code judgedEvidence} stays empty. The default. */
        SUMMARY_ONLY,
        /** Also keep the full evidence the verdict was judged on, when the run captured a complete trace. Held for
         * as long as the result is referenced. */
        RETAIN_JUDGED_EVIDENCE
    }

    /** The cleanup bound of {@link #defaults()}. */
    public static final Duration DEFAULT_CLEANUP_BOUND = Duration.ofSeconds(15);

    public RunPolicy {
        Objects.requireNonNull(evidence, "evidence");
        Objects.requireNonNull(cleanupBound, "cleanupBound");
        if (cleanupBound.isNegative() || cleanupBound.isZero()) throw new IllegalArgumentException("positive cleanup bound required");
    }

    /** {@link EvidenceRetention#SUMMARY_ONLY} and a {@link #DEFAULT_CLEANUP_BOUND} cleanup bound. */
    public static RunPolicy defaults() { return new RunPolicy(EvidenceRetention.SUMMARY_ONLY, DEFAULT_CLEANUP_BOUND); }
    /** The same policy with another evidence retention. */
    public RunPolicy withEvidence(EvidenceRetention value) { return new RunPolicy(value, cleanupBound); }
    /** The same policy with another cleanup bound. */
    public RunPolicy withCleanupBound(Duration value) { return new RunPolicy(evidence, value); }
}
