// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.stream.Collectors;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ReportStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/**
 * ADR-0008's outcome table, as one pure function. Only {@code Passed} returns. The one decision that is not
 * fixed is whether an {@code Unsupported} or {@code Inapplicable} scenario fails or aborts, and that is the
 * domain's own {@link SuitePolicy#failsBuild(ScenarioOutcome, InapplicablePolicy)}, asked with the explicit
 * policies of the annotation, so the adapter holds no second opinion about it. A scenario that is neither passed
 * nor allowed to be skipped can only fail.
 */
final class OutcomeMapping {

    private OutcomeMapping() {}

    static ScenarioResult map(String scenario, ScenarioResult result, SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        ScenarioOutcome outcome = result.outcome();
        String variant = result.selection().map(s -> " (variant " + s.variant() + ")").orElse("");
        String head = "scenario '" + scenario + "'" + variant + " ";
        ReportStatus status = outcome.status();
        if (status == ReportStatus.PASSED) {
            return result;
        }
        if (outcome instanceof ScenarioOutcome.Failed failed) {
            throw new ScenarioFailedError(
                    head + "failed (" + failed.reason() + "): " + failed.detail() + assertions(failed), result);
        }
        if (outcome instanceof ScenarioOutcome.Unsupported unsupportedOutcome) {
            String message = head + "is unsupported at " + unsupportedOutcome.stage() + ", missing "
                    + unsupportedOutcome.missing() + ": " + unsupportedOutcome.detail();
            if (!unsupported.failsBuild(outcome, inapplicable)) {
                throw new TestAbortedException(message + " (aborted, not passed: " + unsupported + ")");
            }
            throw new ScenarioNotVerifiedError(message, result);
        }
        if (outcome instanceof ScenarioOutcome.Inapplicable inapplicableOutcome) {
            String message = head + "is inapplicable to this Kafka target: " + inapplicableOutcome.detail();
            if (!unsupported.failsBuild(outcome, inapplicable)) {
                throw new TestAbortedException(message + " (aborted, not passed: " + inapplicable + ")");
            }
            throw new ScenarioNotVerifiedError(message, result);
        }
        if (outcome instanceof ScenarioOutcome.Invalid invalid) {
            throw new ScenarioNotVerifiedError(head + "is invalid: " + invalid.detail(), result);
        }
        if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            throw new ScenarioInfrastructureException(head + "hit an infrastructure error: " + error.detail(), result);
        }
        if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
            throw new ScenarioCancelledException(head + "was cancelled: " + cancelled.detail(), result);
        }
        // A new outcome kind must be mapped here on purpose; until it is, it is a failure and never a pass.
        throw new ScenarioNotVerifiedError(head + "ended with an outcome this adapter does not know: " + outcome, result);
    }

    /**
     * A cluster that was asked for and not opened (it never ran a scenario). Mapped by the same table, so an unsupported
     * cluster fails or aborts by the same explicit policy; it can never return, because a result that is not a handle
     * is never a pass.
     */
    static void notOpened(String what, ScenarioResult result, SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        map(what, result, unsupported, inapplicable);
        throw new ScenarioNotVerifiedError(what + " was not opened but the outcome said it passed: " + result, result);
    }

    private static String assertions(ScenarioOutcome.Failed failed) {
        if (failed.assertions().isEmpty()) {
            return "";
        }
        return failed.assertions().stream()
                .map(OutcomeMapping::line)
                .collect(Collectors.joining("", "\nassertions:", ""));
    }

    private static String line(AssertionResult result) {
        return "\n  " + (result.passed() ? "held:   " : "FAILED: ") + result.assertion()
                + (result.detail().isEmpty() ? "" : " (" + result.detail() + ")");
    }
}
