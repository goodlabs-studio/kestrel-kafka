// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.ArrayList;
import java.util.List;

/**
 * Releases what a session owns, step by step, so that one step failing never keeps a later one from running: the broker container
 * is the last thing released and must never be left running because an earlier step threw. Steps run in the reverse of the order
 * they were added, like resources of a try-with-resources. Every step is attempted; the first failure is the one reported and the
 * others are attached to it as suppressed. A step that succeeded is not run again, so running the cleanup again retries exactly
 * what failed. An error the JVM cannot go on after is rethrown after the remaining steps have been attempted, never swallowed.
 */
final class Cleanup {

    private static final class Step {
        final String name;
        final Runnable action;
        boolean done;

        Step(String name, Runnable action) {
            this.name = name;
            this.action = action;
        }
    }

    private final List<Step> steps = new ArrayList<>();

    /** Adds a step; a step added later runs earlier. */
    synchronized Cleanup add(String name, Runnable action) {
        steps.add(new Step(name, action));
        return this;
    }

    /** Runs every step not yet done and returns the first failure with the others suppressed, or null when everything is released. */
    synchronized RuntimeException run() {
        Throwable first = null;
        for (int i = steps.size() - 1; i >= 0; i--) {
            Step step = steps.get(i);
            if (step.done) {
                continue;
            }
            try {
                step.action.run();
                step.done = true;
            } catch (Throwable failed) {
                if (first == null) {
                    first = failed;
                } else if (first != failed) {
                    first.addSuppressed(failed);
                }
            }
        }
        if (first == null) {
            return null;
        }
        if (first instanceof Error error) {
            throw error;
        }
        if (first instanceof RuntimeException runtime) {
            return runtime;
        }
        return new IllegalStateException("a cleanup step failed", first);
    }

    /** The names of the steps that have not yet succeeded, in the order they would run: what a failed release left owned. */
    synchronized List<String> pending() {
        List<String> pending = new ArrayList<>();
        for (int i = steps.size() - 1; i >= 0; i--) {
            if (!steps.get(i).done) {
                pending.add(steps.get(i).name);
            }
        }
        return pending;
    }
}
