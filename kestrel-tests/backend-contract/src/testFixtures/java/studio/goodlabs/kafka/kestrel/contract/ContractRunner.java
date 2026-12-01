// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;

/**
 * Runs every {@code @Test} method of a contract against one double, as the bites tests do to prove a contract is not vacuous, and
 * keeps three outcomes apart:
 *
 * <ul>
 *   <li>an {@link AssertionError} is the contract <em>detecting</em> the double's departure;
 *   <li>a {@link TestAbortedException} is a <em>skip</em> (the contract does not apply);
 *   <li>anything else (another exception, a real-time watchdog, a leaked session, a hung method, a failure to set up) is an
 *       <em>infrastructure failure</em>, never counted as detection: it says nothing about the contract.
 * </ul>
 *
 * <p>Each method gets a double of its own (so nothing one method leaves can change another) and, when the double runs on a clock a
 * test controls, a {@link LogicalDeadlineDriver} that concludes an observation wait for an event nobody can cause at its logical
 * deadline. The record of which methods detected the departure is compared with the methods that must (see {@link
 * FlawExpectations}), so an assertion elsewhere is reported as unrelated and not taken for proof.
 */
public final class ContractRunner {

    /** What one contract method did against one double. */
    public enum Verdict {
        /** It passed: the double conformed as far as this method looks. */
        PASSED,
        /** An assertion of the contract failed: the departure was detected. */
        DETECTED,
        /** The method does not apply to this double. */
        SKIPPED,
        /** Anything else. Never counted as detection. */
        INFRASTRUCTURE_FAILURE
    }

    /** A contract instance prepared for one method, with the double behind it. */
    public record Target<C>(C contract, ObservingBackend backend) {}

    /** One method's outcome. */
    public record MethodOutcome(String method, Verdict verdict, Throwable cause, Duration elapsed, int clockAdvances) {}

    /** The outcomes of every method of a contract against one double. */
    public record Run(String contract, String label, List<MethodOutcome> outcomes) {

        /** The methods whose assertions failed: the ones that detected the departure. */
        public Set<String> detectedBy() {
            return with(Verdict.DETECTED);
        }

        public Set<String> skipped() {
            return with(Verdict.SKIPPED);
        }

        public List<MethodOutcome> infrastructureFailures() {
            return outcomes.stream().filter(o -> o.verdict() == Verdict.INFRASTRUCTURE_FAILURE).toList();
        }

        /** Fails if any method ended in a way that says nothing about the contract. */
        public Run requireNoInfrastructureFailure() {
            List<MethodOutcome> bad = infrastructureFailures();
            if (!bad.isEmpty()) {
                AssertionError error = new AssertionError(label + ": " + bad.size() + " contract method(s) ended in an infrastructure"
                        + " failure, which is never taken for detection: "
                        + bad.stream().map(o -> o.method() + " -> " + o.cause()).toList());
                bad.forEach(o -> error.addSuppressed(o.cause()));
                throw error;
            }
            return this;
        }

        /**
         * Requires that the departure was detected by the contract methods that are meant to detect it, and by no other: a failure
         * elsewhere is not proof that the intended assertion caught the flaw, it is reported as unrelated. Infrastructure failures
         * fail first. With {@code -Dkestrel.flaw.record=<dir>} the run is recorded as the expectation instead (for deliberate
         * re-baselining after a reviewed change).
         */
        public Run requireDetectedAsExpected() {
            Set<String> actual = detectedBy();
            Set<String> errors = pinnableErrors();
            // Only a plain exception of the contract's own flow can be an expected collateral of a flaw (an answer that is absent
            // where the contract reads it). A watchdog, a leak, a hang or a failure of the clock never can, and it fails first, a
            // recording run included: a detector set shortened by a hang must never become the expectation.
            Set<String> unpinnable = new TreeSet<>();
            infrastructureFailures().stream().filter(o -> !pinnable(o)).forEach(o -> unpinnable.add(o.method() + " -> " + o.cause()));
            if (!unpinnable.isEmpty()) {
                requireNoInfrastructureFailure();
            }
            if (FlawExpectations.recording(contract, label, actual, errors, skipped(), outcomes.size())) {
                return this;
            }
            Set<String> expected = FlawExpectations.expected(contract, label);
            Set<String> expectedErrors = FlawExpectations.expectedErrors(contract, label);
            // Every deliberate-flaw detector is exact. Stress coverage is separate.
            Set<String> unrelated = new TreeSet<>(actual);
            unrelated.removeAll(expected);
            Set<String> missed = new TreeSet<>(expected);
            missed.removeAll(actual);
            Set<String> unexpectedErrors = new TreeSet<>(errors);
            unexpectedErrors.removeAll(expectedErrors);
            Set<String> missedErrors = new TreeSet<>(expectedErrors);
            missedErrors.removeAll(errors);
            // What is skipped is part of the outcome: a method that was applicable and ran must still run, and one that is skipped must
            // still be skipped. Otherwise a contract method that starts to skip (a capability assumption that no longer holds) would pass
            // as not having detected anything, which is what a skip looks like, and no check would see it.
            Set<String> expectedSkips = FlawExpectations.expectedSkipped(contract, label);
            Set<String> skipsNow = skipped();
            Set<String> newlySkipped = new TreeSet<>(skipsNow);
            newlySkipped.removeAll(expectedSkips);
            Set<String> noLongerSkipped = new TreeSet<>(expectedSkips);
            noLongerSkipped.removeAll(skipsNow);
            if (!newlySkipped.isEmpty() || !noLongerSkipped.isEmpty()) {
                throw new AssertionError(label + " (" + contract + "): the methods that are skipped are not the expected ones. Now skipped"
                        + " and not expected to be: " + newlySkipped + "; expected to be skipped and not: " + noLongerSkipped
                        + ". An applicable contract test that is skipped verifies nothing.");
            }
            if (!unrelated.isEmpty() || !missed.isEmpty() || !unexpectedErrors.isEmpty() || !missedErrors.isEmpty()) {
                throw new AssertionError(label + " (" + contract + "): detection is not by the intended contract tests. Expected "
                        + expected + ", detected by " + actual + "; unrelated failures " + unrelated + "; intended but passing "
                        + missed + "; why the unrelated ones failed " + why(unrelated) + "; unexpected errors " + unexpectedErrors + "; expected errors that did not occur " + missedErrors
                        + "; skipped " + skipped());
            }
            FlawExpectations.requireMatrix(contract, outcomes.size());
            return this;
        }

        private String why(Set<String> methods) {
            StringBuilder text = new StringBuilder();
            for (MethodOutcome o : outcomes) {
                if (methods.contains(o.method()) && o.cause() != null) {
                    String message = String.valueOf(o.cause().getMessage());
                    text.append("\n  ").append(o.method()).append(": ").append(message, 0, Math.min(message.length(), 600));
                }
            }
            return text.toString();
        }

        /** {@code method:Exception} of each method that ended in a plain exception rather than an assertion (never detection). */
        private Set<String> pinnableErrors() {
            Set<String> names = new TreeSet<>();
            infrastructureFailures().stream().filter(Run::pinnable)
                    .forEach(o -> names.add(o.method() + ":" + o.cause().getClass().getSimpleName()));
            return names;
        }

        private static boolean pinnable(MethodOutcome outcome) {
            Throwable cause = outcome.cause();
            return outcome.verdict() == Verdict.INFRASTRUCTURE_FAILURE && cause != null
                    && !(cause instanceof ObservationProbe.WatchdogExpired) && !(cause instanceof AssertionError)
                    && !(cause instanceof IllegalStateException) && !(cause instanceof InterruptedException);
        }

        private Set<String> with(Verdict verdict) {
            Set<String> names = new TreeSet<>();
            outcomes.stream().filter(o -> o.verdict() == verdict).forEach(o -> names.add(o.method()));
            return names;
        }
    }

    /** The real-time bound of one contract method: a hang guard, never a verdict. */
    private static final Duration METHOD_WATCHDOG = Duration.ofMinutes(5);

    private ContractRunner() {}

    /** The {@code @Test} methods declared by {@code contractType}, in a stable order. */
    public static List<Method> testMethods(Class<?> contractType) {
        List<Method> methods = new ArrayList<>();
        for (Method method : contractType.getDeclaredMethods()) {
            if (method.isAnnotationPresent(Test.class)) {
                methods.add(method);
            }
        }
        methods.sort(Comparator.comparing(Method::getName));
        return methods;
    }

    /**
     * Runs every test method of {@code contractType}. {@code factory} builds the double and the contract on the clock it is given,
     * once per method; a double that does not use the clock (it runs on real time) is run as such.
     */
    public static <C> Run run(String label, Class<?> contractType, Function<ManualTimeSource, Target<C>> factory) {
        return run(label, contractType, List.of(contractType), factory);
    }

    /**
     * As {@link #run(String, Class, Function)} for a double that must satisfy several contracts at once: the methods of each are
     * run, named {@code Contract.method}. {@code expectationsKey} names the expectations file.
     */
    public static <C> Run run(String label, Class<?> expectationsKey, List<Class<?>> contractTypes,
            Function<ManualTimeSource, Target<C>> factory) {
        Class<?> contractType = expectationsKey;
        List<MethodOutcome> outcomes = new ArrayList<>();
        for (Class<?> type : contractTypes) {
            for (Method method : testMethods(type)) {
                MethodOutcome outcome = invoke(method, factory);
                outcomes.add(contractTypes.size() == 1 ? outcome
                        : new MethodOutcome(type.getSimpleName() + "." + outcome.method(), outcome.verdict(), outcome.cause(),
                                outcome.elapsed(), outcome.clockAdvances()));
            }
        }
        Run run = new Run(contractType.getSimpleName(), label, List.copyOf(outcomes));
        record(contractType, run);
        return run;
    }

    /** Runs the one test method {@code name} of {@code contractType}: for a flaw that is aimed at a single contract test (a cell). */
    public static <C> MethodOutcome runMethod(Class<?> contractType, String name, Function<ManualTimeSource, Target<C>> factory) {
        Method method = testMethods(contractType).stream().filter(m -> m.getName().equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError(contractType.getSimpleName() + " declares no @Test method " + name));
        return invoke(method, factory);
    }

    /** Wait for all explicitly owned descendants, including actors launched while another actor was being joined. */
    private static String awaitThreadsOfTheRun(RunWaits waits, Thread driver) {
        Thread self = Thread.currentThread();
        while (true) {
            Thread next = waits.actors().stream().filter(t -> t != self && t != driver
                    && t.getState() != Thread.State.TERMINATED).findFirst().orElse(null);
            if (next == null) return null;
            if (next.getState() == Thread.State.NEW) return next.getName() + " (registered but not launched)";
            try {
                RunWaits.join(next, 5_000);
            } catch (ObservationProbe.WatchdogExpired e) {
                next.interrupt();
                return next.getName() + " (termination watchdog expired)";
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return next.getName();
            }
        }
    }

    private static <C> MethodOutcome invoke(Method method, Function<ManualTimeSource, Target<C>> factory) {
        long started = System.nanoTime();
        AtomicReference<Verdict> verdict = new AtomicReference<>(Verdict.PASSED);
        AtomicReference<Throwable> cause = new AtomicReference<>();
        int[] advances = new int[1];
        ThreadGroup group = new ThreadGroup("contract-run-" + method.getName());
        // Registration is the authoritative participant set; a registered wait's release condition complements JVM blocked state.
        RunWaits waits = RunWaits.open(group);
        Thread runner = new Thread(group, () -> {
            ManualTimeSource time = new ManualTimeSource();
            Target<C> target;
            try {
                target = factory.apply(time);
            } catch (Throwable t) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(t);
                waits.interruptActors();
                return;
            }
            // The double is driven for this run, and no other: a stimulus from a thread outside it is refused where it enters.
            target.backend().bindToRun(waits);
            LogicalDeadlineDriver driver = new LogicalDeadlineDriver(time, waits, target.backend()::deliveryInFlight, target.backend()::isDeliveryThread);
            Throwable thrown = null;
            Throwable setup = null;
            String lingering = null;
            try {
                try {
                    method.invoke(target.contract());
                } catch (InvocationTargetException e) {
                    thrown = e.getCause();
                } catch (Throwable t) {
                    setup = t;
                }
                // The threads the method started end with it: the driver still serves their waits, and a thread that does not end
                // is no detection either.
                lingering = awaitThreadsOfTheRun(waits, driver.actor());
            } finally {
                driver.close(); // ends the driver's thread, so its count of moves is final
                advances[0] = driver.advances();
            }
            if (lingering != null) waits.interruptActors();
            Throwable leak = null;
            try {
                // The sessions are closed whether the contract passed or caught the flaw: nothing they scheduled may outlive them.
                target.backend().assertNoOutstandingVirtualWork();
            } catch (Throwable t) {
                leak = t;
            }
            if (setup != null) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(setup);
            } else if (driver.failure() != null) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(driver.failure());
            } else if (waits.infrastructureFailure() != null) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(waits.infrastructureFailure());
            } else if (lingering != null) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(new IllegalStateException("a thread the contract method started did not end: " + lingering, thrown));
            } else if (leak != null) {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                if (thrown != null) {
                    leak.addSuppressed(thrown);
                }
                cause.set(leak);
            } else if (thrown == null) {
                verdict.set(Verdict.PASSED);
            } else if (thrown instanceof TestAbortedException) {
                verdict.set(Verdict.SKIPPED);
                cause.set(thrown);
            } else if (thrown instanceof AssertionError) {
                verdict.set(Verdict.DETECTED);
                cause.set(thrown);
            } else {
                verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
                cause.set(!driver.stallDiagnosis().isEmpty()
                        ? new IllegalStateException(thrown + "\nthe run's threads at 20 s: " + driver.stallDiagnosis(), thrown)
                        : thrown);
            }
        }, "contract-run-" + method.getName());
        runner.setDaemon(true);
        waits.start(runner);
        try {
            runner.join(METHOD_WATCHDOG.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (runner.isAlive()) {
            waits.interruptActors();
            waits.close();
            // Decided here and returned from here: the interrupted runner can still unwind and write its own verdict (an assertion
            // error from the interruption, say) a moment later, and a hang must never be read back as a detection.
            return new MethodOutcome(method.getName(), Verdict.INFRASTRUCTURE_FAILURE,
                    new IllegalStateException(method.getName() + " did not end within " + METHOD_WATCHDOG + " of real time"),
                    Duration.ofNanos(System.nanoTime() - started), advances[0]);
        }
        // A failure outside the reflected contract call (including an uncaught exception in the root or an owned child)
        // must not leave the initially optimistic verdict in place.
        if (waits.infrastructureFailure() != null && verdict.get() != Verdict.INFRASTRUCTURE_FAILURE) {
            verdict.set(Verdict.INFRASTRUCTURE_FAILURE);
            cause.set(waits.infrastructureFailure());
        }
        if (verdict.get() == Verdict.INFRASTRUCTURE_FAILURE) waits.interruptActors();
        waits.close();
        return new MethodOutcome(method.getName(), verdict.get(), cause.get(), Duration.ofNanos(System.nanoTime() - started), advances[0]);
    }

    // --- opt-in timing output ---

    private static final String PERF_DIR = System.getProperty("kestrel.perf.dir");
    private static final Object PERF_LOCK = new Object();

    private static void record(Class<?> contractType, Run run) {
        if (PERF_DIR == null) {
            return;
        }
        synchronized (PERF_LOCK) {
            try {
                Path dir = Path.of(PERF_DIR);
                Files.createDirectories(dir);
                StringBuilder rows = new StringBuilder();
                for (MethodOutcome o : run.outcomes()) {
                    rows.append(contractType.getSimpleName()).append(',').append(run.label()).append(',').append(o.method()).append(',')
                            .append(o.verdict()).append(',').append(o.elapsed().toMillis()).append(',').append(o.clockAdvances())
                            .append(',').append(o.verdict() == Verdict.INFRASTRUCTURE_FAILURE && o.cause() != null
                                    ? (o.cause().getClass().getName() + " " + o.cause().getMessage()).replaceAll("[,\\r\\n]+", " ")
                                    : "")
                            .append('\n');
                }
                Files.writeString(dir.resolve("bites-durations.csv"), rows, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new IllegalStateException("the timing output could not be written", e);
            }
        }
    }
}
