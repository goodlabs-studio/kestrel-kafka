// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.extension.ExtendWith;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/**
 * Declares the backend a test class or method runs on, and makes the test's parameters {@link studio.goodlabs.kafka.kestrel.api.Kestrel}
 * (the one facade, over the shared registry, with the backend below as its default target), {@link Scenarios} (the outcome policy over
 * it) and {@code ClusterHandle} (a cluster opened for the test) available.
 *
 * <p>The extension is a layer over the facade, not a second way to execute: every run and every cluster goes through
 * {@code Kestrel}, with the admission, the runner and the outcome taxonomy that Java and remote callers share. It owns the
 * lifecycle: one backend registry for the whole test run, closed when the run ends, and for each test one facade that is closed
 * when the test ends, on every exit path, which cancels a run still going and closes every cluster still open. A failed cleanup
 * fails the test and is not swallowed. A test never starts or stops a backend itself.
 *
 * <p>Only a scenario that {@code Passed} passes the test. The policies below decide only whether a scenario
 * that was not verified <em>fails</em> or is <em>aborted</em> (reported as such, never as passed); they are
 * explicit and never inferred from the environment. {@code Invalid}, {@code InfrastructureError},
 * {@code Cancelled} and {@code Failed} always fail.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.TYPE, ElementType.METHOD})
@ExtendWith(KestrelExtension.class)
public @interface KestrelTest {

    /** The backend's name, as its provider registers it, for example {@code kfake}. */
    String backend();

    /** Backend options as {@code name=value}; what a backend accepts is its own to document. */
    String[] options() default {};

    /**
     * The managed executors the test's facade installs, by provider class (each needs a public no-argument constructor), so that a
     * request may name one with {@code managed(reference)}. Nothing is discovered: an executor that is not listed does not exist for
     * the test, and naming it is a {@code NoSuchElementException}.
     */
    @Spi
    Class<? extends ActorExecutorProvider>[] executors() default {};

    /**
     * For a test that declares a {@code ClusterHandle} parameter (ADR-0014): how many brokers the cluster has.
     * Ignored for a scenario, which carries its own cluster.
     */
    int brokers() default 1;

    /** For a {@code ClusterHandle} parameter: topics as {@code name} or {@code name:partitions} (one partition by default). */
    String[] topics() default {};

    /** For a {@code ClusterHandle} parameter: the Kafka release the cluster targets, {@code major.minor}. */
    String kafka() default "3.7";

    /**
     * For a {@code ClusterHandle} parameter: capability ids the test will use, declared so that an absence is found
     * before anything is provisioned (the opening is {@code Unsupported}, which {@link #unsupported()} decides).
     */
    String[] requires() default {};

    /**
     * What an {@code Unsupported} scenario does to the test. Failing is the default: a scenario that could not
     * run is an unproven recovery.
     */
    SuitePolicy unsupported() default SuitePolicy.UNSUPPORTED_IS_FAILURE;

    /**
     * What an {@code Inapplicable} scenario does to the test. Failing is the default here too, deliberately
     * the same as {@code SuitePolicy#failsBuild(ScenarioOutcome)} and the remote suite policy (ADR-0008): skipping is explicit.
     */
    InapplicablePolicy inapplicable() default InapplicablePolicy.INAPPLICABLE_IS_FAILURE;
}
