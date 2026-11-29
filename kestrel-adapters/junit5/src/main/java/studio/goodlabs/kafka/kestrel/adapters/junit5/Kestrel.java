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
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/**
 * Declares the backend a test class or method runs scenarios on, and enables {@link Scenarios} as a parameter.
 *
 * <p>The extension owns the lifecycle: one backend registry for the whole test run, closed when the run ends,
 * and every session closed on every exit path. A test never starts or stops a backend itself.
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
public @interface Kestrel {

    /** The backend's name, as its provider registers it, for example {@code kfake}. */
    String backend();

    /** Backend options as {@code name=value}; what a backend accepts is its own to document. */
    String[] options() default {};

    /**
     * For a test that declares a {@code ClusterHandle} parameter (ADR-0014): how many brokers the cluster has.
     * Ignored by {@link Scenarios}, whose scenario carries its own cluster.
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
     * stricter than the domain default when no policy is given (ADR-0008).
     */
    InapplicablePolicy inapplicable() default InapplicablePolicy.INAPPLICABLE_IS_FAILURE;
}
