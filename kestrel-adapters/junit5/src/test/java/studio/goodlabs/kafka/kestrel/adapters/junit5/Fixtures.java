// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Test classes the tests run through the engine test kit, never by the build itself (they carry the
 * {@code kestrel-fixture} tag, which the module's test task excludes). Every one runs on a backend that cannot honour
 * a fault, so a scenario that needs one is {@code Unsupported}.
 */
final class Fixtures {

    private Fixtures() {}

    static final ClusterSpecification SPEC = new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));

    /** Needs a fault the backend does not have: Unsupported at preflight. */
    static Scenario needsAFault() {
        RequestSelector produce = RequestSelector.of(
                KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
        FaultRule rule = new FaultRule(
                new RuleId("once"), produce, RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER));
        return new Scenario(
                "needs-a-fault", SPEC, Set.of(), List.of(new Step.Inject(rule)),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion(new RuleId("once"), 1)),
                Duration.ofSeconds(5));
    }

    /** Nothing to assert: a mis-defined scenario, which the engine reports as Invalid. */
    static Scenario assertsNothing() {
        return new Scenario("asserts-nothing", SPEC, Set.of(), List.of(), List.of(), Duration.ofSeconds(5));
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "inmemory-stub")
    static class DefaultPolicies {
        @Test
        void unsupported(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }

        @Test
        void invalid(Scenarios scenarios) {
            scenarios.run(assertsNothing());
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(
            backend = "inmemory-stub",
            unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP,
            inapplicable = InapplicablePolicy.INAPPLICABLE_IS_SKIP)
    static class EverythingSkippableIsSkipped {
        @Test
        void unsupported(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }

        @Test
        void invalid(Scenarios scenarios) {
            scenarios.run(assertsNothing());
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "inmemory-stub")
    static class AMethodOverridesTheClass {
        @Test
        @Kestrel(backend = "inmemory-stub", unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)
        void skipsHere(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }

        @Test
        void failsHere(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }
    }

    @Tag("kestrel-fixture")
    static class NoAnnotation {
        @org.junit.jupiter.api.extension.ExtendWith(KestrelExtension.class)
        @Test
        void test(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "no-such-backend")
    static class UnknownBackend {
        @Test
        void test(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "inmemory-stub", options = {"not-a-pair"})
    static class MalformedOption {
        @Test
        void test(Scenarios scenarios) {
            scenarios.run(needsAFault());
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "counting")
    static class FirstOnTheCountingBackend {
        @Test
        void one(Scenarios scenarios) {
            org.junit.jupiter.api.Assertions.assertThrows(ScenarioNotVerifiedError.class, () -> scenarios.run(needsAFault()));
        }

        @Test
        void two(Scenarios scenarios) {
            org.junit.jupiter.api.Assertions.assertThrows(ScenarioNotVerifiedError.class, () -> scenarios.run(needsAFault()));
        }
    }

    @Tag("kestrel-fixture")
    @Kestrel(backend = "counting")
    static class SecondOnTheCountingBackend {
        @Test
        void three(Scenarios scenarios) {
            org.junit.jupiter.api.Assertions.assertThrows(ScenarioNotVerifiedError.class, () -> scenarios.run(needsAFault()));
        }
    }
}
