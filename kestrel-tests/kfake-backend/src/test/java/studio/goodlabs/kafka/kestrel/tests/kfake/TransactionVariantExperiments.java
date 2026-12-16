// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Hand-authored operation-family experiments for the remaining transaction variants (#615): {@code ProduceAttempt}, {@code CommitAttempt} and
 * {@code AbandonTransaction}. They are held in tests and not registered in the catalogue, so nothing is claimed for a recipe that also uses the family.
 * {@code ObserveProducerIdentity} is refused by name on the consumer applications (the public clients expose neither producer id nor epoch).
 */
final class TransactionVariantExperiments {
    private TransactionVariantExperiments() {}

    static final String TOPIC = "orders";
    private static final RuleId REFUSE_END = new RuleId("refuse-end");

    /** A plain producer performs one ProduceAttempt and is judged on that attempt's answer. */
    static PortableScenario produceAttempt() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        // a keyed record exercises that ProduceAttempt preserves the supplied key (and Fixed partition) on both surfaces
        plan.operation("attempt", new ActorWorkload.ProduceAttempt("writer", new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a", "k"), 30_000, 0))
                .expecting(Expect.outcome(ActionAnswerOracle.AttemptOutcome.SUCCESS, Set.of()));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.producer("writer", 1)));
        var assertions = new ArrayList<Assertion>();
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.produce-attempt")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .assertions(assertions.toArray(Assertion[]::new))
                .deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    /** A transactional producer begins, performs a ProduceAttempt inside the transaction, commits, and closes. */
    static PortableScenario produceAttemptInTransaction() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("begin", new ActorWorkload.BeginTransaction("writer")).expecting(Expect.acknowledged());
        plan.operation("attempt", new ActorWorkload.ProduceAttempt("writer", new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a", "k"), 30_000, 0))
                .expecting(Expect.outcome(ActionAnswerOracle.AttemptOutcome.SUCCESS, Set.of()));
        plan.operation("commit", new ActorWorkload.EndTransaction("writer", true, 30_000, 0)).expecting(Expect.acknowledged());
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        return transactional(plan, "authored.produce-attempt-in-transaction");
    }

    /** A transactional producer begins, produces, commits by CommitAttempt, abandons the resolved producer, and the plan closes nothing further (abandon closes the actor). */
    static PortableScenario commitAttemptSucceeded() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("begin", new ActorWorkload.BeginTransaction("writer")).expecting(Expect.acknowledged());
        plan.operation("send", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000)).expecting(Expect.acknowledged());
        plan.operation("commit-attempt", new ActorWorkload.CommitAttempt("writer", 30_000)).expecting(Expect.commitSucceeded());
        plan.operation("abandon", new ActorWorkload.AbandonTransaction("writer", false, 5_000)).expecting(Expect.acknowledged());
        return transactional(plan, "authored.commit-attempt-succeeded");
    }

    /**
     * A transactional producer begins, produces, attempts a commit the broker refuses (PRODUCER_FENCED), abandons without a second EndTxn, and the definition
     * judges the refusal. The abort path of a leader-crash recipe is not claimed here; this is the commit-refusal contract the applications can exercise on kfake.
     */
    static PortableScenario commitAttemptRefusedThenAbandoned() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("begin", new ActorWorkload.BeginTransaction("writer")).expecting(Expect.acknowledged());
        plan.operation("send", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000)).expecting(Expect.acknowledged());
        plan.operation("commit-attempt", new ActorWorkload.CommitAttempt("writer", 30_000)).expecting(Expect.commitRefused(90));
        plan.operation("abandon", new ActorWorkload.AbandonTransaction("writer", false, 5_000)).expecting(Expect.acknowledged());
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.transactionalProducer("writer", "tx-variants")));
        var steps = new ArrayList<Step>();
        steps.add(new Step.Inject(new FaultRule(REFUSE_END, new RequestSelector(KafkaApiKey.of(26), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(90)))));
        steps.add(new Step.StartWorkload());
        steps.add(new Step.AwaitWorkload());
        var assertions = new ArrayList<Assertion>();
        assertions.add(new FaultAppliedAssertion(REFUSE_END, 1));
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        plan.assertions(TOPIC).clientOperations().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.commit-attempt-refused")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(Assertion[]::new))
                .deadline(Duration.ofMinutes(5)).buildPortable(workload);
    }

    /** A transactional producer begins, produces, and abandons with an abort attempt. */
    static PortableScenario abandonWithAbort() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("begin", new ActorWorkload.BeginTransaction("writer")).expecting(Expect.acknowledged());
        plan.operation("send", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000)).expecting(Expect.acknowledged());
        plan.operation("abandon", new ActorWorkload.AbandonTransaction("writer", true, 30_000)).expecting(Expect.acknowledged());
        return transactional(plan, "authored.abandon-with-abort");
    }

    private static PortableScenario transactional(PlanBuilder plan, String name) {
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.transactionalProducer("writer", "tx-variants")));
        var assertions = new ArrayList<Assertion>();
        plan.assertions(TOPIC).answers().ifPresent(assertions::add);
        plan.assertions(TOPIC).clientOperations().ifPresent(assertions::add);
        return ScenarioBuilder.named(name)
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .assertions(assertions.toArray(Assertion[]::new))
                .deadline(Duration.ofMinutes(5)).buildPortable(workload);
    }
}
