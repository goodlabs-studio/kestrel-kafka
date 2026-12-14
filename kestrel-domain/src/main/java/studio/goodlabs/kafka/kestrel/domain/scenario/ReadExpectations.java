// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * What a hand-assembled definition requires its data reads to have returned: the read (the action) holds none of it, and this collects it, beside the
 * plan, into the one {@link ActorReadOracle} the definition states, keyed by the {@link ActionRef} the author holds.
 *
 * <p>This is the explicit-reference form, for a definition that names the actions it judges (a fixture, a statement about an action another plan
 * added). An experiment authored with a {@link PlanBuilder} states a read where it adds it ({@link PlanBuilder#operation}, {@link Operation#expecting},
 * {@link Expect}), which is the same statement without writing or counting an identity; each method here is that statement bound to the reference it is
 * given.
 */
public final class ReadExpectations {
    private final List<Function<String, ActorReadOracle.Expected>> reads = new ArrayList<>();

    /** The records, as an assertion states them. */
    public static List<ActorReadOracle.ExpectedRecord> records(List<Catalogue.ExpectedRecord> records) {
        return records.stream().map(r -> new ActorReadOracle.ExpectedRecord(r.partition(), r.offset(), r.key(), r.value())).toList();
    }

    private ReadExpectations add(ActionRef action, Statement statement) {
        var read = (Statement.Read) statement;
        reads.add(topic -> read.of().apply(action, topic));
        return this;
    }

    /** A readback of the plan topic must have returned these records, as a prefix of each partition. */
    public ReadExpectations readback(ActionRef action, ReadIsolation isolation, List<Catalogue.ExpectedRecord> records) { return add(action, Expect.readback(isolation, records)); }

    /** A read of several topics must have returned these records, per topic, as a prefix of each partition. */
    public ReadExpectations topics(ActionRef action, ReadIsolation isolation, List<ActorReadOracle.TopicPrefix> topics) { return add(action, Expect.topics(isolation, topics)); }

    /** A window over one partition must have shown exactly these values, in order, and nothing else. An empty topic is the plan topic. */
    public ReadExpectations window(ActionRef action, ReadIsolation isolation, String windowTopic, int partition, List<String> values) {
        return add(action, Expect.window(isolation, windowTopic, partition, values));
    }

    /**
     * A window over one partition that names an independent log witness must have shown exactly the values of that witness's complete log (#525, S23): the
     * comparison is the definition's statement, and the request that names the witness requires it. An empty topic is the plan topic.
     */
    public ReadExpectations agreesWithLog(ActionRef action, ReadIsolation isolation, String windowTopic, int partition, String witness) {
        return add(action, Expect.agreesWithLog(isolation, windowTopic, partition, witness));
    }

    /** A committed window over one partition must have shown nothing. */
    public ReadExpectations nothingCommitted(ActionRef action, TopicRef windowTopic, int partition) { return add(action, Expect.nothingCommitted(windowTopic, partition)); }

    public boolean isEmpty() { return reads.isEmpty(); }

    /** The assertion that states the collected reads over the plan topic {@code planTopic}; empty when the plan reads nothing. */
    public Optional<ActorReadOracle> oracle(String planTopic) {
        return reads.isEmpty() ? Optional.empty() : Optional.of(new ActorReadOracle(reads.stream().map(r -> r.apply(planTopic)).toList()));
    }
}
