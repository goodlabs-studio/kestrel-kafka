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
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * What an authored plan requires its data reads to have returned (consolidation design 8, #525 S21): the read (the action) holds none of it, and this
 * collects it, beside the plan, into the one {@link ActorReadOracle} the definition states. An author adds a read to the plan (naming the topics and
 * partitions, the isolation and how much to read) and states its records with the {@link ActionRef} the plan handed back, so the request and the
 * expectation are two statements that never share a record. The plan's topic, which a read that names no other topic addresses, is given when the
 * assertion is built ({@link #oracle}), so a recipe may collect its statements before it knows the topic.
 */
public final class ReadExpectations {
    private final List<Function<String, ActorReadOracle.Expected>> reads = new ArrayList<>();

    /** The records, as an assertion states them. */
    public static List<ActorReadOracle.ExpectedRecord> records(List<Catalogue.ExpectedRecord> records) {
        return records.stream().map(r -> new ActorReadOracle.ExpectedRecord(r.partition(), r.offset(), r.key(), r.value())).toList();
    }

    /** A readback of the plan topic must have returned these records, as a prefix of each partition. */
    public ReadExpectations readback(ActionRef action, ReadIsolation isolation, List<Catalogue.ExpectedRecord> records) {
        var stated = records(records); // copied now: the list an author keeps appending to is not the statement
        reads.add(topic -> new ActorReadOracle.Prefix(action, ActorReadReport.Kind.READBACK, isolation, List.of(new ActorReadOracle.TopicPrefix(topic, stated))));
        return this;
    }

    /** A read of several topics must have returned these records, per topic, as a prefix of each partition. */
    public ReadExpectations topics(ActionRef action, ReadIsolation isolation, List<ActorReadOracle.TopicPrefix> topics) {
        reads.add(topic -> new ActorReadOracle.Prefix(action, ActorReadReport.Kind.READ_TOPICS, isolation, topics));
        return this;
    }

    /** A window over one partition must have shown exactly these values, in order, and nothing else. An empty topic is the plan topic. */
    public ReadExpectations window(ActionRef action, ReadIsolation isolation, String windowTopic, int partition, List<String> values) {
        reads.add(topic -> new ActorReadOracle.Window(action, ActorReadReport.Kind.READ_WINDOW, isolation, windowTopic.isEmpty() ? topic : windowTopic, partition, values));
        return this;
    }

    /**
     * A window over one partition that names an independent log witness must have shown exactly the values of that witness's complete log (#525, S23): the
     * comparison is the definition's statement, and the request that names the witness requires it. An empty topic is the plan topic.
     */
    public ReadExpectations agreesWithLog(ActionRef action, ReadIsolation isolation, String windowTopic, int partition, String witness) {
        reads.add(topic -> new ActorReadOracle.Log(action, isolation, windowTopic.isEmpty() ? topic : windowTopic, partition, witness));
        return this;
    }

    /** A committed window over one partition must have shown nothing. */
    public ReadExpectations nothingCommitted(ActionRef action, TopicRef windowTopic, int partition) {
        reads.add(topic -> new ActorReadOracle.Window(action, ActorReadReport.Kind.NO_COMMITTED_RECORDS, ReadIsolation.READ_COMMITTED, windowTopic.resolve(topic), partition, List.of()));
        return this;
    }

    public boolean isEmpty() { return reads.isEmpty(); }

    /** The assertion that states the collected reads over the plan topic {@code planTopic}; empty when the plan reads nothing. */
    public Optional<ActorReadOracle> oracle(String planTopic) {
        return reads.isEmpty() ? Optional.empty() : Optional.of(new ActorReadOracle(reads.stream().map(r -> r.apply(planTopic)).toList()));
    }
}
