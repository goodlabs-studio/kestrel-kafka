// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The evidence the count generalisation is held to (#525, S19b): one named case per way a trace and its witnesses can bear on "no request of an API,
 * and no response reporting an error" and on "a bounded count of the requests of an API that name a partition between two witnessed frontiers".
 * The verdict the specialised oracles (the never-observed and the partition request window oracles) gave each case was recorded from them before
 * they were replaced, in {@code count-generalisation/verdicts-before.tsv}; the generalised count is judged on the same cases and gives the same verdicts,
 * except for the cases the design record names as deliberately stricter.
 */
final class CountEvidenceCases {
    private CountEvidenceCases() {}

    static final TopicPartition T0 = new TopicPartition("t", 0);
    static final TopicPartition T1 = new TopicPartition("t", 1);
    private static final PartitionReference P0 = new PartitionReference(new TopicReference.Resolved("t"), 0);
    private static final PartitionReference P1 = new PartitionReference(new TopicReference.Resolved("t"), 1);
    private static final PartitionReference UNKNOWN = new PartitionReference(new TopicReference.Unresolved("id-1"), 0);
    static final int PRODUCE = 0;
    static final int FETCH = 1;
    static final int TIMED_OUT = 7;
    static final int OTHER = 19;

    /** A request of API {@code api} (a case of the never-observed claim: no error filter, or the error code to be absent from every response). */
    record Never(String id, int api, Integer error, Evidence evidence) {}

    /** A request-window case: the API, the claimed bound, the two witnesses and their evidence. */
    record Window(String id, int api, int minimum, int maximum, Evidence evidence) {}

    /** Builds a trace one event at a time, with the sequence the recorder would give. */
    static final class Trace {
        private final List<ScenarioEvent> events = new ArrayList<>();
        private final Map<String, StateSnapshot> witnesses = new LinkedHashMap<>();

        long next() { return events.size() + 1; }

        Trace request(String id, int api, List<PartitionReference> partitions, boolean truncated) {
            long seq = next();
            events.add(new ScenarioEvent.RequestObserved(new EventId("e-" + seq), seq, Instant.EPOCH, new RequestId(id),
                    studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(api), (short) 9, 0, partitions, truncated,
                    Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty()));
            return this;
        }

        Trace request(String id, int api) { return request(id, api, List.of(), false); }

        Trace produce(String id, PartitionReference... partitions) { return request(id, PRODUCE, List.of(partitions), false); }

        Trace response(String request, int top, int... entities) { return response(request, top, false, entities); }

        Trace response(String request, int top, boolean truncated, int... entities) {
            List<ResponseErrors.EntityError> list = new ArrayList<>();
            for (int code : entities) list.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P0), KafkaErrorCode.of(code)));
            long seq = next();
            events.add(new ScenarioEvent.ResponseWritten(new EventId("e-" + seq), seq, Instant.EPOCH, new RequestId(request),
                    Optional.of(KafkaErrorCode.of(top)), Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(top)), list, truncated)), Optional.of(new EventId("e-1"))));
            return this;
        }

        /** A response whose errors the backend did not report, with only the top-level code (when given). */
        Trace unreported(String request, Integer top) {
            long seq = next();
            events.add(new ScenarioEvent.ResponseWritten(new EventId("e-" + seq), seq, Instant.EPOCH, new RequestId(request),
                    top == null ? Optional.empty() : Optional.of(KafkaErrorCode.of(top)), Optional.empty(), Optional.of(new EventId("e-1"))));
            return this;
        }

        Trace witness(String name, StateQuery query, long frontier) {
            StateValue value = query instanceof StateQuery.Topology
                    ? new StateValue.TopologyValue(List.of(0, 1), List.of(), List.of(new StateValue.GroupCoordinator("g", 0)))
                    : new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty())));
            witnesses.put(name, new StateSnapshot(query, new StateAnswer.Present(value), OptionalLong.of(frontier), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test"));
            return this;
        }

        Trace offsets(String name, long frontier) { return witness(name, new StateQuery.PartitionOffsets(Set.of(T0)), frontier); }

        Trace withoutFrontier(String name) {
            witnesses.put(name, new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(T0)),
                    new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty())))),
                    OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test"));
            return this;
        }

        Evidence evidence() { return new Evidence(events, witnesses, Optional.empty()); }
    }

    /** The cases of the never-observed claim. */
    static List<Never> never() {
        var out = new ArrayList<Never>();
        out.add(new Never("n-empty-trace", PRODUCE, null, new Trace().evidence()));
        out.add(new Never("n-absent", FETCH, null, new Trace().request("r1", PRODUCE).response("r1", 0, 0).evidence()));
        out.add(new Never("n-present", PRODUCE, null, new Trace().request("r1", PRODUCE).response("r1", 0, 0).evidence()));
        out.add(new Never("n-present-twice", PRODUCE, null, new Trace().request("r1", PRODUCE).request("r2", PRODUCE).evidence()));
        out.add(new Never("n-error-no-response", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).evidence()));
        out.add(new Never("n-error-clean", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, 0).evidence()));
        out.add(new Never("n-error-in-an-entity", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, TIMED_OUT).evidence()));
        out.add(new Never("n-error-at-the-top", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", TIMED_OUT, 0).evidence()));
        out.add(new Never("n-error-another-code", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, OTHER).evidence()));
        out.add(new Never("n-error-unreported", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).unreported("r1", null).evidence()));
        out.add(new Never("n-error-top-only-shown", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).unreported("r1", TIMED_OUT).evidence()));
        out.add(new Never("n-error-top-only-another", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).unreported("r1", OTHER).evidence()));
        out.add(new Never("n-error-hidden-by-a-cut-list", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, true, 0).evidence()));
        out.add(new Never("n-error-shown-in-a-cut-list", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, true, TIMED_OUT).evidence()));
        out.add(new Never("n-error-shown-beside-an-unreported", PRODUCE, TIMED_OUT,
                new Trace().request("r1", PRODUCE).request("r2", PRODUCE).unreported("r1", null).response("r2", 0, TIMED_OUT).evidence()));
        out.add(new Never("n-error-shown-before-an-unreported", PRODUCE, TIMED_OUT,
                new Trace().request("r1", PRODUCE).request("r2", PRODUCE).response("r1", 0, TIMED_OUT).unreported("r2", null).evidence()));
        out.add(new Never("n-error-two-unreported", PRODUCE, TIMED_OUT,
                new Trace().request("r1", PRODUCE).request("r2", PRODUCE).unreported("r1", null).unreported("r2", null).evidence()));
        out.add(new Never("n-error-in-another-apis-response", PRODUCE, TIMED_OUT,
                new Trace().request("r1", PRODUCE).request("r2", FETCH).response("r1", 0, 0).response("r2", 0, TIMED_OUT).evidence()));
        out.add(new Never("n-error-unreported-in-another-apis-response", PRODUCE, TIMED_OUT,
                new Trace().request("r1", PRODUCE).request("r2", FETCH).response("r1", 0, 0).unreported("r2", null).evidence()));
        out.add(new Never("n-error-in-an-unobserved-requests-response", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, 0).response("ghost", 0, TIMED_OUT).evidence()));
        out.add(new Never("n-error-clean-response-to-an-unobserved-request", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, 0).response("ghost", 0, 0).evidence()));
        out.add(new Never("n-error-unreported-response-to-an-unobserved-request", PRODUCE, TIMED_OUT, new Trace().request("r1", PRODUCE).response("r1", 0, 0).unreported("ghost", null).evidence()));
        return out;
    }

    private static Trace twoWitnesses(Trace trace, long before, long after) {
        return trace.offsets("before", before).offsets("after", after);
    }

    /** The cases of the windowed partition request count: partition {@link #T0}, witnesses {@code before} and {@code after}. */
    static List<Window> windows() {
        var out = new ArrayList<Window>();
        out.add(new Window("w-in-range", PRODUCE, 1, 1, twoWitnesses(new Trace().produce("r1", P0), 0, 1).evidence()));
        out.add(new Window("w-below-the-minimum", PRODUCE, 2, 3, twoWitnesses(new Trace().produce("r1", P0), 0, 1).evidence()));
        out.add(new Window("w-above-the-maximum", PRODUCE, 1, 1, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0), 0, 2).evidence()));
        out.add(new Window("w-at-the-maximum", PRODUCE, 1, 2, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0), 0, 2).evidence()));
        out.add(new Window("w-at-the-minimum", PRODUCE, 2, 2, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0), 0, 2).evidence()));
        out.add(new Window("w-between", PRODUCE, 1, 4, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0).produce("r3", P0), 0, 3).evidence()));
        out.add(new Window("w-between-above", PRODUCE, 1, 4, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0).produce("r3", P0).produce("r4", P0).produce("r5", P0), 0, 5).evidence()));
        out.add(new Window("w-between-below", PRODUCE, 2, 4, twoWitnesses(new Trace().produce("r1", P0), 0, 1).evidence()));
        out.add(new Window("w-nothing-claimed-and-nothing-seen", PRODUCE, 0, 0, twoWitnesses(new Trace().request("r1", FETCH), 0, 1).evidence()));
        out.add(new Window("w-nothing-claimed-and-one-seen", PRODUCE, 0, 0, twoWitnesses(new Trace().produce("r1", P0), 0, 1).evidence()));
        out.add(new Window("w-at-most-three-with-none", PRODUCE, 0, 3, twoWitnesses(new Trace().request("r1", FETCH), 0, 1).evidence()));
        out.add(new Window("w-at-most-three-with-four", PRODUCE, 0, 3, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0).produce("r3", P0).produce("r4", P0), 0, 4).evidence()));
        out.add(new Window("w-unbounded-above", PRODUCE, 1, Integer.MAX_VALUE, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0).produce("r3", P0), 0, 3).evidence()));
        out.add(new Window("w-unbounded-above-with-none", PRODUCE, 1, Integer.MAX_VALUE, twoWitnesses(new Trace().request("r1", FETCH), 0, 1).evidence()));
        out.add(new Window("w-the-opening-frontier-is-excluded", PRODUCE, 0, 0, twoWitnesses(new Trace().produce("r1", P0).request("r2", FETCH), 1, 2).evidence()));
        out.add(new Window("w-the-closing-frontier-is-included", PRODUCE, 1, 1, twoWitnesses(new Trace().request("r1", FETCH).produce("r2", P0), 1, 2).evidence()));
        out.add(new Window("w-after-the-closing-frontier-is-excluded", PRODUCE, 1, 1, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0), 0, 1).evidence()));
        out.add(new Window("w-another-partition-is-ignored", PRODUCE, 0, 0, twoWitnesses(new Trace().produce("r1", P1), 0, 1).evidence()));
        out.add(new Window("w-another-api-is-ignored", PRODUCE, 0, 0, twoWitnesses(new Trace().request("r1", FETCH, List.of(P0), false), 0, 1).evidence()));
        out.add(new Window("w-a-request-naming-several-partitions", PRODUCE, 1, 1, twoWitnesses(new Trace().produce("r1", P1, P0), 0, 1).evidence()));
        out.add(new Window("w-a-response-is-not-a-request", PRODUCE, 1, 1, twoWitnesses(new Trace().produce("r1", P0).response("r1", 0, 0), 0, 2).evidence()));
        out.add(new Window("w-cut-attribution-in-the-window", PRODUCE, 0, 0, twoWitnesses(new Trace().request("r1", PRODUCE, List.of(P0), true), 0, 1).evidence()));
        out.add(new Window("w-cut-attribution-in-the-window-that-is-not-the-partitions", PRODUCE, 1, 1,
                twoWitnesses(new Trace().produce("r0", P0).request("r1", PRODUCE, List.of(P1), true), 0, 2).evidence()));
        out.add(new Window("w-cut-attribution-outside-the-window", PRODUCE, 1, 1,
                twoWitnesses(new Trace().request("r0", PRODUCE, List.of(P0), true).produce("r1", P0), 1, 2).evidence()));
        out.add(new Window("w-cut-attribution-of-another-api", PRODUCE, 1, 1,
                twoWitnesses(new Trace().request("r0", FETCH, List.of(P0), true).produce("r1", P0), 0, 2).evidence()));
        out.add(new Window("w-an-unresolved-topic-in-the-window", PRODUCE, 1, 1,
                twoWitnesses(new Trace().produce("r1", P0).request("r2", PRODUCE, List.of(UNKNOWN), false), 0, 2).evidence()));
        out.add(new Window("w-witnesses-in-reverse-order", PRODUCE, 0, 5, twoWitnesses(new Trace().produce("r1", P0).produce("r2", P0), 2, 1).evidence()));
        out.add(new Window("w-a-witness-beyond-the-trace", PRODUCE, 0, 5, twoWitnesses(new Trace().produce("r1", P0), 0, 5).evidence()));
        out.add(new Window("w-a-witness-of-another-partition", PRODUCE, 1, 1,
                new Trace().produce("r1", P0).witness("before", new StateQuery.PartitionOffsets(Set.of(T1)), 0).offsets("after", 1).evidence()));
        out.add(new Window("w-a-witness-that-is-not-an-offsets-witness", PRODUCE, 1, 1,
                new Trace().produce("r1", P0).offsets("before", 0).witness("after", new StateQuery.Topology(Set.of(), Set.of("g")), 1).evidence()));
        out.add(new Window("w-a-witness-without-a-frontier", PRODUCE, 1, 1, new Trace().produce("r1", P0).offsets("before", 0).withoutFrontier("after").evidence()));
        out.add(new Window("w-a-witness-never-taken", PRODUCE, 1, 1, new Trace().produce("r1", P0).offsets("before", 0).evidence()));
        out.add(new Window("w-the-same-request-twice", PRODUCE, 2, 2, twoWitnesses(new Trace().produce("r1", P0).produce("r1", P0), 0, 2).evidence()));
        return out;
    }

    /** The parameters of the specialised oracles whose declared witnesses and capabilities were recorded: (api, error) and (api, minimum, maximum). */
    static final int[][] WINDOW_SPECS = {{0, 1, 1}, {0, 0, 3}, {1, 1, 4}, {1, 1, Integer.MAX_VALUE}};
    static final Integer[][] NEVER_SPECS = {{PRODUCE, null}, {FETCH, null}, {PRODUCE, TIMED_OUT}};
}
