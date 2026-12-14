// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The first recipes of the catalogue (a lost acknowledgement, a committed and an aborted transaction, an ambiguous offset commit, a leader move, a
 * durable append, a Produce and Metadata round trip, coordinator discovery, metadata isolation, a triggered leader move, a partial offset commit),
 * expressed as typed actor plans (#525, S7c). Each is the successor of a recipe that used to be an ordered list of phases that only a consumer's own
 * executor could run; as typed plans they run through the one engine, in Java and remotely, through a managed executor or a consumer's own binding.
 *
 * <p>Every obligation of the recipe a successor replaces is kept: the faults, mutations and witnesses of its steps, its assertions, the records it
 * writes, the client readbacks it requires (now typed {@link Readback} actions judged from the plan) and its checkpoints. Where the typed vocabulary
 * is stricter than the phase was (an exact Metadata or coordinator answer, a group offset request on the wire) the successor judges the stricter
 * claim. The superseded revisions are retired.
 */
final class RecipeCatalogue {
    private RecipeCatalogue() {}

    /** The successor revision of each recipe: exactly the typed plans this class builds. */
    static final List<Catalogue.Reference> REFERENCES = List.of(
            new Catalogue.Reference(Catalogue.PRODUCE, "11"), new Catalogue.Reference(Catalogue.TRANSACTION, "8"),
            new Catalogue.Reference(Catalogue.OFFSET, "9"), new Catalogue.Reference(Catalogue.OFFSET, "10"),
            new Catalogue.Reference(Catalogue.LEADER, "5"), new Catalogue.Reference(Catalogue.DURABILITY, "3"),
            new Catalogue.Reference(Catalogue.ROUNDTRIP, "5"), new Catalogue.Reference(Catalogue.DISCOVERY, "3"),
            new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "3"), new Catalogue.Reference(Catalogue.TRIGGERED_LEADER, "3"),
            new Catalogue.Reference(Catalogue.PARTIAL_COMMIT, "4"), new Catalogue.Reference(Catalogue.APPLIED_TIMEOUT, "5"));

    private static final RuleId MOVED_LEADER = new RuleId("leader-retry");
    private static final RuleId LOST = new RuleId("lost");
    private static final RuleId COMMIT = new RuleId("commit-timeout");
    private static final RuleId PARTIAL = new RuleId("partial-commit");

    private static final List<Fragment.Parameter> RECORD_PARAMETERS = List.of(
            Fragment.Parameter.string("topic", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("t")),
            Fragment.Parameter.string("prefix", "[A-Za-z0-9_-]{0,32}", Optional.of("")));
    private static final List<Fragment.Parameter> OFFSET_PARAMETERS = List.of(RECORD_PARAMETERS.get(0),
            Fragment.Parameter.string("group", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("catalogue-group")),
            Fragment.Parameter.integer("offset", 1, 8, Optional.of(2)));
    private static final List<Fragment.Parameter> DISCOVERY_PARAMETERS = List.of(RECORD_PARAMETERS.get(0), OFFSET_PARAMETERS.get(1));
    private static final List<Fragment.Parameter> ISOLATION_PARAMETERS = List.of(RECORD_PARAMETERS.get(0),
            Fragment.Parameter.string("late", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("late-topic")));

    static boolean contains(String id, String revision) { return REFERENCES.contains(new Catalogue.Reference(id, revision)); }

    static Catalogue.Entry instantiate(String id, String revision, Map<String,String> arguments) {
        if (!contains(id, revision)) throw new IllegalArgumentException("unknown catalogue id or revision");
        return switch (id) {
            case Catalogue.PRODUCE -> lostAcknowledgement(arguments);
            case Catalogue.TRANSACTION -> transaction(arguments);
            case Catalogue.OFFSET -> offsetCommit(revision.equals("10"), arguments);
            case Catalogue.LEADER -> leaderMove(arguments);
            case Catalogue.DURABILITY -> durability(arguments);
            case Catalogue.ROUNDTRIP -> roundTrip(arguments);
            case Catalogue.DISCOVERY -> discovery(arguments);
            case Catalogue.METADATA_ISOLATION -> metadataIsolation(arguments);
            case Catalogue.TRIGGERED_LEADER -> triggeredLeader(arguments);
            case Catalogue.PARTIAL_COMMIT -> partialCommit(arguments);
            case Catalogue.APPLIED_TIMEOUT -> appliedTimeout(arguments);
            default -> throw new IllegalArgumentException("unknown catalogue id or revision");
        };
    }

    // ---- the shape of every recipe: steps, assertions and a plan whose actions are named ----

    private static final class Recipe {
        final PlanBuilder plan = new PlanBuilder();
        final List<Step> steps = new ArrayList<>();
        final List<Assertion> assertions = new ArrayList<>();
        private final Map<String,Integer> counts = new HashMap<>();

        Operation act(Action action) {
            var base = action.getClass().getSimpleName().replaceAll("([a-z0-9])([A-Z])", "$1-$2").toLowerCase(Locale.ROOT);
            return plan.operation(base + "-" + counts.merge(base, 1, Integer::sum), action);
        }
        /** The records, at the offsets they are first written to in their partitions, as the readback of them: the request asks for as many records as the statement lists. */
        Operation readback(ReadIsolation isolation, ActorWorkload.Record... records) {
            Map<Integer,Long> next = new HashMap<>();
            List<Catalogue.ExpectedRecord> expected = new ArrayList<>();
            for (var record : records) {
                int partition = ((Fixed) record.partition()).partition();
                long offset = next.getOrDefault(partition, 0L);
                expected.add(expected(partition, offset, record.key(), record.value()));
                next.put(partition, offset + 1);
            }
            return act(new Readback(isolation, ActorWorkload.ReadExtent.of(expected))).expecting(Expect.readback(isolation, expected));
        }
        /** A checkpoint: the plan stops, the engine runs what is inside it, then resumes the plan. */
        void checkpoint(String name, Step... inside) {
            plan.operation("at-" + name, new Checkpoint(name));
            steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.addAll(List.of(inside)); steps.add(new Step.ResumeWorkload(name));
        }
    }

    private static Map<String,String> bound(List<Fragment.Parameter> params, Map<String,String> arguments) {
        var binding = Fragment.binding(params, arguments);
        Map<String,String> bound = new TreeMap<>();
        params.forEach(p -> bound.put(p.name(), binding.apply("${" + p.name() + "}")));
        return bound;
    }

    private static Catalogue.Entry entry(String id, String revision, String description, List<Fragment.Parameter> params, Map<String,String> args, String topic, String group,
            int brokers, int partitions, Recipe recipe, List<Actor> actors) {
        var compiled = recipe.plan.assertions(topic);
        compiled.wire().ifPresent(recipe.assertions::add);
        compiled.answers().ifPresent(recipe.assertions::add);
        compiled.reads().ifPresent(recipe.assertions::add);
        var scenario = new Scenario(id, new ClusterSpecification(brokers, List.of(new TopicSpec(topic, partitions)), KafkaTarget.of(3, 7)), Set.of(),
                recipe.steps, recipe.assertions, Duration.ofMinutes(3));
        var plan = recipe.plan.build(topic, actors);
        var instructions = new ArrayList<>(List.of(description));
        if (plan.operations().stream().anyMatch(a -> ActorReadAdmission.kind(a) != null)) instructions.add(Catalogue.READ_INSTRUCTION);
        if (plan.operations().stream().anyMatch(ActorWireAdmission::supports)) instructions.add(Catalogue.WIRE_INSTRUCTION);
        if (ClientOperationAdmission.sends(plan)) instructions.add(Catalogue.SEND_INSTRUCTION);
        if (ClientOperationAdmission.movesTransaction(plan)) instructions.add(Catalogue.TRANSACTION_INSTRUCTION);
        return new Catalogue.Entry(id, revision, description, scenario, params, args, topic, group, instructions, Optional.of(plan));
    }

    private static ActorWorkload.Record record(int partition, String key, String value) { return new ActorWorkload.Record(new Fixed(partition), value, key); }

    private static Catalogue.ExpectedRecord expected(int partition, long offset, String key, String value) { return new Catalogue.ExpectedRecord(partition, offset, key, value); }

    private static Step.Witness witness(String name, StateQuery query, ConsistencyGuarantee minimum, Step.WitnessTiming timing) {
        return new Step.Witness(name, new StateRequest(query, minimum), timing);
    }
    private static Step.Witness offsets(String name, TopicPartition p, Step.WitnessTiming timing) {
        return witness(name, new StateQuery.PartitionOffsets(Set.of(p)), ConsistencyGuarantee.AT_LEAST_FRONTIER, timing);
    }
    private static Step.Witness log(String name, TopicPartition p, ReadIsolation isolation, Step.WitnessTiming timing) {
        return witness(name, new StateQuery.LogRead(p, 32, isolation), ConsistencyGuarantee.UNORDERED, timing);
    }
    private static ExactLogOracle exact(String name, TopicPartition p, long end, long[] offsets, String... values) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) { byte[] b = values[i].getBytes(StandardCharsets.UTF_8); records.add(new StateValue.LogRecord(offsets[i], b, b)); }
        return new ExactLogOracle(WitnessRef.log(name), p, 0, end, records);
    }
    private static ExactLogOracle exactRecords(String name, TopicPartition p, ActorWorkload.Record... inputs) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i = 0; i < inputs.length; i++) {
            var record = inputs[i];
            records.add(new StateValue.LogRecord(i, record.key() == null ? null : record.key().getBytes(StandardCharsets.UTF_8), record.value().getBytes(StandardCharsets.UTF_8)));
        }
        return new ExactLogOracle(WitnessRef.log(name), p, 0, inputs.length, records);
    }

    // ---- produce.after-apply-response-loss-retry: an applied Produce whose acknowledgement is lost is retried under the same identity ----

    private static Catalogue.Entry lostAcknowledgement(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), prefix = args.get("prefix"); var p = new TopicPartition(topic, 0);
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready", offsets("empty", p, Step.WitnessTiming.WHEN_REACHED));
        var first = record(0, null, prefix + "before"); var second = record(0, null, prefix + "ambiguous"); var third = record(0, null, prefix + "after");
        r.act(new Produce("writer", List.of(first)));
        r.checkpoint("baseline", offsets("before", p, Step.WitnessTiming.WHEN_REACHED), new Step.Inject(new FaultRule(LOST,
                RequestSelector.of(KafkaApiKey.of(0), topic, 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.DisconnectConnection())));
        r.act(new Produce("writer", List.of(second))); r.readback(ReadIsolation.READ_UNCOMMITTED, first, second);
        r.checkpoint("retried", offsets("retry", p, Step.WitnessTiming.WHEN_REACHED), log("retry-records", p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Produce("writer", List.of(third))); r.readback(ReadIsolation.READ_UNCOMMITTED, first, second, third);
        r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(offsets("final", p, Step.WitnessTiming.AFTER_WORKLOAD));
        r.steps.add(log("records", p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        List<StateInvariant> invariants = new ArrayList<>(); String[] names = {"empty", "before", "retry", "final"};
        for (int i = 0; i < names.length; i++) invariants.add(new StateInvariant.EndOffset(names[i], p, Comparison.EXACTLY, i));
        r.assertions.addAll(List.of(new FaultAppliedAssertion(LOST, 1), new RetryIdentityOracle(LOST, p, "retry"), new StateInvariantOracle("isolated partition end offsets", invariants),
                exactRecords("records", p, first, second, third), exactRecords("retry-records", p, first, second)));
        return entry(Catalogue.PRODUCE, "11", "Two-broker idempotent Produce recovery with exact null-key records before continuation and at completion, in the read-uncommitted view, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.idempotentProducer("writer")));
    }

    // ---- transaction.commit-abort-record-visibility ----

    private static Catalogue.Entry transaction(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), prefix = args.get("prefix");
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready", offsets("empty", new TopicPartition(topic, 0), Step.WitnessTiming.WHEN_REACHED));
        String committed = prefix + "committed", aborted = prefix + "aborted";
        var kept = new ActorWorkload.Record[] {record(0, committed, committed), record(1, committed, committed)};
        var dropped = new ActorWorkload.Record[] {record(0, aborted, aborted), record(1, aborted, aborted)};
        r.act(new BeginTransaction("writer")); r.act(new Produce("writer", List.of(kept), 60000)); r.act(new EndTransaction("writer", true, 60000, 0));
        r.act(new BeginTransaction("writer")); r.act(new Produce("writer", List.of(dropped), 60000)); r.act(new EndTransaction("writer", false, 60000, 0));
        r.readback(ReadIsolation.READ_COMMITTED, kept);
        r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload());
        for (int i = 0; i < 2; i++) {
            var p = new TopicPartition(topic, i); String c = "committed-" + i, u = "uncommitted-" + i;
            r.steps.add(log(c, p, ReadIsolation.READ_COMMITTED, Step.WitnessTiming.AFTER_WORKLOAD)); r.steps.add(log(u, p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
            r.assertions.add(exact(c, p, 4, new long[] {0}, committed)); r.assertions.add(exact(u, p, 4, new long[] {0, 2}, committed, aborted));
        }
        return entry(Catalogue.TRANSACTION, "8", "Committed records on both partitions are visible; aborted records are present physically but absent from read_committed, as a typed plan.",
                params, args, topic, "", 1, 2, r, List.of(Actor.transactionalProducer("writer", topic + "-txn")));
    }

    // ---- consumer.offset-commit-after-apply-timeout (r3: the same group retries; r4: the coordinator moves before the retry) ----

    private static Catalogue.Entry offsetCommit(boolean move, Map<String,String> arguments) {
        var params = OFFSET_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), group = args.get("group"); int offset = Integer.parseInt(args.get("offset")); var p = new TopicPartition(topic, 0);
        var query = new StateQuery.CommittedOffsets(group, Set.of(p));
        var topology = new StateQuery.Topology(Set.of(), Set.of(group));
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer")); r.act(new Open("committer"));
        r.checkpoint("ready", witness("coordinator-start", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        r.act(new GroupExchange("committer", GroupOperation.DISCOVER, OptionalLong.empty(), false, 20000, "coordinator-start")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 0));
        List<ActorWorkload.Record> seeded = new ArrayList<>(); List<StateValue.LogRecord> logged = new ArrayList<>();
        for (int i = 0; i < offset; i++) { String v = "record-" + i; seeded.add(record(0, v, v)); byte[] b = v.getBytes(StandardCharsets.UTF_8); logged.add(new StateValue.LogRecord(i, b, b)); }
        r.act(new Produce("writer", seeded));
        r.act(new GroupExchange("committer", GroupOperation.COMMIT, OptionalLong.of(0), true, 20000, "")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 0));
        r.checkpoint("baseline", witness("baseline-commit", query, ConsistencyGuarantee.UNORDERED, Step.WitnessTiming.WHEN_REACHED), new Step.Inject(new FaultRule(COMMIT,
                RequestSelector.ofGroup(KafkaApiKey.of(8), group, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.ReturnError(KafkaErrorCode.of(7)))));
        r.act(new GroupExchange("committer", GroupOperation.COMMIT, OptionalLong.of(offset), true, 20000, "")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 7));
        var inside = new ArrayList<Step>(); inside.add(witness("ambiguous-commit", query, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        if (move) {
            inside.add(witness("coordinator-before", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
            inside.add(new Step.Mutate(ClusterMutation.MoveGroupCoordinator.of(group)));
            inside.add(witness("coordinator-after", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
            inside.add(witness("moved-commit", query, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        }
        r.checkpoint("ambiguous", inside.toArray(Step[]::new));
        if (move) r.act(new GroupExchange("committer", GroupOperation.DISCOVER, OptionalLong.empty(), false, 20000, "coordinator-after")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 0));
        r.act(new GroupExchange("committer", GroupOperation.COMMIT, OptionalLong.of(offset), true, 20000, "")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 0));
        r.readback(ReadIsolation.READ_COMMITTED, seeded.toArray(ActorWorkload.Record[]::new));
        r.act(new Close("committer")); r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(witness("final-commit", query, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.AFTER_WORKLOAD));
        List<StateInvariant> commits = new ArrayList<>(List.of(new StateInvariant.CommittedOffset("baseline-commit", p, Comparison.EXACTLY, 0),
                new StateInvariant.CommittedOffset("ambiguous-commit", p, Comparison.EXACTLY, offset), new StateInvariant.CommittedOffset("final-commit", p, Comparison.EXACTLY, offset)));
        if (move) {
            commits.add(new StateInvariant.CommittedOffset("moved-commit", p, Comparison.EXACTLY, offset));
            r.steps.add(witness("coordinator-final", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.AFTER_WORKLOAD));
        }
        r.assertions.addAll(List.of(new FaultAppliedAssertion(COMMIT, 1), new OffsetCommitRetryOracle(COMMIT, group, p, "ambiguous-commit", "final-commit"),
                new StateInvariantOracle("ambiguous commit is applied and retry preserves it", commits)));
        r.steps.add(log("records", p, ReadIsolation.READ_COMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.add(new ExactLogOracle(WitnessRef.log("records"), p, 0, offset, logged));
        if (move) r.assertions.add(new TopologyRecoveryOracle(p, Optional.of(group), "coordinator-before", "coordinator-after", "coordinator-final"));
        return entry(Catalogue.OFFSET, move ? "10" : "9", move ? "After-apply OffsetCommit timeout, coordinator move and explicit rediscovery before retry, as a typed plan"
                        : "After-apply OffsetCommit timeout; same group retries the same next offset, as a typed plan",
                params, args, topic, group, move ? 2 : 1, 1, r, List.of(Actor.idempotentProducer("writer"), Actor.classicGroupWire("committer", group)));
    }

    // ---- produce.leader-move-retry ----

    private static Catalogue.Entry leaderMove(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), prefix = args.get("prefix"); var p = new TopicPartition(topic, 0);
        var topology = StateQuery.Topology.ofTopics(topic);
        var r = new Recipe();
        // Fix the initial route before the client sees any endpoint. A leader assignment to its current broker is allowed.
        r.steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p, new BrokerId(0)))); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready", offsets("empty", p, Step.WitnessTiming.WHEN_REACHED));
        var before = record(0, prefix + "before", prefix + "before"); var moved = record(0, prefix + "moved", prefix + "moved"); var after = record(0, prefix + "after", prefix + "after");
        r.act(new Produce("writer", List.of(before)));
        r.checkpoint("baseline", offsets("before", p, Step.WitnessTiming.WHEN_REACHED), witness("leader-before", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED),
                new Step.Mutate(new ClusterMutation.MoveLeader(p, new BrokerId(1))), witness("leader-after", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED),
                new Step.Inject(new FaultRule(MOVED_LEADER, RequestSelector.of(KafkaApiKey.of(0), topic, 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(6)))));
        r.act(new Produce("writer", List.of(moved))); r.readback(ReadIsolation.READ_COMMITTED, before, moved);
        r.checkpoint("recovered", offsets("retry", p, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Produce("writer", List.of(after))); r.readback(ReadIsolation.READ_COMMITTED, before, moved, after);
        r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(offsets("final", p, Step.WitnessTiming.AFTER_WORKLOAD));
        r.steps.add(witness("leader-final", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.AFTER_WORKLOAD));
        r.steps.add(log("records", p, ReadIsolation.READ_COMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.addAll(List.of(new FaultAppliedAssertion(MOVED_LEADER, 1), new TopologyRecoveryOracle(p, Optional.empty(), "leader-before", "leader-after", "leader-final"),
                new StateInvariantOracle("leader move preserves isolated partition end offsets", List.of(
                        new StateInvariant.EndOffset("empty", p, Comparison.EXACTLY, 0), new StateInvariant.EndOffset("before", p, Comparison.EXACTLY, 1),
                        new StateInvariant.EndOffset("retry", p, Comparison.EXACTLY, 2), new StateInvariant.EndOffset("final", p, Comparison.EXACTLY, 3))),
                exact("records", p, 3, new long[] {0, 1, 2}, prefix + "before", prefix + "moved", prefix + "after")));
        return entry(Catalogue.LEADER, "5", "Quiescent leader movement followed by a one-shot NOT_LEADER_OR_FOLLOWER Produce error; same producer recovers and preserves exact log contents, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.idempotentProducer("writer")));
    }

    // ---- produce.acknowledged-durability ----

    private static Catalogue.Entry durability(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), prefix = args.get("prefix"); var p = new TopicPartition(topic, 0);
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready", offsets("empty", p, Step.WitnessTiming.WHEN_REACHED));
        var records = new ArrayList<ActorWorkload.Record>(); for (int i = 0; i < 4; i++) records.add(record(0, null, prefix + "idem-" + i));
        r.act(new Produce("writer", records)); r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(offsets("final", p, Step.WitnessTiming.AFTER_WORKLOAD));
        r.steps.add(log("records", p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.addAll(List.of(new StateInvariantOracle("acknowledgements equal durable appends", List.of(
                        new StateInvariant.EndOffset("empty", p, Comparison.EXACTLY, 0), new StateInvariant.EndOffset("final", p, Comparison.EXACTLY, 4))),
                new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 1), exactRecords("records", p, records.toArray(ActorWorkload.Record[]::new))));
        return entry(Catalogue.DURABILITY, "3", "Four acknowledged idempotent sends correspond to exactly four durable appends, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.idempotentProducer("writer")));
    }

    // ---- metadata.produce-fetch-roundtrip ----

    private static Catalogue.Entry roundTrip(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"); var p = new TopicPartition(topic, 0);
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready");
        var record = record(0, "k", "v-" + topic);
        r.act(new Metadata("writer")); r.act(new Produce("writer", List.of(record))); r.readback(ReadIsolation.READ_UNCOMMITTED, record); r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(log("records", p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.addAll(List.of(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)), 1), exactRecords("records", p, record)));
        return entry(Catalogue.ROUNDTRIP, "5", "Named-topic Metadata, a non-idempotent Produce and readback of the acknowledged record, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.producer("writer", 1)));
    }

    // ---- consumer.find-group-coordinator ----

    private static Catalogue.Entry discovery(Map<String,String> arguments) {
        var params = DISCOVERY_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), group = args.get("group");
        var topology = new StateQuery.Topology(Set.of(), Set.of(group));
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer")); r.act(new Open("probe"));
        r.checkpoint("ready", witness("before", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Metadata("writer"));
        var keys = List.of(new CoordinatorKey(group, 0));
        var lookup = r.act(new LookupCoordinator("probe", CoordinatorKind.GROUP, 3, ActorWorkload.keyNames(keys), true, 20000));
        r.checkpoint("lookup", witness("lookup", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Close("probe")); r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload());
        r.assertions.addAll(List.of(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(10)), 1),
                new CoordinatorLookupOracle("probe", lookup.ref(), "before", "lookup", CoordinatorKind.GROUP, 3, keys, Optional.empty())));
        return entry(Catalogue.DISCOVERY, "3", "After named-topic Metadata, group coordinator discovery succeeds; only load-in-progress may be retried, as a typed plan.",
                params, args, topic, group, 2, 1, r, List.of(Actor.producer("writer", 1), Actor.wire("probe")));
    }

    // ---- metadata.late-topic-isolation ----

    private static Catalogue.Entry metadataIsolation(Map<String,String> arguments) {
        var params = ISOLATION_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), late = args.get("late");
        if (late.equals(topic)) throw new IllegalArgumentException("early and late topics must differ");
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("probe"));
        r.checkpoint("ready");
        known(r, "probe", topic);
        r.checkpoint("early", new Step.Mutate(new ClusterMutation.CreateTopic(new TopicSpec(late, 1))));
        known(r, "probe", late); known(r, "probe", topic);
        r.act(new Close("probe"));
        r.steps.add(new Step.AwaitWorkload());
        // The Metadata answers are judged exactly (the topic exists, without error); the trace independently proves traffic reached Kafka.
        r.assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(3)), 1));
        return entry(Catalogue.METADATA_ISOLATION, "3", "Discover a topic, create a different topic, discover it, then rediscover the first topic without errors, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.wire("probe")));
    }

    /** An exact Metadata request for a topic that exists, with the statement that it is answered without error and lists its one partition. */
    private static void known(Recipe r, String actor, String topic) {
        r.act(new WireMetadata(actor, topic, 12, 20000)).expecting(Expect.metadata(0, List.of(new ActionAnswerOracle.MetadataPartition(0, 0, OptionalInt.empty(), List.of(), List.of())), List.of()));
    }

    // ---- produce.request-triggered-leader-move ----

    private static Catalogue.Entry triggeredLeader(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"); var p = new TopicPartition(topic, 0);
        var r = new Recipe();
        r.steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p, new BrokerId(0)))); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        r.checkpoint("ready");
        r.act(new Produce("writer", List.of(record(0, null, "before"))));
        r.checkpoint("baseline", witness("leader-before", StateQuery.Topology.ofTopics(topic), ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED),
                new Step.Inject(new FaultRule(MOVED_LEADER, RequestSelector.of(KafkaApiKey.of(0), topic, 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY, new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(p, new BrokerId(1))))));
        r.act(new Produce("writer", List.of(record(0, null, "triggering"))));
        r.checkpoint("triggered", witness("leader-after", StateQuery.Topology.ofTopics(topic), ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Produce("writer", List.of(record(0, null, "after-move"))));
        r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload());
        r.steps.add(witness("leader-final", StateQuery.Topology.ofTopics(topic), ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.addAll(List.of(new FaultAppliedAssertion(MOVED_LEADER, 1), new TopologyRecoveryOracle(p, Optional.empty(), "leader-before", "leader-after", "leader-final")));
        return entry(Catalogue.TRIGGERED_LEADER, "3", "A native leader move triggered by the next Produce, followed by acknowledged recovery (no injected error), as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.producer("writer", 1)));
    }

    // ---- consumer.partial-offset-commit ----

    private static Catalogue.Entry partialCommit(Map<String,String> arguments) {
        var params = DISCOVERY_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"), group = args.get("group"); var p = new TopicPartition(topic, 0); var rejected = new TopicPartition(topic, 1);
        var topology = new StateQuery.Topology(Set.of(), Set.of(group));
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("committer")); r.act(new Open("probe"));
        r.checkpoint("ready", witness("coordinator-start", topology, ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        r.act(new GroupExchange("committer", GroupOperation.DISCOVER, OptionalLong.empty(), false, 20000, "coordinator-start")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP, 0));
        // The topic is discovered before the commit (the recipe's priming Metadata): both partitions exist and are answered without error.
        r.act(new WireMetadata("probe", topic, 12, 20000)).expecting(Expect.metadata(0, List.of(new ActionAnswerOracle.MetadataPartition(0, 0, OptionalInt.empty(), List.of(), List.of()),
                new ActionAnswerOracle.MetadataPartition(1, 0, OptionalInt.empty(), List.of(), List.of())), List.of()));
        r.act(new Close("probe"));
        r.checkpoint("primed", new Step.Inject(new FaultRule(PARTIAL, new RequestSelector(KafkaApiKey.of(8), Optional.of(topic), Optional.of(1), Optional.of(group),
                new Occurrence(1, OccurrenceScope.CLUSTER)), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnPartitionError(KafkaErrorCode.of(-1)))));
        var committed = List.of(new PartitionOffsetResult(0, 100, 0, false), new PartitionOffsetResult(1, 101, -1, false));
        var commit = r.act(new PartitionedOffsetCommit("committer", List.of(new ActorWorkload.CommitOffset(0, 100), new ActorWorkload.CommitOffset(1, 101)), 20000));
        r.checkpoint("committed", witness("committed-offsets", new StateQuery.CommittedOffsets(group, Set.of(p, rejected)), ConsistencyGuarantee.AT_LEAST_FRONTIER, Step.WitnessTiming.WHEN_REACHED));
        var fetched = List.of(new PartitionOffsetResult(0, 100, 0, false), new PartitionOffsetResult(1, -1, 0, true));
        var fetch = r.act(new PartitionedOffsetFetch("committer", List.of(0, 1), 20000));
        r.act(new Close("committer"));
        r.steps.add(new Step.AwaitWorkload());
        r.assertions.addAll(List.of(new PartitionedOffsetOracle("committer", commit.ref(), committed), new PartitionedOffsetOracle("committer", fetch.ref(), fetched)));
        r.assertions.addAll(List.of(new FaultAppliedAssertion(PARTIAL, 1), new StateInvariantOracle("only successful partition commit is stored", List.of(
                new StateInvariant.CommittedOffset("committed-offsets", p, Comparison.EXACTLY, 100), new StateInvariant.CommittedAbsent("committed-offsets", rejected)))));
        return entry(Catalogue.PARTIAL_COMMIT, "4", "One two-partition OffsetCommit accepts partition zero and rejects partition one; only the accepted offset is stored and visible, as a typed plan.",
                params, args, topic, group, 2, 2, r, List.of(Actor.classicGroupWire("committer", group), Actor.wire("probe")));
    }

    // ---- produce.after-apply-timeout-retry ----

    private static Catalogue.Entry appliedTimeout(Map<String,String> arguments) {
        var params = RECORD_PARAMETERS; var args = bound(params, arguments);
        String topic = args.get("topic"); var p = new TopicPartition(topic, 0);
        var r = new Recipe(); r.steps.add(new Step.StartWorkload());
        r.act(new Open("writer"));
        var before = record(0, null, "before"); var ambiguous = record(0, null, "ambiguous");
        r.checkpoint("ready", offsets("empty", p, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Produce("writer", List.of(before)));
        r.checkpoint("baseline", offsets("before", p, Step.WitnessTiming.WHEN_REACHED), new Step.Inject(new FaultRule(LOST,
                RequestSelector.of(KafkaApiKey.of(0), topic, 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.ReturnError(KafkaErrorCode.of(7)))));
        r.act(new Produce("writer", List.of(ambiguous))); r.readback(ReadIsolation.READ_UNCOMMITTED, before, ambiguous);
        r.checkpoint("retried", offsets("retry", p, Step.WitnessTiming.WHEN_REACHED));
        r.act(new Close("writer"));
        r.steps.add(new Step.AwaitWorkload()); r.steps.add(log("records", p, ReadIsolation.READ_UNCOMMITTED, Step.WitnessTiming.AFTER_WORKLOAD));
        r.assertions.addAll(List.of(new FaultAppliedAssertion(LOST, 1), new RetryIdentityOracle(LOST, p, "retry", OptionalInt.of(7)),
                new StateInvariantOracle("isolated partition end offsets", List.of(new StateInvariant.EndOffset("empty", p, Comparison.EXACTLY, 0),
                        new StateInvariant.EndOffset("before", p, Comparison.EXACTLY, 1), new StateInvariant.EndOffset("retry", p, Comparison.EXACTLY, 2))),
                exactRecords("records", p, before, ambiguous)));
        return entry(Catalogue.APPLIED_TIMEOUT, "5", "An idempotent Produce receives REQUEST_TIMED_OUT after apply, retries under the same identity and leaves exactly two records, as a typed plan.",
                params, args, topic, "", 2, 1, r, List.of(Actor.idempotentProducer("writer")));
    }
}
