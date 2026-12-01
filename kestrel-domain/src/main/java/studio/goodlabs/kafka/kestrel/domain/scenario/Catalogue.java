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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Built-in, immutable recipes. Java and remote consumers use the same scenario and workload contract. */
public final class Catalogue {
    public static final String PRODUCE = "produce.after-apply-response-loss-retry";
    public static final String TRANSACTION = "transaction.commit-abort-record-visibility";
    public static final String OFFSET = "consumer.offset-commit-after-apply-timeout";
    private static final RuleId LOST = new RuleId("lost");
    private static final RuleId COMMIT = new RuleId("commit-timeout");
    private static final List<Fragment.Parameter> RECORD_PARAMETERS = List.of(
            Fragment.Parameter.string("topic", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("t")),
            Fragment.Parameter.string("prefix", "[A-Za-z0-9_-]{0,32}", Optional.of("")));
    private static final List<Fragment.Parameter> OFFSET_PARAMETERS = List.of(RECORD_PARAMETERS.get(0),
            Fragment.Parameter.string("group", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("catalogue-group")),
            Fragment.Parameter.integer("offset", 1, 8, Optional.of(2)));

    private Catalogue() {}
    public enum Operation { READY, PRODUCE, COMMIT_TRANSACTION, ABORT_TRANSACTION, COMMIT_OFFSET, COMMIT_OFFSET_EXPECT_TIMEOUT, COMMIT_OFFSET_RETRY }
    /** UTF-8 key and value, on the named recipe topic. */
    public record RecordInput(int partition, String key, String value) {}
    /** Ordered work before a checkpoint; empty checkpoint means continue; complete after the last phase. readback is a consumer obligation. */
    public record Phase(Operation operation, List<RecordInput> records, String checkpoint, boolean readback, long offset) {
        public Phase { records = List.copyOf(records); }
    }
    public record Entry(String id, String revision, String description, Scenario scenario,
                        List<Fragment.Parameter> parameters, Map<String,String> arguments,
                        String topic, String group, List<Phase> phases, List<String> instructions) {
        public Entry {
            parameters = List.copyOf(parameters); arguments = Map.copyOf(arguments);
            phases = List.copyOf(phases); instructions = List.copyOf(instructions);
        }
        public boolean transactionalProducer() {
            return phases.stream().anyMatch(p -> p.operation() == Operation.COMMIT_TRANSACTION || p.operation() == Operation.ABORT_TRANSACTION);
        }
    }
    /** Defaults are complete executable instances, not unbound templates. */
    public static List<Entry> list() {
        return List.of(instantiate(PRODUCE,"1",Map.of()), instantiate(PRODUCE,"2",Map.of()),
                instantiate(TRANSACTION,"1",Map.of()), instantiate(PRODUCE,"3",Map.of()),
                instantiate(TRANSACTION,"2",Map.of()), instantiate(OFFSET,"1",Map.of()));
    }
    public static boolean contains(String id, String revision) {
        return (PRODUCE.equals(id) && List.of("1","2","3").contains(revision))
                || (TRANSACTION.equals(id) && List.of("1","2").contains(revision))
                || (OFFSET.equals(id) && "1".equals(revision));
    }
    /** Bind and validate all parameters before constructing topology, steps, assertions or workload. No provisioning. */
    public static Entry instantiate(String id, String revision, Map<String,String> arguments) {
        if (!contains(id,revision)) throw new IllegalArgumentException("unknown catalogue id or revision");
        var params = OFFSET.equals(id) ? OFFSET_PARAMETERS : (PRODUCE.equals(id) && "3".equals(revision)
                || TRANSACTION.equals(id) && "2".equals(revision)) ? RECORD_PARAMETERS : List.<Fragment.Parameter>of();
        var binding = Fragment.binding(params, arguments);
        Map<String,String> bound = new TreeMap<>();
        params.forEach(p -> bound.put(p.name(),binding.apply("${"+p.name()+"}")));
        String topic = bound.getOrDefault("topic","t"), prefix = bound.getOrDefault("prefix","");
        if (PRODUCE.equals(id)) return produce(revision, params, bound, topic, prefix);
        if (TRANSACTION.equals(id)) return transaction(revision, params, bound, topic, prefix);
        return offset(params,bound,topic);
    }
    private static Entry entry(String id,String revision,String description,List<Fragment.Parameter> params,
            Map<String,String> args,String topic,String group,int partitions,List<Step> steps,List<Assertion> assertions,
            List<Phase> phases,List<String> instructions) {
        var scenario = new Scenario(id,new ClusterSpecification(1,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),
                Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Entry(id,revision,description,scenario,params,args,topic,group,phases,instructions);
    }
    private static RecordInput record(int p,String value) { return new RecordInput(p,value,value); }
    private static Phase phase(Operation operation,String checkpoint,boolean readback,RecordInput... records) {
        return new Phase(operation,List.of(records),checkpoint,readback,0);
    }
    private static void checkpoint(List<Step> steps,String name) { steps.add(new Step.AwaitWorkloadCheckpoint(name)); }
    private static void resume(List<Step> steps,String name) { steps.add(new Step.ResumeWorkload(name)); }
    private static Step.Witness witness(String name,StateQuery query,ConsistencyGuarantee minimum,Step.WitnessTiming timing) {
        return new Step.Witness(name,new StateRequest(query,minimum),timing);
    }
    private static void offsets(List<Step> steps,String name,TopicPartition p,Step.WitnessTiming timing) {
        steps.add(witness(name,new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER,timing));
    }
    private static Step.Witness log(String name,TopicPartition p,ReadIsolation isolation) {
        return witness(name,new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED,Step.WitnessTiming.AFTER_WORKLOAD);
    }
    private static ExactLogOracle exact(String name,TopicPartition p,long end,long[] offsets,String... values) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for(int i=0;i<values.length;i++) { byte[] b=values[i].getBytes(StandardCharsets.UTF_8); records.add(new StateValue.LogRecord(offsets[i],b,b)); }
        return new ExactLogOracle(name,p,0,end,records);
    }
    private static Entry produce(String rev,List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        var p = new TopicPartition(topic,0);
        List<Step> steps = new ArrayList<>(); steps.add(new Step.StartWorkload());
        checkpoint(steps,"ready"); offsets(steps,"empty",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready");
        checkpoint(steps,"baseline"); offsets(steps,"before",p,Step.WitnessTiming.WHEN_REACHED);
        steps.add(new Step.Inject(new FaultRule(LOST,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.DisconnectConnection())));
        resume(steps,"baseline"); checkpoint(steps,"retried"); offsets(steps,"retry",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"retried");
        steps.add(new Step.AwaitWorkload()); offsets(steps,"final",p,Step.WitnessTiming.AFTER_WORKLOAD);
        List<StateInvariant> invariants = new ArrayList<>(); String[] names={"empty","before","retry","final"};
        for(int i=0;i<names.length;i++) invariants.add(new StateInvariant.EndOffset(names[i],p,Comparison.EXACTLY,i));
        List<Assertion> assertions = new ArrayList<>(List.of(new FaultAppliedAssertion(LOST,1),new RetryIdentityOracle(LOST,p,"retry"),
                new StateInvariantOracle("isolated partition end offsets",invariants)));
        String before=prefix+"before", ambiguous=prefix+"ambiguous", after=prefix+"after";
        if(!rev.equals("1")) { steps.add(log("records",p,ReadIsolation.READ_COMMITTED)); assertions.add(exact("records",p,3,new long[]{0,1,2},before,ambiguous,after)); }
        String description = switch (rev) {
            case "1" -> "Idempotent Produce retry preserves batch identity, acknowledgement mode and partition end offsets after an applied disconnect.";
            case "2" -> "The revision 1 retry scenario with independent exact record-level durability and uniqueness evidence.";
            default -> "Parameterized idempotent Produce retry after applied disconnect with exact record evidence.";
        };
        List<String> instructions = new ArrayList<>(List.of(
                "Use one idempotent producer, acks=all, explicit partition t/0, one record per Produce. No other producers to t.",
                "ready: start and verify the SUT before signalling arrival; no Produce yet.",
                "baseline: send before, wait for acknowledgement, then arrive; wait for resume before sending ambiguous.",
                "retried: send ambiguous and wait for acknowledgement, read back before and ambiguous, then arrive; wait for resume."));
        if (rev.equals("1")) instructions.add("Send after using the same producer; read back all three values in order; complete only after these checks. Record readback is consumer evidence, not a backend log witness.");
        else instructions.add("Send after using the same producer, confirm acknowledgements and read back all three records; KESTREL independently checks exact committed log contents.");
        if (rev.equals("3")) instructions = List.of("Use one idempotent producer, acks=all, uncompressed, one record per request on the declared partition. Isolate the topic.",
                "Execute the declared phases in order; wait for resume after each checkpoint. Complete only after acknowledged sends and required client readback.");
        return entry(PRODUCE,rev,description,params,args,topic,"",1,steps,assertions,
                List.of(phase(Operation.READY,"ready",false),phase(Operation.PRODUCE,"baseline",false,record(0,before)),
                        phase(Operation.PRODUCE,"retried",true,record(0,ambiguous)),phase(Operation.PRODUCE,"",true,record(0,after))),
                instructions);
    }
    private static Entry transaction(String rev,List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        List<Step> steps=new ArrayList<>(); steps.add(new Step.StartWorkload()); checkpoint(steps,"ready");
        offsets(steps,"empty",new TopicPartition(topic,0),Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready"); steps.add(new Step.AwaitWorkload());
        List<Assertion> assertions=new ArrayList<>(); String committed=prefix+"committed", aborted=prefix+"aborted";
        for(int i=0;i<2;i++) { var p=new TopicPartition(topic,i); String c="committed-"+i,u="uncommitted-"+i;
            steps.add(log(c,p,ReadIsolation.READ_COMMITTED)); steps.add(log(u,p,ReadIsolation.READ_UNCOMMITTED));
            assertions.add(exact(c,p,4,new long[]{0},committed)); assertions.add(exact(u,p,4,new long[]{0,2},committed,aborted)); }
        return entry(TRANSACTION,rev,"Committed records on both partitions are visible; aborted records are present physically but absent from read_committed.",params,args,topic,"",2,steps,assertions,
                List.of(phase(Operation.READY,"ready",false),phase(Operation.COMMIT_TRANSACTION,"",false,record(0,committed),record(1,committed)),
                        phase(Operation.ABORT_TRANSACTION,"",true,record(0,aborted),record(1,aborted))),
                rev.equals("1") ? List.of("ready: establish SUT readiness; no producer writes yet.",
                        "Use one transactional producer; commit one record keyed/valued committed on each of t/0 and t/1; abort one record keyed/valued aborted on each partition. Wait for transaction completion before signalling final completion.") :
                        List.of("Use a single transactional producer with uncompressed batches. Commit then abort; read committed through the SUT. Empty checkpoint on an intermediate phase means continue, not complete."));
    }
    private static Entry offset(List<Fragment.Parameter> params,Map<String,String> args,String topic) {
        String group=args.get("group"); int offset=Integer.parseInt(args.get("offset")); var p=new TopicPartition(topic,0);
        List<Step> steps=new ArrayList<>(); steps.add(new Step.StartWorkload()); checkpoint(steps,"ready"); resume(steps,"ready");
        checkpoint(steps,"baseline");
        var query=new StateQuery.CommittedOffsets(group,Set.of(p));
        steps.add(witness("baseline-commit",query,ConsistencyGuarantee.UNORDERED,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.Inject(new FaultRule(COMMIT,RequestSelector.ofGroup(KafkaApiKey.of(8),group,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.ReturnError(KafkaErrorCode.of(7)))));
        resume(steps,"baseline"); checkpoint(steps,"ambiguous");
        steps.add(witness("ambiguous-commit",query,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED)); resume(steps,"ambiguous");
        steps.add(new Step.AwaitWorkload()); steps.add(witness("final-commit",query,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.AFTER_WORKLOAD));
        List<Assertion> assertions=new ArrayList<>(List.of(new FaultAppliedAssertion(COMMIT,1),new OffsetCommitRetryOracle(COMMIT,group,p,"ambiguous-commit","final-commit"),
                new StateInvariantOracle("ambiguous commit is applied and retry preserves it",List.of(
                        new StateInvariant.CommittedOffset("baseline-commit",p,Comparison.EXACTLY,0),
                        new StateInvariant.CommittedOffset("ambiguous-commit",p,Comparison.EXACTLY,offset),
                        new StateInvariant.CommittedOffset("final-commit",p,Comparison.EXACTLY,offset)))));
        // Seed real records; committed next offset is not beyond the end. One record at each offset.
        List<RecordInput> records=new ArrayList<>(); List<StateValue.LogRecord> expected=new ArrayList<>();
        for(int i=0;i<offset;i++){ String v="record-"+i; records.add(record(0,v)); byte[] b=v.getBytes(StandardCharsets.UTF_8); expected.add(new StateValue.LogRecord(i,b,b)); }
        steps.add(log("records",p,ReadIsolation.READ_COMMITTED));
        assertions.add(new ExactLogOracle("records",p,0,offset,expected));
        return entry(OFFSET,"1","After-apply OffsetCommit timeout; same group retries the same next offset",params,args,topic,group,1,steps,assertions,
                List.of(phase(Operation.READY,"ready",false),new Phase(Operation.PRODUCE,records,"",false,0),
                        new Phase(Operation.COMMIT_OFFSET,List.of(),"baseline",false,0),
                        new Phase(Operation.COMMIT_OFFSET_EXPECT_TIMEOUT,List.of(),"ambiguous",false,offset),
                        new Phase(Operation.COMMIT_OFFSET_RETRY,List.of(),"",true,offset)),
                List.of("Use a simple group commit outside group membership; no other commits. Require the first faulted response to report REQUEST_TIMED_OUT before signalling ambiguous. Retry identical next offset and require success."));
    }
}
