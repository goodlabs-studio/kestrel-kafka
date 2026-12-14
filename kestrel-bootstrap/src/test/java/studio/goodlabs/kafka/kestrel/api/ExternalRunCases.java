// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.application.port.out.*;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.*;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.outcome.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Executable control and receipt contract tests; the backend below is only a lifecycle test double. */
final class ExternalRunCases {
    static final Duration BOUND=Duration.ofSeconds(5);
    static final ClientProfile CLIENT=ClientProfile.undeclared();
    static void check(boolean b,String why){if(!b)throw new AssertionError(why);}
    private static void reject(Runnable body){try{body.run();}catch(IllegalArgumentException expected){return;}throw new AssertionError("invalid claim admitted");}
    private static final ProtocolProbePair PAIR=new ProtocolProbePair("wire",18,3,ProbeRoute.CONNECTION_LOCAL,"plain","tagged",new UnknownBodyTag(65000,new byte[]{1,2}),1000);
    static final ActorBinding.Intervention RECEIPT=new ActorBinding.Intervention("cut",ActorBinding.Mode.EXTERNAL,"test-intervention");
    static final ActorBinding ACTORS=new ActorBinding("test-adapter",List.of(RECEIPT));
    static PortableScenario definition(){return definition(Duration.ofSeconds(20));}
    static PortableScenario definition(Duration deadline){
        var spec=new ClusterSpecification(1,List.of(new TopicSpec("plain",1),new TopicSpec("tagged",1)),KafkaTarget.of(4,1));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitSignal("ready"),new Step.AwaitWorkloadCheckpoint("cut"),new Step.ResumeWorkload("cut"),new Step.AwaitWorkload());
        var authored=new PlanBuilder();
        authored.operation(new Open("wire"));authored.operation(new Checkpoint("cut"));var pair=authored.operation(PAIR);authored.operation(new Close("wire"));
        var scenario=new Scenario("external-control",spec,Set.of(),steps,List.of(new ProtocolProbeOracle(PAIR.expectation(),pair.ref())),deadline);
        var plan=authored.build("plain",List.of(Actor.wire("wire")),List.of("cut"));
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }
    private static ProtocolProbeReport.Receipt receipt(boolean equivalent){
        var a=new ProtocolProbeReport.Leg(18,3,"plain","1".repeat(32),1,0,-1,"plain:9092",Optional.empty(),"1".repeat(64),List.of(0),List.of(0),List.of(0));
        var b=new ProtocolProbeReport.Leg(18,3,"tagged","2".repeat(32),2,0,-1,"tagged:9092",Optional.of(PAIR.tag()),"2".repeat(64),List.of(0),List.of(0),List.of(equivalent?0:42));
        return new ProtocolProbeReport.Receipt("wire",ActionId.generated(3),a,b);
    }
    static ExternalRun.Actors complete(boolean equivalent){return new ExternalRun.Actors(new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(2),ActionId.generated(3),ActionId.generated(4)),List.of("wire"),List.of(new ProtocolProbeReport(List.of(receipt(equivalent))))));}
    static final class Provider implements BackendProvider {
        final AtomicInteger created=new AtomicInteger(),started=new AtomicInteger(),closed=new AtomicInteger();
        /** The implementation version the backends of this provider report: unknown unless a test states one. */
        volatile Optional<String> version=Optional.empty();
        /** The controller endpoint the sessions of this provider present: none unless a test states one (the backend then advertises the capability too). */
        volatile Optional<BootstrapEndpoints> controller=Optional.empty();
        /** A broken backend: it advertises the controller capability and presents no endpoint. */
        volatile boolean advertisesControllerWithoutOne=false;
        @Override public String name(){return "external-control-double";}
        @Override public ClusterBackend create(Map<String,String> options){
            created.incrementAndGet(); return new ClusterBackend(){
        @Override public java.util.Optional<String> implementationVersion() { return version; }

                final BackendCapabilities caps=controller.isPresent()||advertisesControllerWithoutOne?BackendCapabilities.of(CoreCapabilities.OBSERVATION,CoreCapabilities.CONTROLLER_ENDPOINT):BackendCapabilities.of(CoreCapabilities.OBSERVATION);
                public BackendCapabilities capabilities(){return caps;}
                public PreflightResult preflight(ClusterSpecification spec,Set<CapabilityRequirement> required){var missing=caps.missing(required);return missing.isEmpty()?new PreflightResult.Supported():new PreflightResult.Unsupported(missing,"test double lacks capability");}
                public ClusterSession start(ClusterSpecification spec){started.incrementAndGet();return new ClusterSession(){
                    private final AtomicBoolean done=new AtomicBoolean(); private Flow.Subscriber<? super ScenarioEvent> subscriber;
                    public ClusterSessionId id(){return new ClusterSessionId("external-control-double");}
                    public BootstrapEndpoints bootstrapEndpoints(){return new BootstrapEndpoints(List.of("test-double:9092"));}
                    @Override public Optional<BootstrapEndpoints> controllerEndpoints(){return controller;}
                    public BackendCapabilities runtimeCapabilities(){return caps;}
                    public FaultInjectionPort faults(){throw new AssertionError("unexpected fault");}
                    public ClusterMutationPort mutations(){throw new AssertionError("unexpected mutation");}
                    public StateInspectionPort state(){throw new AssertionError("unexpected witness");}
                    public ClusterObservationPort observations(){return pos -> sub -> {subscriber=sub;sub.onSubscribe(new Flow.Subscription(){public void request(long n){}public void cancel(){}});};}
                    public void close(){if(done.compareAndSet(false,true)){closed.incrementAndGet();if(subscriber!=null)subscriber.onComplete();}}
                };}
            };}
    }
    static void execution() throws Exception {
        var provider=new Provider();
        var target=ExecutionTarget.of(provider.name());
        var policy=RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var binding=ExternalWorkloadBinding.actors(CLIENT,ACTORS);
        try(var registry=BackendRegistry.of(List.of(provider));var kestrel=Kestrel.builder().sharedRegistry(registry).build()){
            for(boolean equivalent:List.of(true,false)){
                try(var run=kestrel.scenarios().startExternal(ExecutionRequest.of(definition()).on(target).policy(policy).external(binding))){
                    run.awaitEndpoints(BOUND);
                    reject(()->run.complete(complete(equivalent))); // Mandatory checkpoint not resumed.
                    reject(()->run.signalBarrier("foreign"));
                    reject(()->run.arrive("cut"));
                    reject(()->run.arrive("cut",new ActorBinding.Intervention("cut",ActorBinding.Mode.EXTERNAL,"wrong")));
                    run.signalBarrier("ready");run.signalBarrier("ready");
                    run.arriveAndAwaitResume("cut",RECEIPT,BOUND);run.arriveAndAwaitResume("cut",RECEIPT,BOUND);
                    check(run.state().resumed().equals(List.of("cut")),"resume was not granted");
                    reject(()->run.complete(new ExternalRun.Bare()));
                    reject(()->run.complete(new ExternalRun.Actors(new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(2),ActionId.generated(3),ActionId.generated(4)),List.of("wire"),List.of()))));
                    check(!run.state().completed()&&run.completion().isEmpty(),"refused report mutated completion");
                    var claim=complete(equivalent);run.complete(claim);run.complete(claim);
                    var outcome=run.await(BOUND);
                    check(equivalent?outcome.scenario().outcome() instanceof ScenarioOutcome.Passed:outcome.scenario().outcome() instanceof ScenarioOutcome.Failed,"unexpected verdict "+outcome.scenario().outcome());
                    check(run.state().terminal()&&run.state().bootstrapServers().isEmpty()&&run.state().completed(),"terminal control state inconsistent");
                    check(run.interventionReceipts().equals(Map.of("cut",RECEIPT)),"receipt replay mutated evidence");
                    check(outcome.report().isPresent()&&outcome.judgedEvidence().isPresent(),"missing report/judged evidence");
                    run.complete(claim);reject(()->run.complete(complete(!equivalent)));
                    check(run.completion().orElseThrow().equals(claim),"conflicting replay changed report");
                }
            }
            try(var run=kestrel.scenarios().startExternal(ExecutionRequest.of(definition()).on(target).policy(policy).external(binding))){
                run.awaitEndpoints(BOUND);run.cancel();run.cancel();
                check(run.await(BOUND).scenario().outcome() instanceof ScenarioOutcome.Cancelled,"cancel was not retained");
                reject(()->run.arrive("cut",RECEIPT));reject(()->run.complete(complete(true)));
                check(run.completion().isEmpty()&&run.state().terminal(),"cancelled run accepted report");
            }
            int before=provider.created.get(), startsBefore=provider.started.get();
            try(var run=kestrel.scenarios().startExternal(ExecutionRequest.of(definition()).on(target).policy(policy).external(ExternalWorkloadBinding.actors(CLIENT,new ActorBinding("test-adapter",List.of()))))){
                check(run.await(BOUND).scenario().outcome() instanceof ScenarioOutcome.Invalid,"missing intervention binding not refused");
                check(run.state().terminal()&&run.state().bootstrapServers().isEmpty(),"invalid plan published endpoints");
            }
            try(var run=kestrel.scenarios().startExternal(ExecutionRequest.of(definition()).on(target).policy(policy).external(ExternalWorkloadBinding.untyped(CLIENT)))){
                check(run.await(BOUND).scenario().outcome() instanceof ScenarioOutcome.Invalid,"missing binding not refused");
            }
            check(provider.created.get()==before&&provider.started.get()==startsBefore,"invalid binding provisioned a backend or session");
            check(provider.closed.get()==3,"owned session cleanup count differs: "+provider.closed.get());
        }
    }
    static void receipts(){
        var plan=definition().actorPlan().orElseThrow();
        ActorReportContract.validateJava(plan,complete(true).report());
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(3),ActionId.generated(2),ActionId.generated(4)),List.of("wire"),List.of(new ProtocolProbeReport(List.of(receipt(true)))))));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(2),ActionId.generated(3),ActionId.generated(4)),List.of("wrong"),List.of(new ProtocolProbeReport(List.of(receipt(true)))))));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(2),ActionId.generated(3),ActionId.generated(4)),List.of("wire"),List.of(new ProtocolProbeReport(List.of(new ProtocolProbeReport.Receipt("wire",ActionId.generated(2),receipt(true).plain(),receipt(true).tagged())))))));
        var scoped=new ScopedTopicExchange("writer",Map.of("a","x","b","y"),1000,1000);
        ActorReportContract.validateScoped(scoped,new ScopedTopicReport.Receipt("writer",ActionId.generated(1),Map.of("a",0,"b",29),Map.of("a",0,"b",29)));
        reject(()->ActorReportContract.validateScoped(scoped,new ScopedTopicReport.Receipt("writer",ActionId.generated(1),Map.of("a",0),Map.of("a",0,"b",29))));
        var key=new ShareCoordinatorKey("g","t",0);String uuid="1".repeat(32);
        var share=new ShareCoordinatorReport.Receipt("wire",ActionId.generated(1),key,uuid,new CoordinatorDiscoveryReport.Key(key.wireKey(uuid),0,1,"one:9092"),new CoordinatorDiscoveryReport.Key("g",0,0,"zero:9092"));
        ActorReportContract.validateShare("wire",key,share);reject(()->ActorReportContract.validateShare("other",key,share));
        var controller=new ControllerExchangeReport.Receipt("wire",ActionId.generated(1),1,"t-2",2);
        ActorReportContract.validateController("wire",true,1,"t",2,controller);reject(()->ActorReportContract.validateController("wire",true,0,"t",2,controller));
        var acks=new WireAcksReport.Receipt("wire",ActionId.generated(1),true,OptionalInt.empty(),"");
        ActorReportContract.validateAcks("wire",acks);reject(()->ActorReportContract.validateAcks("other",acks));
        var p=new TopicPartition("t",0);var q=new TopicPartition("u",0);var batch=new BatchProduceReport.Receipt("wire",ActionId.generated(1),Map.of(p,0,q,6));
        var entities=List.of(new ProduceEntity(p,"x"),new ProduceEntity(q,"x"));
        ActorReportContract.validateBatchProduce("wire",entities,batch);// what each entity was answered is the definition's statement (ActionAnswerOracle.BatchProduce), so a different answer is admitted
        ActorReportContract.validateBatchProduce("wire",entities,new BatchProduceReport.Receipt("wire",ActionId.generated(1),Map.of(p,0,q,0)));
        var supported=Catalogue.list().stream().filter(e->e.actorWorkload().map(ActorReportContract::supportsJava).orElse(false)).map(Catalogue.Entry::id).toList();
        check(supported.containsAll(List.of("authorization.scoped-topic-batch","protocol.unknown-tag-equivalence","coordinator.share-partition-isolation","metadata.controller-advertisement-follow")),"expected families not supported: "+supported);
        System.out.println("Java typed report vocabulary covers "+supported.size()+" default catalogue actor plans: "+supported);
    }
    static PortableScenario managedDefinition(){
        var authored=new PlanBuilder();
        authored.operation(new Open("wire"));authored.operation(new Checkpoint("cut"));var pair=authored.operation(PAIR);authored.operation(new Close("wire"));
        var scenario=new Scenario("managed-control",definition().scenario().cluster(),Set.of(),
                List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("cut"),new Step.ResumeWorkload("cut"),new Step.AwaitWorkload()),
                List.of(new ProtocolProbeOracle(PAIR.expectation(),pair.ref())),Duration.ofSeconds(20));
        var plan=authored.build("plain",List.of(Actor.wire("wire")),List.of());
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }
    /** A provider that installs whichever executor a test last chose: a managed executor is registered with the facade, never handed to a run. */
    static final class Installed implements ActorExecutorProvider {
        static final Reference REF=new Reference("test-installed","1");
        volatile OperationBinding current;
        @Override public Descriptor descriptor(){return new Descriptor(REF,"the executor under test",CLIENT);}
        @Override public OperationBinding create(){return current;}
        <T extends OperationBinding> T install(T executor){current=executor;return executor;}
    }
    static final class ManagedExecutor implements OperationBinding {
        final List<ActionId> calls=new CopyOnWriteArrayList<>();
        final AtomicInteger opened=new AtomicInteger(),closed=new AtomicInteger();
        final CountDownLatch entered=new CountDownLatch(1);
        final boolean equivalent,missing,cleanupFailure,blocked,unsupported;
        ManagedExecutor(boolean equivalent,boolean missing,boolean cleanupFailure,boolean blocked,boolean unsupported){
            this.equivalent=equivalent;this.missing=missing;this.cleanupFailure=cleanupFailure;this.blocked=blocked;this.unsupported=unsupported;
        }
        public ClientProfile clientProfile(){return CLIENT;}
        public Capabilities capabilities(){return Capabilities.OPERATIONS_ONLY;}
        public Optional<String> unsupported(studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest d,ExecutionTarget t){return unsupported?Optional.of("test unsupported native operation"):Optional.empty();}
        public Session open(ActorWorkload plan,BootstrapEndpoints endpoints,BindingContext context){
            check(endpoints.asBootstrapServers().equals("test-double:9092"),"managed endpoint differs");opened.incrementAndGet();
            return new Session(){
                public void execute(ActionId ordinal,Action action) throws InterruptedException {
                    calls.add(ordinal);entered.countDown();if(blocked)new CountDownLatch(1).await();
                }
                public List<WorkloadObservations> reports(){return missing?List.of():List.of(new ProtocolProbeReport(List.of(receipt(equivalent))));}
                public void close(){closed.incrementAndGet();if(cleanupFailure)throw new IllegalStateException("native cleanup failed");}
            };
        }
    }
    static void managedExecution() throws Exception {
        var provider=new Provider();var target=ExecutionTarget.of(provider.name());
        var policy=RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var installed=new Installed();
        try(var registry=BackendRegistry.of(List.of(provider));var kestrel=Kestrel.builder().sharedRegistry(registry).actorExecutor(installed).build()){
            for(boolean equivalent:List.of(true,false)){
                var executor=installed.install(new ManagedExecutor(equivalent,false,false,false,false));
                check(kestrel.scenarios().preflight(ExecutionRequest.of(managedDefinition()).on(target).policy(policy).managed(Installed.REF)).refusal().isEmpty(),"managed preflight failed");
                var result=kestrel.scenarios().run(ExecutionRequest.of(managedDefinition()).on(target).policy(policy).managed(Installed.REF),BOUND);
                check(equivalent?result.scenario().outcome() instanceof ScenarioOutcome.Passed:result.scenario().outcome() instanceof ScenarioOutcome.Failed,"unexpected managed verdict "+result.scenario().outcome());
                check(executor.calls.equals(List.of(ActionId.generated(1),ActionId.generated(3),ActionId.generated(4))),"engine did not own checkpoint and action order");
                check(executor.opened.get()==1&&executor.closed.get()==1,"managed client cleanup differs");
                check(result.report().isPresent()&&result.judgedEvidence().isPresent(),"managed evidence missing");
            }
            for(boolean missing:List.of(true,false)){
                var executor=installed.install(new ManagedExecutor(true,missing,!missing,false,false));
                var result=kestrel.scenarios().run(ExecutionRequest.of(managedDefinition()).on(target).policy(policy).managed(Installed.REF),BOUND);
                check(!(result.scenario().outcome() instanceof ScenarioOutcome.Passed)&&result.report().isEmpty(),"invalid or unclean client report accepted");
                check(executor.closed.get()==1,"failed executor was not cleaned");
            }
            var blocked=installed.install(new ManagedExecutor(true,false,false,true,false));
            try(var run=kestrel.scenarios().start(ExecutionRequest.of(managedDefinition()).on(target).policy(policy).managed(Installed.REF))){
                check(blocked.entered.await(BOUND.toMillis(),TimeUnit.MILLISECONDS),"managed action did not start");
                run.cancel();var result=run.await(BOUND);
                check(result.scenario().outcome() instanceof ScenarioOutcome.Cancelled,"managed cancellation differs: "+result.scenario().outcome());
                check(result.report().isEmpty()&&blocked.calls.equals(List.of(ActionId.generated(1)))&&blocked.closed.get()==1,"cancelled client retained claims or executed subsequent action");
            }
            int before=provider.created.get(),starts=provider.started.get();
            var unsupported=installed.install(new ManagedExecutor(true,false,false,false,true));
            var refused=kestrel.scenarios().run(ExecutionRequest.of(managedDefinition()).on(target).policy(policy).managed(Installed.REF),BOUND);
            check(refused.scenario().outcome() instanceof ScenarioOutcome.Unsupported,"unsupported adapter admitted");
            var external=installed.install(new ManagedExecutor(true,false,false,false,false));
            refused=kestrel.scenarios().run(ExecutionRequest.of(definition()).on(target).policy(policy).managed(Installed.REF),BOUND);
            check(refused.scenario().outcome() instanceof ScenarioOutcome.Unsupported,"external intervention admitted through managed path");
            check(provider.created.get()==before&&provider.started.get()==starts&&unsupported.opened.get()==0&&external.opened.get()==0,"refused managed run provisioned resources");
            check(provider.closed.get()==5,"managed backend cleanup count differs");
        }
    }
    /** #455: a typed plan's declared reads are judged from the client's report on the same oracle the remote host uses. */
    static PortableScenario readsDefinition(){
        var spec=new ClusterSpecification(1,List.of(new TopicSpec("plain",2)),KafkaTarget.of(4,1));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkload());
        var authored=new PlanBuilder();
        authored.operation(new Open("wire"));
        authored.operation(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED,List.of(new ActorWorkload.ReadExtent(0,1),new ActorWorkload.ReadExtent(1,1))))
                .expecting(Expect.readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED,List.of(new Catalogue.ExpectedRecord(0,0,null,"a"),new Catalogue.ExpectedRecord(1,0,"",""))));
        authored.operation(new NoCommittedRecords(1,50)).expecting(Expect.nothingCommitted(studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),1));
        authored.operation(new Close("wire"));
        var plan=authored.build("plain",List.of(Actor.wire("wire")));
        var scenario=new Scenario("external-reads",spec,Set.of(),steps,List.of(authored.assertions("plain").reads().orElseThrow()),Duration.ofSeconds(20));
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }
    private static ExternalRun.Actors reads(ActorReadReport.Read... reads){
        return new ExternalRun.Actors(new ActorReportContract.Completion(List.of(ActionId.generated(1),ActionId.generated(2),ActionId.generated(3),ActionId.generated(4)),List.of("wire"),reads.length==0?List.of():List.of(new ActorReadReport(List.of(reads)))));
    }
    private static ActorReadReport.ObservedRecord seen(int p,long o,String k,String v){return new ActorReadReport.ObservedRecord("plain",p,o,k,v);}
    private static final studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation COMMITTED=studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
    private static ActorReadReport.Read readback(ActorReadReport.ObservedRecord... records){return new ActorReadReport.Read(ActionId.generated(2),ActorReadReport.Kind.READBACK,COMMITTED,0,List.of(records));}
    private static ActorReadReport.Read none(long elapsed,ActorReadReport.ObservedRecord... records){return new ActorReadReport.Read(ActionId.generated(3),ActorReadReport.Kind.NO_COMMITTED_RECORDS,COMMITTED,elapsed,List.of(records));}
    static void readsAreJudgedFromTheReport() throws Exception {
        var provider=new Provider();
        var target=ExecutionTarget.of(provider.name());
        var policy=RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var binding=ExternalWorkloadBinding.actors(CLIENT,new ActorBinding("test-adapter",List.of()));
        try(var registry=BackendRegistry.of(List.of(provider));var time=new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();var kestrel=Kestrel.builder().sharedRegistry(registry).time(time).build()){
            record Case(String name,ExternalRun.Actors report,boolean admitted,Class<?> verdict){}
            var good=List.of(seen(0,0,null,"a"),seen(1,0,"",""));
            var cases=List.of(
                new Case("matching, with a record beyond the prefix",reads(readback(seen(0,0,null,"a"),seen(0,1,null,"late"),seen(1,0,"","")),none(50)),true,ScenarioOutcome.Passed.class),
                new Case("omitted reads",reads(),true,ScenarioOutcome.Invalid.class),
                new Case("one read omitted",reads(readback(good.toArray(new ActorReadReport.ObservedRecord[0]))),true,ScenarioOutcome.Invalid.class),
                new Case("wrong value",reads(readback(seen(0,0,null,"x"),seen(1,0,"","")),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("null key reported as empty",reads(readback(seen(0,0,"","a"),seen(1,0,"","")),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("empty key reported as null",reads(readback(seen(0,0,null,"a"),seen(1,0,null,"")),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("partial readback",reads(readback(seen(0,0,null,"a")),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("offset gap",reads(readback(seen(0,0,null,"a"),seen(1,1,"","")),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("a committed record where none must be visible",reads(readback(seen(0,0,null,"a"),seen(1,0,"","")),none(50,seen(1,0,null,"leak"))),true,ScenarioOutcome.Failed.class),
                new Case("wrong isolation",reads(new ActorReadReport.Read(ActionId.generated(2),ActorReadReport.Kind.READBACK,studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,0,good),none(50)),true,ScenarioOutcome.Failed.class),
                new Case("receipt for the wrong ordinal",reads(new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READBACK,COMMITTED,0,good),none(50)),false,null),
                new Case("receipt of the wrong kind",reads(new ActorReadReport.Read(ActionId.generated(2),ActorReadReport.Kind.NO_COMMITTED_RECORDS,COMMITTED,50,good),none(50)),false,null),
                new Case("window read for too short a time",reads(readback(good.toArray(new ActorReadReport.ObservedRecord[0])),none(49)),false,null));
            for(var c:cases){
                try(var run=kestrel.scenarios().startExternal(ExecutionRequest.of(readsDefinition()).on(target).policy(policy).external(binding))){
                    run.awaitEndpoints(BOUND);
                    // the plan's 50 ms window has passed on the run's clock, so each case is refused or judged for its own report and not for being early
                    time.advance(Duration.ofMillis(50));
                    if(!c.admitted()){reject(()->run.complete(c.report()));check(!run.state().completed(),c.name()+": a refused report mutated completion");run.cancel();continue;}
                    run.complete(c.report());
                    var outcome=run.await(BOUND).scenario().outcome();
                    check(c.verdict().isInstance(outcome),c.name()+": unexpected verdict "+outcome);
                }
            }
        }
    }
    /** S16: the consumer ran the workload itself; the engine measures time on the run's clock and a report cannot make it pass. */
    static void aCompletionBeforeTheDeclaredIntervalsHavePassedIsRefusedWhateverItReports() throws Exception {
        var provider=new Provider();
        var target=ExecutionTarget.of(provider.name());
        var policy=RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var binding=ExternalWorkloadBinding.actors(CLIENT,new ActorBinding("test-adapter",List.of()));
        var good=List.of(seen(0,0,null,"a"),seen(1,0,"",""));
        try(var registry=BackendRegistry.of(List.of(provider));var time=new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();var kestrel=Kestrel.builder().sharedRegistry(registry).time(time).build();
            var run=kestrel.scenarios().startExternal(ExecutionRequest.of(readsDefinition()).on(target).policy(policy).external(binding))){
            run.awaitEndpoints(BOUND);
            // a report that is exactly right, including a window that says it read for its full 50 ms
            var report=reads(readback(good.toArray(new ActorReadReport.ObservedRecord[0])),none(50));
            reject(()->run.complete(report));
            check(!run.state().completed(),"an early completion was recorded");
            time.advance(Duration.ofMillis(49));
            reject(()->run.complete(report));
            time.advance(Duration.ofMillis(1));
            run.complete(report);
            check(run.await(BOUND).scenario().outcome() instanceof ScenarioOutcome.Passed,"the same report passes once the interval has passed on the run's clock");
        }
    }
    /** #455: the canonical contract refuses an authored definition that declares a read or exact-wire response but omits its assertion, and an unreported observation of the stated one is Invalid. */
    static void authoredDefinitionsCannotOmitTheirJudgedObservations() throws Exception {
        var reads=readsDefinition();
        var plan=reads.actorPlan().orElseThrow();
        var spec=reads.scenario().cluster();
        var ordinary=new ProtocolProbeOracle(PAIR.expectation(),ActionRef.generated(3));
        var omitting=new Scenario("omits-reads",spec,Set.of(),reads.scenario().steps(),List.of(ordinary),Duration.ofSeconds(20));
        reject(()->new PortableScenario(omitting, new WorkloadContract.ActorPlan(plan)));
        var wireAuthored=new PlanBuilder();
        wireAuthored.operation(new Open("wire"));wireAuthored.operation(new WireConnect("wire",0,1000,""));
        wireAuthored.operation(new WireListOffset("wire",0,7,-1,1000)).expecting(Expect.wireAnswers(ActorWireReport.Kind.LIST_OFFSET,1));
        wireAuthored.operation(new Close("wire"));
        var wirePlan=wireAuthored.build("plain",List.of(Actor.wire("wire")));
        check(wirePlan.operations().stream().anyMatch(ActorWireAdmission::supports),"the wire plan declares an exact-wire response");
        var omittingWire=new Scenario("omits-wire",spec,Set.of(),reads.scenario().steps(),List.of(ordinary),Duration.ofSeconds(20));
        reject(()->new PortableScenario(omittingWire, new WorkloadContract.ActorPlan(wirePlan)));
        var stated=new Scenario("states-wire",spec,Set.of(),reads.scenario().steps(),List.of(wireAuthored.assertions("plain").wire().orElseThrow()),Duration.ofSeconds(20));
        check(new PortableScenario(stated, new WorkloadContract.ActorPlan(wirePlan)).actorPlan().isPresent(),"a definition stating its wire assertion is valid");
        // the accepted form never passes without the observation
        var provider=new Provider();
        var target=ExecutionTarget.of(provider.name());
        var policy=RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var binding=ExternalWorkloadBinding.actors(CLIENT,new ActorBinding("test-adapter",List.of()));
        try(var registry=BackendRegistry.of(List.of(provider));var time=new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();var kestrel=Kestrel.builder().sharedRegistry(registry).time(time).build();
            var run=kestrel.scenarios().startExternal(ExecutionRequest.of(reads).on(target).policy(policy).external(binding))){
            run.awaitEndpoints(BOUND);
            time.advance(Duration.ofMillis(50));
            run.complete(reads());
            check(run.await(BOUND).scenario().outcome() instanceof ScenarioOutcome.Invalid,"an unreported observation is never a pass");
        }
    }
    public static void main(String[] args) throws Exception {aCompletionBeforeTheDeclaredIntervalsHavePassedIsRefusedWhateverItReports();System.out.println("PASS early completion refused");receipts();System.out.println("PASS shared typed receipts and negative controls");readsAreJudgedFromTheReport();System.out.println("PASS actor reads judged from the report");authoredDefinitionsCannotOmitTheirJudgedObservations();System.out.println("PASS authored definitions cannot omit judged observations");execution();System.out.println("PASS Java external run, checkpoint and replay admission, oracle failure, cancellation and no-provision refusal");managedExecution();System.out.println("PASS managed actor execution, checkpoint ownership, typed claims, cleanup, cancellation and preflight refusal");}
}
