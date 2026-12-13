// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Transport-independent runtime admission. Shape/identity checks, not the Kafka correctness verdict. */
public final class ActorReportContract {
    private ActorReportContract() {}
    public record Completion(List<ActionId> completedActions, List<String> actors, List<WorkloadObservations> reports) {
        public Completion {
            completedActions = List.copyOf(completedActions); actors = List.copyOf(actors); reports = List.copyOf(reports);
            if (!reports.isEmpty()) new WorkloadObservationBundle(reports);
        }
        public Optional<WorkloadObservations> observations() {
            var claims=new ArrayList<>(reports);
            for(var report:reports)if(report instanceof ProtocolExchangeReport r)r.topology().ifPresent(claims::add);
            return claims.isEmpty() ? Optional.empty() : Optional.of(claims.size() == 1 ? claims.get(0) : new WorkloadObservationBundle(claims));
        }
    }
    public static void validateEnvelope(List<ActionId> planIds, List<String> expectedActors, List<ActionId> completed, List<String> actors) {
        if (completed.size() != planIds.size()) throw new IllegalArgumentException("incomplete actor action report");
        for (int i = 0; i < planIds.size(); i++) if (!completed.get(i).equals(planIds.get(i))) throw new IllegalArgumentException("completed action differs from the plan order at '" + planIds.get(i) + "'");
        if (actors.size() != expectedActors.size() || !new HashSet<>(actors).equals(new HashSet<>(expectedActors)))
            throw new IllegalArgumentException("missing, foreign or duplicate actor observations");
    }
    public static void validateScoped(ScopedTopicExchange action, ScopedTopicReport.Receipt receipt) {
        if (!action.actor().equals(receipt.actor()) || !action.values().keySet().equals(receipt.metadata().keySet())
                || !action.values().keySet().equals(receipt.produce().keySet())) throw new IllegalArgumentException("invalid scoped topic receipt");
    }
    public static void validateProbe(ProtocolProbePair action, ProtocolProbeReport.Receipt receipt) {
        if (!receipt.matches(action.expectation())) throw new IllegalArgumentException("invalid exact protocol pair receipt");
    }
    public static void validateShare(String actor, studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key, ShareCoordinatorReport.Receipt receipt) {
        if (!actor.equals(receipt.actor()) || !key.equals(receipt.key())) throw new IllegalArgumentException("invalid share coordinator receipt");
    }
    public static void validateController(String actor, boolean create, int broker, String prefix, int attempts, ControllerExchangeReport.Receipt receipt) {
        if (!actor.equals(receipt.actor()) || receipt.broker()!=broker || (create
                ? receipt.attempts()<1 || receipt.attempts()>attempts || !receipt.createdTopic().equals(prefix+"-"+receipt.attempts())
                : receipt.attempts()!=0 || !receipt.createdTopic().isEmpty())) throw new IllegalArgumentException("controller receipt differs");
    }
    /** The receipt is the actor's and reports what happened to the one request; whether the outcome is the one the experiment requires is the definition's {@code WireAcksOracle}. */
    public static void validateAcks(String actor, WireAcksReport.Receipt receipt) {
        boolean valid = receipt.error().orElse(0) >= 0 && (receipt.sent() || !receipt.transport().isEmpty() || receipt.error().isEmpty());
        if (!actor.equals(receipt.actor()) || !valid) throw new IllegalArgumentException("malformed acknowledgment receipt");
    }
    public static void validateBatchProduce(String actor, List<ProduceEntity> entities, BatchProduceReport.Receipt receipt) {
        // The receipt answers exactly the entities of the request; what each was answered is the definition's statement (ActionAnswerOracle.BatchProduce).
        if (!actor.equals(receipt.actor()) || receipt.errors().size()!=entities.size() || entities.stream().anyMatch(e -> !receipt.errors().containsKey(e.partition())))
            throw new IllegalArgumentException("batch Produce result names other entities than the request");
    }
    /** Java admission supports exactly these actions for now. A completed ordinal is never a substitute for a required receipt. */
    private static boolean additional(Action a) {
        return a instanceof BatchOffsetFetch || a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch || a instanceof OffsetRequest || a instanceof AwaitTransactionInit
                || a instanceof ProbeSupersededTransaction || a instanceof StartTransactionInit
                || a instanceof ProduceKeyed || a instanceof PollProduced || a instanceof OpenKeyedProducer
                || a instanceof OpenGroupConsumer || a instanceof LookupCoordinator || a instanceof InitAtCoordinator
                || a instanceof BindGroupCoordinator || a instanceof ExternalOpen || a instanceof ExternalSend
                || a instanceof ExternalFinish || a instanceof ProbeApiVersions || a instanceof CaptureLeaderEpoch || a instanceof EpochEndOffset
                || a instanceof MemberRequest || a instanceof AwaitMemberRequest || a instanceof OpenRawProducer
                || a instanceof StartRawProduce || a instanceof AwaitRawProduce || a instanceof CheckRawConnection
                || a instanceof ResolveTransaction || a instanceof SettleTransaction || a instanceof RecoverTransaction
                || a instanceof WirePartitionRead || ActorReadAdmission.supports(a) || ActorWireAdmission.supports(a) || ControlLaneAdmission.supports(a) || NativeConsumerAdmission.supports(a) || ProtocolExchangeAdmission.supports(a) || ProducerOutcomeAdmission.supports(a) || ClientOperationAdmission.supports(a) || ordinalOnly(a);
    }
    /** {@code WaitInterval} needs no receipt of a performer: the engine performs it and measures its time ({@link ElapsedIntervals}). Remote admission has no dedicated action receipt for these operations. Actual native execution is still required;
     * independent scenario oracles are not replaced by a completion ordinal. Data reads, named read witnesses and exact-wire responses have their own receipts (#455). */
    private static boolean ordinalOnly(Action a) {
        return ordinalOnlyByDesign(a)
                || a instanceof WaitInterval;
    }
    /**
     * The native {@code Metadata} refresh has nothing to report that any verdict reads: a native client does not expose its answer and no
     * catalogue assertion refers to one (audited by {@code ClientOperationReceiptTest}), so completing it is all that is required of it.
     * Produce and SeedRecord are not here: each reports what it sent and where it was acknowledged ({@link ClientOperationAdmission}).
     */
    public static boolean ordinalOnlyByDesign(Action a) {
        return a instanceof Metadata;
    }
    private static boolean additionalReport(WorkloadObservations report) {
        return report instanceof PartitionedOffsetReport || report instanceof ClientOperationReport || report instanceof ControlLaneReport || report instanceof NamedLogReadReport || report instanceof ActorReadReport || report instanceof ActorWireReport || report instanceof TopicIdFetchReport || report instanceof ProducerOutcomeReport || report instanceof NativeProducerIdentityReport || report instanceof ProtocolExchangeReport || report instanceof NativeConsumerReport || report instanceof BatchOffsetFetchReport || report instanceof OffsetDepartureReport || report instanceof OverlappingInitReport
                || report instanceof KeyedBatchReport || report instanceof CoordinatorDiscoveryReport || report instanceof ExternalNativeReport
                || report instanceof ApiVersionReport || report instanceof LeaderEpochReport || report instanceof OutstandingRequestReport || report instanceof TransactionResolutionReport;
    }
    private static <T extends WorkloadObservations,R> List<R> values(Completion completion,Class<T> type,java.util.function.Function<T,List<R>> projection) {
        return completion.reports().stream().filter(type::isInstance).map(type::cast).findFirst().map(projection).orElse(List.of());
    }
    private static void validateAdditional(ActorWorkload plan,Completion completion) {
        var actions=ActorReceiptFamilies.index(plan.actions());
        TopicIdFetchAdmission.validate(plan.topic(),actions,values(completion,TopicIdFetchReport.class,TopicIdFetchReport::receipts),values(completion,ProtocolExchangeReport.class,ProtocolExchangeReport::receipts).stream().filter(ProtocolExchangeReport.Metadata.class::isInstance).map(ProtocolExchangeReport.Metadata.class::cast).toList());
        var inputs=new HashMap<String,String>();for(var actor:plan.actors())inputs.put(actor.id(),actor.inputTopic());
        var resolved=ControlLaneAdmission.validate(plan.topic(),inputs,actions,values(completion,ControlLaneReport.class,ControlLaneReport::receipts));
        ClientOperationAdmission.validate(plan.topic(),actions,values(completion,ControlLaneReport.class,ControlLaneReport::receipts),values(completion,ClientOperationReport.class,ClientOperationReport::receipts));
        ProducerOutcomeAdmission.validate(plan.topic(),actions,completion.reports().stream().filter(ProducerOutcomeReport.class::isInstance).map(ProducerOutcomeReport.class::cast).findFirst(),values(completion,NativeProducerIdentityReport.class,NativeProducerIdentityReport::observations),resolved);
        ProtocolExchangeAdmission.validate(actions,completion.reports().stream().filter(ProtocolExchangeReport.class::isInstance).map(ProtocolExchangeReport.class::cast).findFirst());
        NativeConsumerAdmission.validate(actions,completion.reports().stream().filter(NativeConsumerReport.class::isInstance).map(NativeConsumerReport.class::cast).findFirst());
        ActorReceiptFamilies.batchOffsets(actions,values(completion,BatchOffsetFetchReport.class,BatchOffsetFetchReport::receipts));
        ActorReceiptFamilies.partitionedOffsets(actions,values(completion,PartitionedOffsetReport.class,PartitionedOffsetReport::receipts));
        ActorReceiptFamilies.offsetDeparture(actions,values(completion,OffsetDepartureReport.class,OffsetDepartureReport::receipts));
        ActorReceiptFamilies.overlappingInit(actions,values(completion,OverlappingInitReport.class,OverlappingInitReport::inits),values(completion,OverlappingInitReport.class,OverlappingInitReport::probes));
        ActorReceiptFamilies.keyed(actions,values(completion,KeyedBatchReport.class,KeyedBatchReport::receipts));
        var lookups=values(completion,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::lookups);
        ActorReceiptFamilies.coordinator(actions,lookups,values(completion,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::inits));
        var groups=new HashMap<String,String>();for(var actor:plan.actors())groups.put(actor.id(),actor.group());
        ActorReceiptFamilies.groupBindings(actions,groups,lookups,values(completion,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::groupBindings));
        ActorReceiptFamilies.external(actions,values(completion,ExternalNativeReport.class,ExternalNativeReport::receipts),values(completion,ApiVersionReport.class,ApiVersionReport::probes));
        ActorReceiptFamilies.leaderEpoch(actions,values(completion,LeaderEpochReport.class,LeaderEpochReport::captures),values(completion,LeaderEpochReport.class,LeaderEpochReport::queries));
        ActorReceiptFamilies.outstanding(actions,values(completion,OutstandingRequestReport.class,OutstandingRequestReport::members),values(completion,OutstandingRequestReport.class,OutstandingRequestReport::raw));
        ActorReceiptFamilies.transactionResolution(actions,values(completion,TransactionResolutionReport.class,TransactionResolutionReport::resolutions),values(completion,TransactionResolutionReport.class,TransactionResolutionReport::recoveries));
        NamedLogReadAdmission.validate(plan.topic(),actions,values(completion,NamedLogReadReport.class,NamedLogReadReport::reads));
        ActorReadAdmission.validate(plan.topic(),actions,values(completion,ActorReadReport.class,ActorReadReport::reads));
        ActorWireAdmission.validate(actions,values(completion,ActorWireReport.class,ActorWireReport::responses));
        // Reject an empty report that otherwise has no action to bind it to.
        for(var report:completion.reports()) {
            if(report instanceof OverlappingInitReport r && r.inits().isEmpty() && r.probes().isEmpty()
                    || report instanceof CoordinatorDiscoveryReport c && c.lookups().isEmpty() && c.inits().isEmpty() && c.groupBindings().isEmpty()
                    || report instanceof NativeProducerIdentityReport n && n.observations().isEmpty())
                throw new IllegalArgumentException("empty typed report");
        }
    }
    /**
     * Whether the receipt of this action can be admitted the moment it is reported ({@link #admit}), which is what a host-driven binding needs: it
     * is told one action at a time. A kind of action is named here only when every rule that governs its receipt can be enforced on a prefix of the
     * plan; the others have receipt families that are admitted only with the whole completion, and a binding is not handed them. Open, Close,
     * Metadata and Produce have no receipt family (they are performed; completion by order is all that is required of them), the acknowledgments
     * of queued sends and the quiet interval are control-lane receipts and a readback is a data-read receipt.
     */
    public static boolean admitsIncrementally(Action a) {
        return a instanceof Open || a instanceof Close || a instanceof Metadata || a instanceof Produce || a instanceof SeedRecord || a instanceof QueueProduce
                || a instanceof AwaitAcks || a instanceof NoAcks || a instanceof Readback || a instanceof WireMetadata
                || a instanceof BeginTransaction || a instanceof EndTransaction || a instanceof AbandonTransaction
                || a instanceof WireConnect || ActorWireAdmission.supports(a) || a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch
                || a instanceof LookupCoordinator || a instanceof InitAtCoordinator || a instanceof BindGroupCoordinator || a instanceof BatchOffsetFetch
                // the data reads of every kind, the polls of a native consumer and its commits, and the group member's control-lane observations (#525, S21): none of
                // them holds an expectation of its own receipt, so the receipt is admitted for its shape and identity the moment it is reported
                || ActorReadAdmission.supports(a) || incrementalConsumer(a) || lifecycleOnly(a)
                // the outcome of a native Produce attempt, of a commit attempt, of a staged offset, of a stable offset fetch and of a producer's identity: each receipt is
                // checked against its own request and the partitions the plan bound, and what became of the attempt is the definition's statement
                || ProducerOutcomeAdmission.supports(a)
                // a window read for its whole interval against a named witness of the log: its receipt names that witness, which the request carries
                || loggedWindow(a);
    }

    /** A values window that is compared with an independent witness of the log (named by the request); its receipt is the values the client read, keyed by that witness. */
    private static boolean loggedWindow(Action a) {
        return a instanceof ReadValuesWindow w && !w.logWitness().isEmpty();
    }

    /** The opening of a consumer or a discovery client and the pause of a fetch: performed, with no receipt family beyond completion by order. */
    private static boolean lifecycleOnly(Action a) {
        return a instanceof OpenDirectConsumer || a instanceof OpenGroupConsumer || a instanceof OpenSubscription || a instanceof OpenDiscovery || a instanceof OpenAbandonablePoll || a instanceof SetFetchPaused;
    }

    /** The native consumer's polls and commits, and the control-lane observations of a group member, whose receipts can be admitted on a prefix of the plan. */
    private static boolean incrementalConsumer(Action a) {
        return a instanceof PollRecords || a instanceof PollNative || a instanceof PollTopicRecords || a instanceof CommitConsumed || a instanceof CommitRecord || a instanceof NativeListOffset
                || a instanceof AwaitAssignment || a instanceof BindPartition || a instanceof AwaitValues || a instanceof CheckRevocations || a instanceof ProcessOne || a instanceof FinalizedFeature
                // the windows of a poll (a window joined after its own start), the readiness of a first Fetch, the reset of an abandoned poll and the discovery of a native client: each
                // receipt is checked against its own request and, for a window, against the start before it, which a prefix of the plan carries
                || a instanceof StartPollWindow || a instanceof JoinPollWindow || a instanceof AwaitDirectFetch || a instanceof ResetAbandonablePoll || a instanceof AwaitDiscovery;
    }

    private static boolean receiptRequired(Action a) {
        return a instanceof AwaitAcks || incrementalConsumer(a) && !(a instanceof StartPollWindow) || ActorReadAdmission.supports(a) || a instanceof NoAcks || a instanceof Readback || a instanceof WireMetadata || ClientOperationAdmission.supports(a)
                || ActorWireAdmission.supports(a) || a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch
                || a instanceof LookupCoordinator || a instanceof InitAtCoordinator || a instanceof BindGroupCoordinator || a instanceof BatchOffsetFetch || ProducerOutcomeAdmission.supports(a) || loggedWindow(a);
    }

    /**
     * Admits the receipt of ONE action as it is reported (consolidation design 8.8, the incremental entry point of a remote binding): {@code reports}
     * are every typed claim reported so far, the claims of {@code action} among them, and the prefix of the plan up to and including {@code action}
     * is validated exactly as the whole plan is at its end (shape, identity, order, the receipt family the action requires, and no receipt for an
     * action that has none). A rejection is an {@link IllegalArgumentException}: the run is {@code Invalid}, never a pass. This is an admission of
     * shape and identity, not the verdict on what was observed: that is judged on independent evidence.
     */
    public static void admit(ActorWorkload plan, ActionId action, List<WorkloadObservations> reports) {
        var prefix = new ArrayList<PlannedAction>();
        PlannedAction current = null;
        for (var planned : plan.actions()) {
            prefix.add(planned);
            if (planned.id().equals(action)) { current = planned; break; }
        }
        if (current == null) throw new IllegalArgumentException("a receipt for '" + action + "', which is no action of the plan");
        if (!admitsIncrementally(current.action()))
            throw new IllegalArgumentException("the receipt of action '" + action + "' (" + current.action().getClass().getSimpleName() + ") cannot be admitted one action at a time");
        var actions = ActorReceiptFamilies.index(prefix);
        var inputs = new HashMap<String, String>();
        for (var actor : plan.actors()) inputs.put(actor.id(), actor.inputTopic());
        var control = new ArrayList<ControlLaneReport.Receipt>();
        var reads = new ArrayList<ActorReadReport.Read>();
        var operations = new ArrayList<ClientOperationReport.Receipt>();
        var exchanges = new ArrayList<ProtocolExchangeReport.Receipt>();
        var wires = new ArrayList<ActorWireReport.Response>();
        var groupsOf = new HashMap<String, String>();
        for (var actor : plan.actors()) groupsOf.put(actor.id(), actor.group());
        var offsets = new ArrayList<PartitionedOffsetReport.Receipt>();
        var lookups = new ArrayList<CoordinatorDiscoveryReport.Lookup>();
        var inits = new ArrayList<CoordinatorDiscoveryReport.Init>();
        var bindings = new ArrayList<CoordinatorDiscoveryReport.GroupBinding>();
        var batches = new ArrayList<BatchOffsetFetchReport.Receipt>();
        var consumer = new ArrayList<NativeConsumerReport.Receipt>();
        var outcomes = new ArrayList<ProducerOutcomeReport.Receipt>();
        var identities = new ArrayList<NativeProducerIdentityReport.Observation>();
        var windows = new ArrayList<NamedLogReadReport.Read>();
        for (var report : reports) {
            if (report instanceof NamedLogReadReport n) { windows.addAll(n.reads()); continue; }
            if (report instanceof ProducerOutcomeReport p) { outcomes.addAll(p.receipts()); continue; }
            if (report instanceof NativeProducerIdentityReport n) { identities.addAll(n.observations()); continue; }
            if (report instanceof NativeConsumerReport n) { consumer.addAll(n.receipts()); continue; }
            if (report instanceof CoordinatorDiscoveryReport c) { lookups.addAll(c.lookups()); inits.addAll(c.inits()); bindings.addAll(c.groupBindings()); continue; }
            if (report instanceof BatchOffsetFetchReport b) { batches.addAll(b.receipts()); continue; }
            if (report instanceof PartitionedOffsetReport p) { offsets.addAll(p.receipts()); continue; }
            if (report instanceof ActorWireReport w) wires.addAll(w.responses());
            else if (report instanceof ProtocolExchangeReport x) exchanges.addAll(x.receipts());
            else if (report instanceof ClientOperationReport o) operations.addAll(o.receipts());
            else if (report instanceof ControlLaneReport c) control.addAll(c.receipts());
            else if (report instanceof ActorReadReport r) reads.addAll(r.reads());
            else throw new IllegalArgumentException("a report of a family that cannot be admitted one action at a time: " + report.getClass().getSimpleName());
        }
        for (var receipt : control) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("a control receipt for '" + receipt.action() + "', which is not yet reached");
        for (var read : reads) if (!actions.containsKey(read.action())) throw new IllegalArgumentException("a read receipt for '" + read.action() + "', which is not yet reached");
        for (var receipt : operations) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("an operation receipt for '" + receipt.action() + "', which is not yet reached");
        for (var receipt : consumer) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("a native consumer receipt for '" + receipt.action() + "', which is not yet reached");
        var resolved = ControlLaneAdmission.validate(plan.topic(), inputs, actions, control, false);
        for (var receipt : outcomes) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("a producer outcome receipt for '" + receipt.action() + "', which is not yet reached");
        NamedLogReadAdmission.validate(plan.topic(), actions, windows);
        for (var observation : identities) if (!actions.containsKey(observation.action())) throw new IllegalArgumentException("a producer identity for '" + observation.action() + "', which is not yet reached");
        ProducerOutcomeAdmission.validate(plan.topic(), actions, outcomes.isEmpty() ? Optional.empty() : Optional.of(new ProducerOutcomeReport(outcomes)), identities, resolved);
        NativeConsumerAdmission.validate(actions, consumer.isEmpty() ? Optional.empty() : Optional.of(new NativeConsumerReport(consumer, Map.of())), false);
        ActorReadAdmission.validate(plan.topic(), actions, reads);
        ClientOperationAdmission.validate(plan.topic(), actions, control, operations);
        for (var receipt : exchanges) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("a protocol receipt for '" + receipt.action() + "', which is not yet reached");
        for (var response : wires) if (!actions.containsKey(response.action())) throw new IllegalArgumentException("a wire response for '" + response.action() + "', which is not yet reached");
        ActorWireAdmission.validate(actions, wires);
        for (var receipt : offsets) if (!actions.containsKey(receipt.action())) throw new IllegalArgumentException("a partitioned offset receipt for '" + receipt.action() + "', which is not yet reached");
        ActorReceiptFamilies.partitionedOffsets(actions, offsets);
        for (var l : lookups) if (!actions.containsKey(l.action())) throw new IllegalArgumentException("a coordinator lookup receipt for '" + l.action() + "', which is not yet reached");
        for (var i : inits) if (!actions.containsKey(i.action())) throw new IllegalArgumentException("a coordinator Init receipt for '" + i.action() + "', which is not yet reached");
        for (var g : bindings) if (!actions.containsKey(g.action())) throw new IllegalArgumentException("a group binding receipt for '" + g.action() + "', which is not yet reached");
        for (var b : batches) if (!actions.containsKey(b.action())) throw new IllegalArgumentException("a batched offset receipt for '" + b.action() + "', which is not yet reached");
        ActorReceiptFamilies.coordinator(actions, lookups, inits);
        ActorReceiptFamilies.groupBindings(actions, groupsOf, lookups, bindings);
        ActorReceiptFamilies.batchOffsets(actions, batches);
        ProtocolExchangeAdmission.validate(actions, exchanges.isEmpty() ? Optional.empty() : Optional.of(new ProtocolExchangeReport(exchanges)));
        boolean has = exchanges.stream().anyMatch(r -> r.action().equals(action)) || control.stream().anyMatch(r -> r.action().equals(action)) || reads.stream().anyMatch(r -> r.action().equals(action))
                || operations.stream().anyMatch(r -> r.action().equals(action)) || wires.stream().anyMatch(r -> r.action().equals(action)) || offsets.stream().anyMatch(r -> r.action().equals(action))
                || lookups.stream().anyMatch(r -> r.action().equals(action)) || inits.stream().anyMatch(r -> r.action().equals(action))
                || bindings.stream().anyMatch(r -> r.action().equals(action)) || batches.stream().anyMatch(r -> r.action().equals(action))
                || consumer.stream().anyMatch(r -> r.action().equals(action)) || current.action() instanceof ReadValuesWindow w && windows.stream().anyMatch(r -> r.witness().equals(w.logWitness())) || outcomes.stream().anyMatch(r -> r.action().equals(action)) || identities.stream().anyMatch(r -> r.action().equals(action));
        if (receiptRequired(current.action()) && !has) throw new IllegalArgumentException("missing receipt for action '" + action + "'");
        if (!receiptRequired(current.action()) && has) throw new IllegalArgumentException("action '" + action + "' has no receipt family, yet a receipt was reported for it");
    }

    public static boolean supportsJava(ActorWorkload plan) {
        return plan.operations().stream().allMatch(a -> a instanceof Open || a instanceof Close || a instanceof Checkpoint || a instanceof WireConnect
                || a instanceof ScopedTopicExchange || a instanceof ProtocolProbePair || a instanceof ShareCoordinatorLookup
                || a instanceof ControllerExchange || a instanceof WireAcksProduce || a instanceof WireBatchProduce || additional(a));
    }
    private static void add(Map<ActionId,Object> receipts, ActionId action, Object receipt) {
        if (receipts.putIfAbsent(action, receipt)!=null) throw new IllegalArgumentException("duplicate action receipt");
    }
    public static void validateJava(ActorWorkload plan, Completion completion) {
        if (!supportsJava(plan)) throw new IllegalArgumentException("Java typed receipt vocabulary does not cover this plan");
        validateEnvelope(plan.ids(), plan.actors().stream().map(Actor::id).toList(), completion.completedActions(), completion.actors());
        validateAdditional(plan,completion);
        var receipts = new HashMap<ActionId,Object>();
        for (var report : completion.reports()) {
            if (report instanceof ScopedTopicReport s) s.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (report instanceof ProtocolProbeReport p) p.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (report instanceof ShareCoordinatorReport s) s.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (report instanceof ControllerExchangeReport c) c.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (report instanceof WireAcksReport w) w.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (report instanceof BatchProduceReport b) b.receipts().forEach(x -> add(receipts,x.action(),x));
            else if (!additionalReport(report)) throw new IllegalArgumentException("foreign report type");
        }
        for (var planned : plan.actions()) {
            var action = planned.action(); var receipt = receipts.remove(planned.id());
            if (action instanceof ScopedTopicExchange s && receipt instanceof ScopedTopicReport.Receipt x) validateScoped(s,x);
            else if (action instanceof ProtocolProbePair p && receipt instanceof ProtocolProbeReport.Receipt x) validateProbe(p,x);
            else if (action instanceof ShareCoordinatorLookup s && receipt instanceof ShareCoordinatorReport.Receipt x) validateShare(s.actor(),s.key(),x);
            else if (action instanceof ControllerExchange c && receipt instanceof ControllerExchangeReport.Receipt x) validateController(c.actor(),c.create(),c.broker(),c.topicPrefix(),c.attempts(),x);
            else if (action instanceof WireAcksProduce w && receipt instanceof WireAcksReport.Receipt x) validateAcks(w.actor(),x);
            else if (action instanceof WireBatchProduce b && receipt instanceof BatchProduceReport.Receipt x) validateBatchProduce(b.actor(),b.entities(),x);
            else if ((action instanceof Open || action instanceof Close || action instanceof Checkpoint || action instanceof WireConnect || additional(action)) && receipt==null) { /* completion only */ }
            else throw new IllegalArgumentException("missing or foreign receipt for action '"+planned.id()+"'");
        }
        if (!receipts.isEmpty()) throw new IllegalArgumentException("foreign action receipt");
    }
}
