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
    private static <T extends WorkloadObservations,R> List<R> values(List<WorkloadObservations> reports,Class<T> type,java.util.function.Function<T,List<R>> projection) {
        return reports.stream().filter(type::isInstance).map(type::cast).findFirst().map(projection).orElse(List.of());
    }
    private static <T extends WorkloadObservations> Optional<T> first(List<WorkloadObservations> reports,Class<T> type) {
        return reports.stream().filter(type::isInstance).map(type::cast).findFirst();
    }
    /**
     * Every rule that governs the receipts of the actions of a plan, which is what a whole completion and a prefix of the plan are both held to: with
     * {@code complete} false the actions are only a prefix of a plan whose receipts are reported one action at a time, so what only the end of the plan can
     * settle (a poll window still open, sends still queued, a pipeline not yet drained, a request whose await is yet to come) is not yet judged.
     */
    private static void validateReceipts(ActorWorkload plan,List<PlannedAction> planned,List<WorkloadObservations> reports,boolean complete) {
        var actions=ActorReceiptFamilies.index(planned);
        TopicIdFetchAdmission.validate(plan.topic(),actions,values(reports,TopicIdFetchReport.class,TopicIdFetchReport::receipts),values(reports,ProtocolExchangeReport.class,ProtocolExchangeReport::receipts).stream().filter(ProtocolExchangeReport.Metadata.class::isInstance).map(ProtocolExchangeReport.Metadata.class::cast).toList());
        var inputs=new HashMap<String,String>();for(var actor:plan.actors())inputs.put(actor.id(),actor.inputTopic());
        var control=values(reports,ControlLaneReport.class,ControlLaneReport::receipts);
        var resolved=ControlLaneAdmission.validate(plan.topic(),inputs,actions,control,complete);
        ClientOperationAdmission.validate(plan.topic(),actions,control,values(reports,ClientOperationReport.class,ClientOperationReport::receipts));
        ProducerOutcomeAdmission.validate(plan.topic(),actions,first(reports,ProducerOutcomeReport.class),values(reports,NativeProducerIdentityReport.class,NativeProducerIdentityReport::observations),resolved);
        ProtocolExchangeAdmission.validate(actions,first(reports,ProtocolExchangeReport.class),complete);
        NativeConsumerAdmission.validate(actions,first(reports,NativeConsumerReport.class),complete);
        ActorReceiptFamilies.batchOffsets(actions,values(reports,BatchOffsetFetchReport.class,BatchOffsetFetchReport::receipts));
        ActorReceiptFamilies.partitionedOffsets(actions,values(reports,PartitionedOffsetReport.class,PartitionedOffsetReport::receipts));
        ActorReceiptFamilies.offsetDeparture(actions,values(reports,OffsetDepartureReport.class,OffsetDepartureReport::receipts));
        ActorReceiptFamilies.overlappingInit(actions,values(reports,OverlappingInitReport.class,OverlappingInitReport::inits),values(reports,OverlappingInitReport.class,OverlappingInitReport::probes));
        ActorReceiptFamilies.keyed(actions,values(reports,KeyedBatchReport.class,KeyedBatchReport::receipts));
        var lookups=values(reports,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::lookups);
        ActorReceiptFamilies.coordinator(actions,lookups,values(reports,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::inits));
        var groups=new HashMap<String,String>();for(var actor:plan.actors())groups.put(actor.id(),actor.group());
        ActorReceiptFamilies.groupBindings(actions,groups,lookups,values(reports,CoordinatorDiscoveryReport.class,CoordinatorDiscoveryReport::groupBindings));
        ActorReceiptFamilies.external(actions,values(reports,ExternalNativeReport.class,ExternalNativeReport::receipts),values(reports,ApiVersionReport.class,ApiVersionReport::probes));
        ActorReceiptFamilies.leaderEpoch(actions,values(reports,LeaderEpochReport.class,LeaderEpochReport::captures),values(reports,LeaderEpochReport.class,LeaderEpochReport::queries));
        ActorReceiptFamilies.outstanding(actions,values(reports,OutstandingRequestReport.class,OutstandingRequestReport::members),values(reports,OutstandingRequestReport.class,OutstandingRequestReport::raw),complete);
        ActorReceiptFamilies.transactionResolution(actions,values(reports,TransactionResolutionReport.class,TransactionResolutionReport::resolutions),values(reports,TransactionResolutionReport.class,TransactionResolutionReport::recoveries),complete);
        NamedLogReadAdmission.validate(plan.topic(),actions,values(reports,NamedLogReadReport.class,NamedLogReadReport::reads));
        ActorReadAdmission.validate(plan.topic(),actions,values(reports,ActorReadReport.class,ActorReadReport::reads));
        ActorWireAdmission.validate(actions,values(reports,ActorWireReport.class,ActorWireReport::responses));
        // The families whose receipt is checked against the one request alone.
        var receipts=new HashMap<ActionId,Object>();
        for(var report:reports) {
            if(report instanceof ScopedTopicReport s) s.receipts().forEach(x->add(receipts,x.action(),x));
            else if(report instanceof ProtocolProbeReport p) p.receipts().forEach(x->add(receipts,x.action(),x));
            else if(report instanceof ShareCoordinatorReport s) s.receipts().forEach(x->add(receipts,x.action(),x));
            else if(report instanceof ControllerExchangeReport c) c.receipts().forEach(x->add(receipts,x.action(),x));
            else if(report instanceof WireAcksReport w) w.receipts().forEach(x->add(receipts,x.action(),x));
            else if(report instanceof BatchProduceReport b) b.receipts().forEach(x->add(receipts,x.action(),x));
            else if(!additionalReport(report)) throw new IllegalArgumentException("foreign report type");
        }
        for(var entry:planned) {
            var action=entry.action(); var receipt=receipts.remove(entry.id());
            if(action instanceof ScopedTopicExchange s && receipt instanceof ScopedTopicReport.Receipt x) validateScoped(s,x);
            else if(action instanceof ProtocolProbePair p && receipt instanceof ProtocolProbeReport.Receipt x) validateProbe(p,x);
            else if(action instanceof ShareCoordinatorLookup s && receipt instanceof ShareCoordinatorReport.Receipt x) validateShare(s.actor(),s.key(),x);
            else if(action instanceof ControllerExchange c && receipt instanceof ControllerExchangeReport.Receipt x) validateController(c.actor(),c.create(),c.broker(),c.topicPrefix(),c.attempts(),x);
            else if(action instanceof WireAcksProduce w && receipt instanceof WireAcksReport.Receipt x) validateAcks(w.actor(),x);
            else if(action instanceof WireBatchProduce b && receipt instanceof BatchProduceReport.Receipt x) validateBatchProduce(b.actor(),b.entities(),x);
            else if((action instanceof Open || action instanceof Close || action instanceof Checkpoint || action instanceof WireConnect || additional(action)) && receipt==null) { /* completion only */ }
            else throw new IllegalArgumentException("missing or foreign receipt for action '"+entry.id()+"'");
        }
        if(!receipts.isEmpty()) throw new IllegalArgumentException("foreign action receipt");
        // Reject an empty report that otherwise has no action to bind it to.
        for(var report:reports) {
            if(report instanceof OverlappingInitReport r && r.inits().isEmpty() && r.probes().isEmpty()
                    || report instanceof CoordinatorDiscoveryReport c && c.lookups().isEmpty() && c.inits().isEmpty() && c.groupBindings().isEmpty()
                    || report instanceof NativeProducerIdentityReport n && n.observations().isEmpty())
                throw new IllegalArgumentException("empty typed report");
        }
    }

    /**
     * Whether a binding is handed this kind of action and its receipt is admitted the moment it is reported ({@link #admit}): every kind but the checkpoint and the bare
     * wait, which are the engine's. Each kind has its place in the plan's reporting: it is performed and needs nothing more, reports a receipt at its own invocation, reports
     * none because a later action does ({@link #receiptSubject}: the await of an outstanding request, the settlement of a native resolution), or is that later action. A family is
     * admitted only when every rule that governs its receipt is enforceable on a prefix of the plan, and none is held back for the whole completion.
     */
    public static boolean admitsIncrementally(Action a) {
        return !(a instanceof Checkpoint) && !ElapsedIntervals.enginePerformed(a);
    }

    /** A values window that is compared with an independent witness of the log (named by the request); its receipt is the values the client read, keyed by that witness. */
    private static boolean loggedWindow(Action a) {
        return a instanceof ReadValuesWindow w && !w.logWitness().isEmpty();
    }

    /** The native consumer's polls and commits, and the control-lane observations of a group member, whose receipts can be admitted on a prefix of the plan. */
    private static boolean incrementalConsumer(Action a) {
        return a instanceof PollRecords || a instanceof PollNative || a instanceof PollTopicRecords || a instanceof CommitConsumed || a instanceof CommitRecord || a instanceof NativeListOffset
                || a instanceof AwaitAssignment || a instanceof BindPartition || a instanceof AwaitValues || a instanceof CheckRevocations || a instanceof ProcessOne || a instanceof FinalizedFeature
                // the receipt of a consumer's errors: every one extends the one before it, and the definition's statement judges what it holds
                || a instanceof CheckConsumerErrors
                // the windows of a poll (a window joined after its own start), the readiness of a first Fetch, the reset of an abandoned poll and the discovery of a native client: each
                // receipt is checked against its own request and, for a window, against the start before it, which a prefix of the plan carries
                || a instanceof JoinPollWindow || a instanceof AwaitDirectFetch || a instanceof ResetAbandonablePoll || a instanceof AwaitDiscovery;
    }

    /** Whether the action reports a receipt at its own invocation (a start whose request is outstanding, and a resolution a settlement completes, do not: {@link #receiptSubject}). */
    private static boolean ownReceipt(Action a) {
        return a instanceof AwaitAcks || incrementalConsumer(a) || ActorReadAdmission.supports(a) || a instanceof NoAcks || a instanceof Readback || a instanceof WireMetadata || ClientOperationAdmission.supports(a)
                || ActorWireAdmission.supports(a) || a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch
                || a instanceof LookupCoordinator || a instanceof InitAtCoordinator || a instanceof BindGroupCoordinator || a instanceof BatchOffsetFetch || ProducerOutcomeAdmission.supports(a) || loggedWindow(a)
                || ProtocolExchangeAdmission.supports(a) || TopicIdFetchAdmission.typed(a)
                || a instanceof AwaitTransactionInit || a instanceof ProbeSupersededTransaction || a instanceof OffsetRequest o && o.mode() != OffsetMode.START_COMMIT || a instanceof ProduceKeyed || a instanceof PollProduced
                || a instanceof ExternalOpen || a instanceof ExternalSend || a instanceof ExternalFinish || a instanceof ProbeApiVersions || a instanceof CaptureLeaderEpoch || a instanceof EpochEndOffset
                || a instanceof ControllerExchange || a instanceof ProtocolProbePair || a instanceof ScopedTopicExchange || a instanceof ShareCoordinatorLookup || a instanceof WireAcksProduce || a instanceof WireBatchProduce
                || a instanceof RecoverTransaction || a instanceof MemberRequest m && !m.outstanding() || a instanceof ResolveTransaction r && r.abortMillis() == 0;
    }

    /**
     * The action whose receipt the invocation of {@code action} reports, or empty when it reports none. Most actions report their own; the receipt of an outstanding request
     * is known only when its await joins it, so the await reports the start's, and the receipt of a native resolution (its commit and the abort a settlement may attempt) is
     * reported by the settlement that completes it. The start and the resolution report nothing where they stand: a binding is never told which action follows.
     */
    public static Optional<ActionId> receiptSubject(ActionId id, Action action) {
        if (action instanceof AwaitMemberRequest w) return Optional.of(w.start().id());
        if (action instanceof AwaitRawProduce w) return Optional.of(w.start().id());
        if (action instanceof SettleTransaction s) return Optional.of(s.prior().id());
        return ownReceipt(action) ? Optional.of(id) : Optional.empty();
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
            throw new IllegalArgumentException("the action '" + action + "' (" + current.action().getClass().getSimpleName() + ") is the engine's and is never reported");
        var merged = ReportedReceipts.merge(reports);
        var reached = new HashSet<ActionId>();
        for (var planned : prefix) reached.add(planned.id());
        var named = new HashSet<ActionId>();
        for (var report : merged)
            for (var id : ReportedReceipts.actions(report)) {
                if (!reached.contains(id)) throw new IllegalArgumentException("a receipt for '" + id + "', which is not yet reached");
                named.add(id);
            }
        validateReceipts(plan, prefix, merged, false);
        var subject = receiptSubject(action, current.action());
        boolean has = subject.map(named::contains).orElse(false)
                || current.action() instanceof ReadValuesWindow w && !w.logWitness().isEmpty() && values(merged, NamedLogReadReport.class, NamedLogReadReport::reads).stream().anyMatch(r -> r.witness().equals(w.logWitness()));
        if (subject.isPresent() && !has) throw new IllegalArgumentException("missing receipt for action '" + action + "'" + (subject.get().equals(action) ? "" : " (the receipt of '" + subject.get() + "')"));
        if (named.contains(action) && !subject.equals(Optional.of(action)))
            throw new IllegalArgumentException("action '" + action + "' has no receipt to report where it stands, yet a receipt was reported for it");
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
        validateReceipts(plan, plan.actions(), completion.reports(), true);
    }
}
