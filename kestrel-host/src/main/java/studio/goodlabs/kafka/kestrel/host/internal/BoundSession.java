// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.host.BindingLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * One bound run's binding session as the host holds it: the {@link BindingLane} that serializes everything that happens to it, the streams the
 * consumer opens and reopens, the one receipt contract that admits what it reports, and the receipts admitted so far. The run's engine thread
 * drives it through {@link RemoteOperationBinding}; the consumer's streams reach it through {@link #observer}.
 */
final class BoundSession {

    private static final int MAX_RECEIPT_BYTES = ActorReports.MAX_REPORT_BYTES;

    private final String runId;
    private final ActorWorkload plan;
    private final RemoteProto.ActorWorkload wirePlan;
    private final BindingDeclarations.Decoded declaration;
    private final BindingLimits limits;
    private final long deadlineMillis;
    private final Streams streams;
    private final BindingLane lane;
    private final Supplier<RemoteProto.Run> snapshot;
    /** Receipts admitted so far, in the order the plan's actions were performed. Written on the lane, read after the last action. */
    private final Object receiptsLock = new Object();
    private final List<ControlLaneReport.Receipt> control = new ArrayList<>();
    private final List<ActorReadReport.Read> reads = new ArrayList<>();
    private final List<ClientOperationReport.Receipt> operations = new ArrayList<>();
    private final List<ProtocolExchangeReport.Receipt> exchanges = new ArrayList<>();
    private final List<ActorWireReport.Response> wires = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport.Receipt> offsets = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.Lookup> lookups = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.Init> inits = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.GroupBinding> bindings = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport.Receipt> batches = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.Receipt> consumer = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport.Read> windows = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.Receipt> outcomes = new ArrayList<>();
    private final List<studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport.Observation> identities = new ArrayList<>();
    private volatile boolean cancelRequested;
    private volatile long startedMillis;

    BoundSession(String runId, ActorWorkload plan, RemoteProto.ActorWorkload wirePlan, BindingDeclarations.Decoded declaration, BindingLimits limits,
            long deadlineMillis, Consumer<BindingMachine.Ev> events, Supplier<RemoteProto.Run> snapshot) {
        this.runId = runId;
        this.plan = plan;
        this.wirePlan = wirePlan;
        this.declaration = declaration;
        this.limits = limits;
        this.deadlineMillis = deadlineMillis;
        this.snapshot = snapshot;
        this.streams = new Streams();
        var bounds = new BindingMachine.Bounds(limits.attachMillis(), limits.reattachMillis(), limits.heartbeatMillis(), limits.missBudget(),
                limits.openMillis(), limits.cleanupMillis());
        this.lane = new BindingLane(new BindingMachine(bounds, this::admit, declaration.digest()), streams, limits.timers(), events);
        this.startedMillis = limits.timers().nowMillis();
    }

    String runId() { return runId; }
    BindingDeclarations.Decoded declaration() { return declaration; }
    BindingLane lane() { return lane; }
    BindingLimits limits() { return limits; }
    ActorWorkload plan() { return plan; }

    /** The engine begins: from now the run's deadline is measured. */
    void started() { startedMillis = limits.timers().nowMillis(); }

    /** What is left of the run's own deadline, never less than 1 ms: the bound an invocation is given beside the host's per-action bound. */
    long invocationBoundMillis() {
        long left = deadlineMillis - (limits.timers().nowMillis() - startedMillis);
        return Math.max(1, Math.min(limits.actionMillis(), left));
    }

    /** Marks the run as cancelled before its engine thread is interrupted, so the interrupt is read as the cancel it is and never as a deadline. */
    void markCancelled() { cancelRequested = true; }

    boolean cancelRequested() { return cancelRequested; }

    // ---- what the consumer reported ---------------------------------------------------------------------------------------------

    /** The one receipt contract of an invocation (the lane calls it for a receipt of the wire and for a resumed one). Null when admitted. */
    private String admit(String subject, Object body) {
        final ActionId id;
        try {
            var prefix = runId + "/";
            if (!subject.startsWith(prefix)) return "a receipt for '" + subject + "', which is no invocation of this run";
            id = ActionId.parse(subject.substring(prefix.length()));
        } catch (IllegalArgumentException malformed) {
            return "a receipt for '" + subject + "', which names no action";
        }
        var receipt = (RemoteProto.BindingReceipt) body;
        if (receipt.getBodyCase() == RemoteProto.BindingReceipt.BodyCase.BODY_NOT_SET) return "a receipt for '" + subject + "' states nothing: say what was observed, or that the action was performed";
        var fragment = receipt.getBodyCase() == RemoteProto.BindingReceipt.BodyCase.REPORT ? receipt.getReport() : RemoteProto.ActorCompletionReport.getDefaultInstance();
        synchronized (receiptsLock) {
            try {
                if (fragment.getSerializedSize() > MAX_RECEIPT_BYTES || !fragment.getUnknownFields().asMap().isEmpty())
                    return "the receipt is over its bound or carries fields this host does not know";
                ActionRefs.requireForm(fragment, ActionRefs.formOf(wirePlan));
                // A receipt answers its own action and nothing else: the families that can be admitted one action at a time are the observations of the control
                // lane (acknowledgments, quiet intervals, a member's assignment, values and revocations), the reads, the polls and commits of a native consumer,
                // the receipts of the operations that send records and the answers of the exact requests.
                if (fragment.getCompletedCount() > 0 || fragment.getCoordinatorsCount() > 0 || !onlyExactMetadata(fragment))
                    return "a receipt carries only the typed receipt of its own action; a completion is the host's to assemble";
                var newControl = ControlLaneReports.domain(fragment).map(ControlLaneReport::receipts).orElse(List.of());
                var newReads = ActorReadReports.domain(wirePlan, fragment).map(ActorReadReport::reads).orElse(List.of());
                var newOperations = ClientOperationReports.decode(fragment).map(ClientOperationReport::receipts).orElse(List.of());
                var newExchanges = ProtocolExchangeReports.domain(wirePlan, fragment).map(ProtocolExchangeReport::receipts).orElse(List.of());
                var newConsumer = NativeConsumerReports.domain(fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport::receipts).orElse(List.of());
                for (var r : newConsumer) if (!r.action().equals(id)) return "a native consumer receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var newOffsets = PartitionedOffsetReports.domain(fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport::receipts).orElse(List.of());
                for (var r : newOffsets) if (!r.action().equals(id)) return "a partitioned offset receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var newCoordinators = CoordinatorReports.domain(fragment).orElse(null);
                if (newCoordinators != null) {
                    for (var r : newCoordinators.lookups()) if (!r.action().equals(id)) return "a coordinator lookup receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                    for (var r : newCoordinators.inits()) if (!r.action().equals(id)) return "a coordinator Init receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                    for (var r : newCoordinators.groupBindings()) if (!r.action().equals(id)) return "a group binding receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                }
                var newWindows = NamedLogReadReports.decode(wirePlan, fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport::reads).orElse(List.of());
                var invoked = plan.actions().stream().filter(p -> p.id().equals(id)).findFirst().map(studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction::action).orElse(null);
                for (var r : newWindows)
                    if (!(invoked instanceof studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ReadValuesWindow w && w.logWitness().equals(r.witness())))
                        return "a window read for '" + r.witness() + "' was reported as the receipt of '" + id + "'";
                var newOutcomes = ProducerOutcomeReports.domain(fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport::receipts).orElse(List.of());
                for (var r : newOutcomes) if (!r.action().equals(id)) return "a producer outcome receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var newIdentities = ProducerOutcomeReports.identities(fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport::observations).orElse(List.of());
                for (var r : newIdentities) if (!r.action().equals(id)) return "a producer identity for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var newBatches = BatchOffsetReports.domain(fragment).map(studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport::receipts).orElse(List.of());
                for (var r : newBatches) if (!r.action().equals(id)) return "a batched offset receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var newWires = ActorWireReports.domain(wirePlan, fragment).map(ActorWireReport::responses).orElse(List.of());
                for (var r : newWires) if (!r.action().equals(id)) return "a wire response for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                for (var r : newOperations) if (!r.action().equals(id)) return "an operation receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                for (var r : newExchanges) if (!r.action().equals(id)) return "a protocol receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                for (var r : newControl) if (!r.action().equals(id)) return "a control receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                for (var r : newReads) if (!r.action().equals(id)) return "a read receipt for '" + r.action() + "' was reported as the receipt of '" + id + "'";
                var all = new ArrayList<WorkloadObservations>();
                var allControl = new ArrayList<>(control);
                allControl.addAll(newControl);
                var allReads = new ArrayList<>(reads);
                allReads.addAll(newReads);
                if (!allControl.isEmpty()) all.add(new ControlLaneReport(allControl));
                if (!allReads.isEmpty()) all.add(new ActorReadReport(allReads));
                var allOperations = new ArrayList<>(operations);
                allOperations.addAll(newOperations);
                if (!allOperations.isEmpty()) all.add(new ClientOperationReport(allOperations));
                var allExchanges = new ArrayList<>(exchanges);
                allExchanges.addAll(newExchanges);
                if (!allExchanges.isEmpty()) all.add(new ProtocolExchangeReport(allExchanges));
                var allWires = new ArrayList<>(wires);
                allWires.addAll(newWires);
                if (!allWires.isEmpty()) all.add(new ActorWireReport(allWires));
                var allConsumer = new ArrayList<>(consumer);
                allConsumer.addAll(newConsumer);
                if (!allConsumer.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport(allConsumer, java.util.Map.of()));
                var allOffsets = new ArrayList<>(offsets);
                allOffsets.addAll(newOffsets);
                if (!allOffsets.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(allOffsets));
                var allLookups = new ArrayList<>(lookups);
                var allInits = new ArrayList<>(inits);
                var allBindings = new ArrayList<>(bindings);
                if (newCoordinators != null) { allLookups.addAll(newCoordinators.lookups()); allInits.addAll(newCoordinators.inits()); allBindings.addAll(newCoordinators.groupBindings()); }
                if (!allLookups.isEmpty() || !allInits.isEmpty() || !allBindings.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport(allLookups, allInits, allBindings));
                var allWindows = new ArrayList<>(windows);
                allWindows.addAll(newWindows);
                if (!allWindows.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport(allWindows));
                var allOutcomes = new ArrayList<>(outcomes);
                allOutcomes.addAll(newOutcomes);
                if (!allOutcomes.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport(allOutcomes));
                var allIdentities = new ArrayList<>(identities);
                allIdentities.addAll(newIdentities);
                if (!allIdentities.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport(allIdentities));
                var allBatches = new ArrayList<>(batches);
                allBatches.addAll(newBatches);
                if (!allBatches.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport(allBatches));
                ActorReportContract.admit(plan, id, all);
                control.addAll(newControl);
                consumer.addAll(newConsumer);
                reads.addAll(newReads);
                operations.addAll(newOperations);
                exchanges.addAll(newExchanges);
                wires.addAll(newWires);
                offsets.addAll(newOffsets);
                if (newCoordinators != null) { lookups.addAll(newCoordinators.lookups()); inits.addAll(newCoordinators.inits()); bindings.addAll(newCoordinators.groupBindings()); }
                batches.addAll(newBatches);
                windows.addAll(newWindows);
                outcomes.addAll(newOutcomes);
                identities.addAll(newIdentities);
                return null;
            } catch (IllegalArgumentException | NullPointerException | StatusRuntimeException bad) {
                return "the receipt of '" + id + "' is not admitted: " + bad.getMessage();
            }
        }
    }

    /** Whether the only actor observations a receipt carries are exact Metadata answers: the one protocol family a binding can be handed. */
    private static boolean onlyExactMetadata(RemoteProto.ActorCompletionReport fragment) {
        for (var observation : fragment.getActorsList())
            if (!observation.toBuilder().clearActor().clearWireMetadata().clearNativePolls().clearTopicPolls().clearCompletedCommit().clearCommittedRecords().clearNativeListOffsets().clearPartitionedOffsets().clearCoordinatorLookups().clearCoordinatorInits().clearGroupBindings().clearBatchOffsets().clearProduceAttempts().clearCommitAttempts().clearStagedOffsets().clearStableOffsets().clearNativeProducerIdentities().clearPollWindows().clearFetchStarts().clearResetPolls().clearDiscovery().build().equals(RemoteProto.ActorObservation.getDefaultInstance())) return false;
        return true;
    }

    /** What the consumer reported, as the typed claims of the plan; called once, after the last action, by the engine's thread. */
    List<WorkloadObservations> reports() {
        synchronized (receiptsLock) {
            var all = new ArrayList<WorkloadObservations>();
            if (!control.isEmpty()) all.add(new ControlLaneReport(control));
            if (!reads.isEmpty()) all.add(new ActorReadReport(reads));
            if (!operations.isEmpty()) all.add(new ClientOperationReport(operations));
            if (!exchanges.isEmpty()) all.add(new ProtocolExchangeReport(exchanges));
            if (!wires.isEmpty()) all.add(new ActorWireReport(wires));
            if (!offsets.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(offsets));
            if (!lookups.isEmpty() || !inits.isEmpty() || !bindings.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport(lookups, inits, bindings));
            if (!batches.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport(batches));
            if (!consumer.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport(consumer, java.util.Map.of()));
            if (!windows.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport(windows));
            if (!outcomes.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport(outcomes));
            if (!identities.isEmpty()) all.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport(identities));
            return List.copyOf(all);
        }
    }

    // ---- the consumer's streams ---------------------------------------------------------------------------------------------------

    /** The observer of one stream the consumer opened, after its Attach has been admitted by the host. */
    StreamObserver<RemoteProto.BindingClientMessage> observer(String stream, StreamObserver<RemoteProto.BindingHostMessage> out) {
        streams.register(stream, out);
        return new StreamObserver<>() {
            @Override public void onNext(RemoteProto.BindingClientMessage message) {
                try {
                    lane.submit(inbound(stream, message));
                } catch (StatusRuntimeException refused) {
                    streams.refuseWith(stream, refused);
                    lane.submit(new BindingMachine.In.Dropped(stream, "the consumer sent a message the host refused"));
                }
            }

            @Override public void onError(Throwable lost) {
                streams.forget(stream);
                lane.submit(new BindingMachine.In.Dropped(stream, "the stream failed: " + lost.getClass().getSimpleName()));
            }

            @Override public void onCompleted() {
                streams.complete(stream);
                lane.submit(new BindingMachine.In.Dropped(stream, "the consumer completed its stream"));
            }
        };
    }

    /** Hands the lane the first message of a stream, which is its Attach. */
    void attach(String stream, long epoch, RemoteProto.BindingAttach attach) {
        // A run is terminal for every reader before the run tells its session (the session is told after the run's monitors are released), so an
        // attach that follows what a caller already saw, the run ended, must find the session ended too: told first, on the same ordered lane, never answered
        // as a stale epoch of a session that had merely released.
        if (snapshot.get().getState() == RemoteProto.RunState.RUN_STATE_TERMINAL) lane.submit(new BindingMachine.In.RunEnded());
        lane.submit(new BindingMachine.In.Attach(stream, epoch, attach.getConsumerInstanceId(), attach.getDeclarationDigest()));
    }

    private BindingMachine.In inbound(String stream, RemoteProto.BindingClientMessage m) {
        long epoch = m.getEpoch();
        BindingMachine.Msg msg;
        switch (m.getBodyCase()) {
            case DELIVERY_ACK -> msg = new BindingMachine.Msg.Ack(m.getDeliveryAck().getSubjectId(), m.getDeliveryAck().getDelivery());
            case OPENED -> msg = new BindingMachine.Msg.Opened(m.getOpened().getOpenId());
            case RECEIPT -> msg = new BindingMachine.Msg.Receipt(m.getReceipt().getInvocationId(), m.getReceipt());
            case FAILURE -> msg = new BindingMachine.Msg.Failure(m.getFailure().getInvocationId(), switch (m.getFailure().getKind()) {
                case BINDING_FAILURE_KIND_UNSUPPORTED -> BindingMachine.FailureKind.UNSUPPORTED;
                case BINDING_FAILURE_KIND_UNKNOWN_OUTCOME -> BindingMachine.FailureKind.UNKNOWN_OUTCOME;
                default -> BindingMachine.FailureKind.INTERNAL;
            }, m.getFailure().getDetail());
            case INTERVENTION_RECEIPT -> msg = new BindingMachine.Msg.Intervened(m.getInterventionReceipt());
            case BARRIER -> msg = new BindingMachine.Msg.Barrier(m.getBarrier().getName());
            case PONG -> msg = new BindingMachine.Msg.Pong(m.getPong().getNonce());
            case RESUME -> {
                var r = m.getResume();
                msg = new BindingMachine.Msg.Resume(r.getSubjectId(), switch (r.getState()) {
                    case BINDING_RESUME_STATE_NOT_SEEN -> BindingMachine.ResumeState.NOT_SEEN;
                    case BINDING_RESUME_STATE_RECEIVED_NOT_STARTED -> BindingMachine.ResumeState.RECEIVED_NOT_STARTED;
                    case BINDING_RESUME_STATE_STARTED -> BindingMachine.ResumeState.STARTED;
                    case BINDING_RESUME_STATE_COMPLETED -> BindingMachine.ResumeState.COMPLETED;
                    case BINDING_RESUME_STATE_OPEN_DONE -> BindingMachine.ResumeState.OPEN_DONE;
                    default -> BindingMachine.ResumeState.UNKNOWN;
                }, r.hasReceipt() ? r.getReceipt() : r.hasInterventionReceipt() ? r.getInterventionReceipt() : null);
            }
            case CLOSED -> msg = new BindingMachine.Msg.Closed();
            case DETACH -> msg = new BindingMachine.Msg.Detach();
            case ATTACH -> throw BindingDeclarations.invalid("a session attaches once: Attach is the first message only; reattach on a new stream at a higher epoch");
            default -> throw BindingDeclarations.invalid("exactly one message body is set");
        }
        return new BindingMachine.In.Client(stream, epoch, msg);
    }

    // ---- the lane's transport -----------------------------------------------------------------------------------------------------

    /** The streams of the consumer, by id: what the lane writes to. A write that fails is the drop of that stream. */
    private final class Streams implements BindingLane.Transport {
        private final Map<String, StreamObserver<RemoteProto.BindingHostMessage>> open = new HashMap<>();

        synchronized void register(String stream, StreamObserver<RemoteProto.BindingHostMessage> out) { open.put(stream, out); }

        synchronized void forget(String stream) { open.remove(stream); }

        void complete(String stream) {
            StreamObserver<RemoteProto.BindingHostMessage> out;
            synchronized (this) { out = open.remove(stream); }
            if (out != null) try { out.onCompleted(); } catch (RuntimeException alreadyEnded) { /* the consumer's end is already known */ }
        }

        void refuseWith(String stream, StatusRuntimeException refusal) {
            StreamObserver<RemoteProto.BindingHostMessage> out;
            synchronized (this) { out = open.remove(stream); }
            if (out != null) try { out.onError(refusal); } catch (RuntimeException alreadyEnded) { /* ended */ }
        }

        @Override public void send(String stream, long epoch, BindingMachine.Host message) {
            StreamObserver<RemoteProto.BindingHostMessage> out;
            synchronized (this) { out = open.get(stream); }
            if (out == null) return;
            try {
                out.onNext(wire(epoch, message));
            } catch (RuntimeException failed) {
                forget(stream);
                lane.submit(new BindingMachine.In.Dropped(stream, "the host could not write to the stream: " + failed.getClass().getSimpleName()));
            }
        }

        @Override public void refuse(String stream, BindingMachine.Refusal why, String detail) {
            refuseWith(stream, RemoteErrors.refusal(why == BindingMachine.Refusal.ALREADY_EXISTS ? RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS
                    : why == BindingMachine.Refusal.REPLACED ? RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT
                    : RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, detail));
        }

        @Override public void close(String stream) { complete(stream); }
    }

    private RemoteProto.BindingHostMessage wire(long epoch, BindingMachine.Host message) {
        var out = RemoteProto.BindingHostMessage.newBuilder().setEpoch(epoch);
        if (message instanceof BindingMachine.Host.Attached a) {
            out.setAttached(RemoteProto.BindingAttached.newBuilder().setRun(snapshot.get()).setHeartbeatIntervalMillis((int) a.heartbeatMillis())
                    .setReattachBoundMillis((int) a.reattachMillis()).setResumeExpected(a.resumeExpected()));
        } else if (message instanceof BindingMachine.Host.Open o) {
            out.setOpen(((RemoteProto.BindingOpen) o.endpoints()).toBuilder().setOpenId(o.subject()).setOpenBoundMillis((int) o.boundMillis()).setDelivery(o.delivery()));
        } else if (message instanceof BindingMachine.Host.Invoke i) {
            out.setInvoke(((RemoteProto.BindingInvoke) i.request()).toBuilder().setInvocationId(i.subject()).setDeadlineMillis((int) i.deadlineMillis()).setDelivery(i.delivery()));
        } else if (message instanceof BindingMachine.Host.Intervene i) {
            out.setIntervene(((RemoteProto.BindingIntervene) i.choice()).toBuilder().setInterventionId(i.subject()).setBoundMillis((int) i.boundMillis()).setDelivery(i.delivery()));
        } else if (message instanceof BindingMachine.Host.Ping p) {
            out.setPing(RemoteProto.BindingPing.newBuilder().setNonce(p.nonce()));
        } else if (message instanceof BindingMachine.Host.Cancel c) {
            out.setCancel(RemoteProto.BindingCancel.newBuilder().setSubjectId(c.subject()).setReason(c.reason()));
        } else if (message instanceof BindingMachine.Host.Finish) {
            out.setFinish(RemoteProto.BindingFinish.getDefaultInstance());
        } else if (message instanceof BindingMachine.Host.Fence f) {
            out.setFence(RemoteProto.BindingFence.newBuilder().setCurrentEpoch(f.currentEpoch()));
        }
        return out.build();
    }

    /** Whether this session's declaration names the operation kind; used by tests that walk the vocabulary. */
    boolean declares(String operation) { return declaration.operations().contains(operation); }
}
