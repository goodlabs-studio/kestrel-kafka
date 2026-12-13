// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * A remote consumer's registered operations, seen by the one engine as the one {@link OperationBinding} contract (consolidation design 8.9): the
 * host adapter that makes a binding of another process indistinguishable, to the engine, from a binding in the same JVM. {@code execute} sends one
 * {@code Invoke} with the inputs of the action and returns once the host's receipt contract has admitted what the consumer reported; {@code
 * intervene} sends {@code Intervene}; {@code close} releases the consumer. The engine, its admission, its cleanup order and its judging are shared;
 * nothing here walks a recipe, and what the consumer is told is only the inputs (the requests of the plan), never an expectation.
 */
final class RemoteOperationBinding implements OperationBinding {

    private final BoundSession session;
    private final ActorWorkload plan;
    private final OperationBinding declared;

    RemoteOperationBinding(BoundSession session, ActorWorkload plan) {
        this.session = session;
        this.plan = plan;
        this.declared = session.declaration().declared();
    }

    @Override public ClientProfile clientProfile() { return declared.clientProfile(); }

    @Override public Capabilities capabilities() { return declared.capabilities(); }

    @Override public Optional<String> unsupported(OperationRequest request, ExecutionTarget target) { return declared.unsupported(request, target); }

    @Override public Session open(ActorWorkload actors, BootstrapEndpoints endpoints, BindingContext context) throws Exception {
        var open = RemoteProto.BindingOpen.newBuilder().addAllBootstrapServers(List.of(endpoints.asBootstrapServers().split(",")))
                .setClientIdPrefix("kestrel-" + context.runId()).setTopic(actors.topic())
                .addAllActors(actors.actors().stream().map(a -> RemoteProto.BindingActor.newBuilder().setId(a.id()).setGroup(a.group()).setTransactionalId(a.transactionalId())
                        .setInputTopic(a.inputTopic()).setInstanceId(a.instanceId()).setCooperative(a.cooperative())
                        .setRole(RemoteProto.WorkloadActorRole.valueOf("WORKLOAD_ACTOR_ROLE_" + a.role().name())).build()).toList());
        // The controller endpoint of the target, only to a consumer that declared it for a plan that needs it (the engine decides: it hands none otherwise)
        context.controllerEndpoints().ifPresent(controller -> open.addAllControllerBootstrapServers(List.of(controller.asBootstrapServers().split(","))));
        try {
            var resolved = call(new BindingMachine.In.OpenCommand(context.runId() + "/open", open.build(), session.limits().openMillis()));
            if (!(resolved instanceof BindingMachine.Resolved.Opened)) throw unexpected(resolved);
        } catch (Throwable notOpened) {
            // The consumer may have opened clients the host never heard of: no session exists to close, so the consumer is released here, within its bound.
            try { release(); } catch (RuntimeException unreleased) { notOpened.addSuppressed(unreleased); }
            throw notOpened;
        }
        return new Performed();
    }

    /** The engine's one command, awaited on the engine's own thread; an interrupt is the run being cancelled or out of time, and the session is told which. */
    private BindingMachine.Resolved call(BindingMachine.In command) throws Exception {
        return EngineWait.await(session.lane().command(command),
                () -> session.lane().submit(session.cancelRequested() ? new BindingMachine.In.CancelRequested() : new BindingMachine.In.RunDeadline()),
                session.limits().cleanupMillis());
    }

    /**
     * Releases the consumer: {@code Finish} after a run that went well, {@code Cancel} after one that did not, and the consumer's own confirmation is
     * awaited within the cleanup bound. An interrupt does not shorten it (a cancelled run still releases what it holds), and it is done for a run whose
     * clients were being opened as much as for one whose session opened: the consumer may hold either.
     */
    private void release() {
        boolean interrupted = false;
        try {
            CompletableFuture<BindingMachine.Resolved> future = session.lane().command(new BindingMachine.In.FinishCommand());
            while (true) {
                try {
                    var resolved = future.get();
                    if (resolved instanceof BindingMachine.Resolved.Closed closed && !closed.released() && failedOrIncomplete())
                        throw new IllegalStateException("the binding did not confirm that it released its clients: " + detail());
                    return;
                } catch (InterruptedException again) {
                    interrupted = true;
                } catch (ExecutionException failed) {
                    throw new IllegalStateException("the binding session failed during cleanup", failed.getCause());
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private boolean failedOrIncomplete() {
        var ending = session.lane().machine().ending();
        return ending == null || ending.kind() == BindingMachine.EndKind.INFRASTRUCTURE;
    }

    private String detail() {
        var ending = session.lane().machine().ending();
        return ending == null ? "no confirmation within the cleanup bound" : ending.detail();
    }

    private static IllegalStateException unexpected(BindingMachine.Resolved resolved) {
        return new IllegalStateException("the binding session answered with " + resolved.getClass().getSimpleName() + ", which is not what was asked");
    }

    /** The wire form of an action as the performer is handed it: the request, which holds no expectation of its answer (#525, S21), in the plan's own encoding. */
    static RemoteProto.ActorAction request(ActionId id, ActorWorkload.Action inputs, ActionRefs.Form form) {
        return ActorWorkloadCodec.action(new PlannedAction(id, inputs), form);
    }

    private final class Performed implements Session {
        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            // The action as the plan states it, in the plan's own id form, with its inputs only.
            var form = ActionRefs.formOf(plan.actions());
            var invoke = RemoteProto.BindingInvoke.newBuilder().setAction(ActionRefs.encode(id, form))
                    .setRequest(request(id, inputs, form)).build();
            var resolved = call(new BindingMachine.In.InvokeCommand(session.runId() + "/" + id.value(), invoke, session.invocationBoundMillis()));
            if (!(resolved instanceof BindingMachine.Resolved.Receipt)) throw unexpected(resolved);
        }

        @Override public InterventionReceipt intervene(InterventionContext context) throws Exception {
            var wire = RemoteProto.InterventionBinding.newBuilder().setCheckpoint(context.choice().checkpoint())
                    .setMode(context.choice().mode() == studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Mode.EXTERNAL
                            ? RemoteProto.InterventionMode.INTERVENTION_MODE_EXTERNAL : RemoteProto.InterventionMode.INTERVENTION_MODE_DIRECT_CONTROL)
                    .setActionId(context.choice().actionId()).build();
            var intervene = RemoteProto.BindingIntervene.newBuilder().setCheckpoint(context.checkpoint()).setChoice(wire).setRunId(context.runId()).build();
            long bound = Math.max(1, Math.min(session.invocationBoundMillis(), context.bound().toMillis()));
            var resolved = call(new BindingMachine.In.IntervenCommand(context.runId() + "/intervention/" + context.checkpoint(), intervene, bound));
            if (!(resolved instanceof BindingMachine.Resolved.Intervened done)) throw unexpected(resolved);
            var receipt = (RemoteProto.InterventionReceipt) done.receipt();
            if (receipt == null || !receipt.hasBinding()) return null; // no receipt: the engine ends the run Invalid
            try {
                return new InterventionReceipt(ActorReports.intervention(receipt.getBinding()));
            } catch (IllegalArgumentException malformed) {
                return null;
            }
        }

        @Override public List<WorkloadObservations> reports() { return session.reports(); }

        /**
         * Releases the consumer: {@code Finish} after a run that went well, {@code Cancel} after one that did not, and the consumer's own
         * confirmation is awaited within the cleanup bound. An interrupt does not shorten it (a cancelled run still releases what it holds).
         */
        @Override public void close() { release(); }
    }
}
