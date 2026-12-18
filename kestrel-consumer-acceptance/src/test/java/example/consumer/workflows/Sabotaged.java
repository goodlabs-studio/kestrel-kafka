// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import java.util.HashSet;
import java.util.List;
import java.util.function.UnaryOperator;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;

/**
 * A binding that goes wrong in one stated way, to show what KESTREL does with each: it declares less than the plan needs, reports less than
 * the plan requires, contradicts what its own client did, fails, or does not perform an intervention it was asked to. Each wrapper changes
 * exactly one behaviour of the real binding it wraps and decides no verdict.
 */
final class Sabotaged implements OperationBinding {
    private final OperationBinding real;
    private final UnaryOperator<Capabilities> declares;
    private final UnaryOperator<List<WorkloadObservations>> reports;
    private final boolean failsToSend;
    private final boolean silentIntervention;
    private final boolean failedIntervention;
    private final boolean claimsWithoutEffect;

    private Sabotaged(OperationBinding real, UnaryOperator<Capabilities> declares, UnaryOperator<List<WorkloadObservations>> reports, boolean failsToSend,
            boolean silentIntervention, boolean failedIntervention) {
        this(real, declares, reports, failsToSend, silentIntervention, failedIntervention, false);
    }

    private Sabotaged(OperationBinding real, UnaryOperator<Capabilities> declares, UnaryOperator<List<WorkloadObservations>> reports, boolean failsToSend,
            boolean silentIntervention, boolean failedIntervention, boolean claimsWithoutEffect) {
        this.claimsWithoutEffect = claimsWithoutEffect;
        this.real = real;
        this.declares = declares;
        this.reports = reports;
        this.failsToSend = failsToSend;
        this.silentIntervention = silentIntervention;
        this.failedIntervention = failedIntervention;
    }

    /** Declares everything but {@code kind}: a plan that needs it is not one this binding can run. */
    static Sabotaged withoutOperation(OperationBinding real, Class<? extends ActorWorkload.Action> kind) {
        return new Sabotaged(real, capabilities -> {
            var operations = new HashSet<>(capabilities.operations());
            operations.remove(kind);
            return new Capabilities(operations, capabilities.interventions());
        }, r -> r, false, false, false);
    }

    /** Declares no intervention at all. */
    static Sabotaged withoutInterventions(OperationBinding real) {
        return new Sabotaged(real, capabilities -> new Capabilities(capabilities.operations(), java.util.Set.of()), r -> r, false, false, false);
    }

    /** Performs every operation and then reports no read: the observation the plan requires is simply missing. */
    static Sabotaged returningNoReceipt(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r.stream().filter(report -> !(report instanceof ActorReadReport)).toList(), false, false, false);
    }

    /** Reports a record its own client never read. */
    static Sabotaged reportingARecordItNeverRead(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r.stream().map(report -> report instanceof ActorReadReport reads
                ? (WorkloadObservations) new ActorReadReport(reads.reads().stream().map(read -> new ActorReadReport.Read(read.action(), read.kind(),
                        read.isolation(), read.elapsedMillis(), read.records().stream()
                                .map(x -> new ActorReadReport.ObservedRecord(x.topic(), x.partition(), x.offset(), x.key(), "never-read")).toList())).toList())
                : report).toList(), false, false, false);
    }

    /** Throws when asked to publish. */
    static Sabotaged failingToSend(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r, true, false, false);
    }

    /** Claims nothing when asked to perform its intervention: it was not performed. */
    static Sabotaged performingNoIntervention(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r, false, true, false);
    }

    /** The false success: says the intervention was performed, with the receipt that equals the choice, and does nothing at all. */
    static Sabotaged claimingTheInterventionWithoutItsEffect(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r, false, false, false, true);
    }

    /** Fails when asked to perform its intervention. */
    static Sabotaged failingItsIntervention(OperationBinding real) {
        return new Sabotaged(real, c -> c, r -> r, false, false, true);
    }

    @Override public ClientProfile clientProfile() { return real.clientProfile(); }

    @Override public Capabilities capabilities() { return declares.apply(real.capabilities()); }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception {
        var session = real.open(plan, endpoints, context);
        return new Session() {
            @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
                if (failsToSend && inputs instanceof ActorWorkload.Produce) throw new IllegalStateException("the publisher could not send");
                session.execute(id, inputs);
            }

            @Override public InterventionReceipt intervene(InterventionContext context) throws Exception {
                if (failedIntervention) throw new IllegalStateException("the application cache could not be flushed");
                if (claimsWithoutEffect) return new InterventionReceipt(context.choice());
                return silentIntervention ? null : session.intervene(context);
            }

            @Override public List<WorkloadObservations> reports() { return reports.apply(session.reports()); }

            @Override public void close() { session.close(); }
        };
    }
}
