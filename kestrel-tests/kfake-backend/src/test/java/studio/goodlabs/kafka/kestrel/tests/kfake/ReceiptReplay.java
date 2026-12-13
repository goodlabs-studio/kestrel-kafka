// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ReportedReceipts;

/**
 * The receipts an honest executor gave for a whole run, delivered to the incremental admission the way a consumer's binding delivers them: one action at a
 * time, each invocation reporting the receipts it owns ({@link ActorReportContract#receiptSubject}). Every prefix of every recipe that is run must be admitted; a
 * rule that only the whole completion could enforce, or a receipt that is no honest observation, is found here rather than in a consumer's run.
 */
final class ReceiptReplay {
    private ReceiptReplay() {}

    /**
     * Admits the completion one action at a time; throws AssertionError naming the action and the rule when a prefix is refused. Every receipt an invocation reports is also
     * held to its negatives: the same invocation without it is refused (a skipped action), and the same receipt reported one invocation early, for an action that is not
     * the one being performed, is refused too.
     */
    static void admitOneAtATime(ActorWorkload plan, List<WorkloadObservations> completion) {
        var delivered = new ArrayList<WorkloadObservations>();
        ActionId previous = null;
        for (var planned : plan.actions()) {
            var action = planned.action();
            if (!ActorReportContract.admitsIncrementally(action)) continue;
            var subject = ActorReportContract.receiptSubject(planned.id(), action);
            var slices = new ArrayList<WorkloadObservations>();
            for (var report : completion) {
                var slice = slice(report, subject.map(Set::of).orElse(Set.of()), action instanceof ActorWorkload.ReadValuesWindow w ? w.logWitness() : "");
                if (slice != null) slices.add(slice);
            }
            var before = List.copyOf(delivered);
            delivered.addAll(slices);
            try {
                ActorReportContract.admit(plan, planned.id(), delivered);
            } catch (IllegalArgumentException refused) {
                throw new AssertionError("the receipt of '" + planned.id() + "' (" + action.getClass().getSimpleName() + ") is refused one action at a time: " + refused.getMessage(), refused);
            }
            if (!slices.isEmpty()) {
                try {
                    ActorReportContract.admit(plan, planned.id(), before);
                    throw new AssertionError("'" + planned.id() + "' (" + action.getClass().getSimpleName() + ") was admitted without its receipt");
                } catch (IllegalArgumentException expected) { /* a skipped action is refused */ }
                if (previous != null) {
                    var early = new ArrayList<>(before);
                    early.addAll(slices);
                    var at = previous;
                    try {
                        ActorReportContract.admit(plan, at, early);
                        throw new AssertionError("the receipt of '" + planned.id() + "' was admitted when reported for the earlier action '" + at + "'");
                    } catch (IllegalArgumentException expected) { /* a receipt for another action is refused */ }
                }
            }
            previous = planned.id();
        }
    }

    private static <T> List<T> keep(List<T> receipts, Predicate<T> keep) {
        return receipts.stream().filter(keep).toList();
    }

    /** The part of a claim that answers these actions (or the log window of this witness), or null when it holds none. */
    private static WorkloadObservations slice(WorkloadObservations claim, Set<ActionId> ids, String witness) {
        if (claim instanceof NamedLogReadReport r) {
            var kept = keep(r.reads(), x -> !witness.isEmpty() && x.witness().equals(witness));
            return kept.isEmpty() ? null : new NamedLogReadReport(kept);
        }
        if (ids.isEmpty()) return null;
        if (claim instanceof ActorReadReport r) { var k = keep(r.reads(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ActorReadReport(k); }
        if (claim instanceof ActorWireReport r) { var k = keep(r.responses(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ActorWireReport(k); }
        if (claim instanceof ApiVersionReport r) { var k = keep(r.probes(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ApiVersionReport(k); }
        if (claim instanceof BatchOffsetFetchReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new BatchOffsetFetchReport(k); }
        if (claim instanceof BatchProduceReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new BatchProduceReport(k); }
        if (claim instanceof ClientOperationReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ClientOperationReport(k); }
        if (claim instanceof ControlLaneReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ControlLaneReport(k); }
        if (claim instanceof ControllerExchangeReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ControllerExchangeReport(k); }
        if (claim instanceof CoordinatorDiscoveryReport r) {
            var l = keep(r.lookups(), x -> ids.contains(x.action())); var i = keep(r.inits(), x -> ids.contains(x.action())); var g = keep(r.groupBindings(), x -> ids.contains(x.action()));
            return l.isEmpty() && i.isEmpty() && g.isEmpty() ? null : new CoordinatorDiscoveryReport(l, i, g);
        }
        if (claim instanceof ExternalNativeReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ExternalNativeReport(k); }
        if (claim instanceof KeyedBatchReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new KeyedBatchReport(k); }
        if (claim instanceof LeaderEpochReport r) {
            var c = keep(r.captures(), x -> ids.contains(x.action())); var q = keep(r.queries(), x -> ids.contains(x.action()));
            return c.isEmpty() && q.isEmpty() ? null : new LeaderEpochReport(c, q);
        }
        if (claim instanceof NativeConsumerReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new NativeConsumerReport(k); }
        if (claim instanceof NativeProducerIdentityReport r) { var k = keep(r.observations(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new NativeProducerIdentityReport(k); }
        if (claim instanceof OffsetDepartureReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new OffsetDepartureReport(k); }
        if (claim instanceof OutstandingRequestReport r) {
            var m = keep(r.members(), x -> ids.contains(x.action())); var w = keep(r.raw(), x -> ids.contains(x.action()));
            return m.isEmpty() && w.isEmpty() ? null : new OutstandingRequestReport(m, w);
        }
        if (claim instanceof OverlappingInitReport r) {
            var i = keep(r.inits(), x -> ids.contains(x.action())); var p = keep(r.probes(), x -> ids.contains(x.action()));
            return i.isEmpty() && p.isEmpty() ? null : new OverlappingInitReport(i, p);
        }
        if (claim instanceof PartitionedOffsetReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new PartitionedOffsetReport(k); }
        if (claim instanceof ProducerOutcomeReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ProducerOutcomeReport(k); }
        if (claim instanceof ProtocolExchangeReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ProtocolExchangeReport(k); }
        if (claim instanceof ProtocolProbeReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ProtocolProbeReport(k); }
        if (claim instanceof ScopedTopicReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ScopedTopicReport(k); }
        if (claim instanceof ShareCoordinatorReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new ShareCoordinatorReport(k); }
        if (claim instanceof WireAcksReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new WireAcksReport(k); }
        if (claim instanceof TopicIdFetchReport r) { var k = keep(r.receipts(), x -> ids.contains(x.action())); return k.isEmpty() ? null : new TopicIdFetchReport(k); }
        if (claim instanceof TransactionResolutionReport r) {
            var a = keep(r.resolutions(), x -> ids.contains(x.action())); var b = keep(r.recoveries(), x -> ids.contains(x.action()));
            return a.isEmpty() && b.isEmpty() ? null : new TransactionResolutionReport(a, b);
        }
        return null;
    }

    /** The binding with its session's final reports replayed through the incremental admission before they are handed to the engine. */
    static OperationBinding replaying(OperationBinding real) {
        return new OperationBinding() {
            @Override public studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile clientProfile() { return real.clientProfile(); }
            @Override public Capabilities capabilities() { return real.capabilities(); }
            @Override public java.util.Optional<String> unsupported(studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest request, studio.goodlabs.kafka.kestrel.api.ExecutionTarget target) {
                return real.unsupported(request, target);
            }
            @Override public Session open(ActorWorkload plan, studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints, BindingContext context) throws Exception {
                var session = real.open(plan, endpoints, context);
                return new Session() {
                    @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception { session.execute(id, inputs); }
                    @Override public InterventionReceipt intervene(InterventionContext context) throws Exception { return session.intervene(context); }
                    @Override public List<WorkloadObservations> reports() {
                        var all = session.reports();
                        admitOneAtATime(plan, ReportedReceipts.merge(all));
                        return all;
                    }
                    @Override public void close() { session.close(); }
                };
            }
        };
    }
}
