// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Transport-independent runtime admission. Shape/identity checks, not the Kafka correctness verdict. */
public final class ActorReportContract {
    private ActorReportContract() {}
    public record Completion(List<Integer> completedActions, List<String> actors, List<WorkloadObservations> reports) {
        public Completion {
            completedActions = List.copyOf(completedActions); actors = List.copyOf(actors); reports = List.copyOf(reports);
            if (!reports.isEmpty()) new WorkloadObservationBundle(reports);
        }
        public Optional<WorkloadObservations> observations() {
            return reports.isEmpty() ? Optional.empty() : Optional.of(reports.size() == 1 ? reports.get(0) : new WorkloadObservationBundle(reports));
        }
    }
    public static void validateEnvelope(int actionCount, List<String> expectedActors, List<Integer> completed, List<String> actors) {
        if (completed.size() != actionCount) throw new IllegalArgumentException("incomplete actor action report");
        for (int i = 0; i < actionCount; i++) if (completed.get(i) != i+1) throw new IllegalArgumentException("actor action ordinal differs");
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
    public static void validateAcks(String actor, AcksMode mode, WireAcksReport.Receipt receipt) {
        boolean valid = switch(mode) {
            case ACKED, RECOVERED -> receipt.sent() && receipt.transport().isEmpty() && receipt.error().orElse(-1)==0;
            case SEND_ONLY -> receipt.sent() && receipt.error().isEmpty() && receipt.transport().isEmpty();
            case UNAVAILABLE -> receipt.error().orElse(0)>0 || !receipt.transport().isEmpty();
        };
        if (!actor.equals(receipt.actor()) || !valid) throw new IllegalArgumentException("wrong acknowledgment outcome");
    }
    public static void validateBatchProduce(String actor, List<ProduceEntity> entities, BatchProduceReport.Receipt receipt) {
        if (!actor.equals(receipt.actor()) || receipt.errors().size()!=entities.size() || entities.stream().anyMatch(e ->
                !receipt.errors().containsKey(e.partition()) || !e.errors().contains(receipt.errors().get(e.partition()))))
            throw new IllegalArgumentException("batch Produce result differs from declared entity verdicts");
    }
    /** Java admission supports exactly these actions for now. A completed ordinal is never a substitute for a required receipt. */
    public static boolean supportsJava(ActorWorkload plan) {
        return plan.actions().stream().allMatch(a -> a instanceof Open || a instanceof Close || a instanceof Checkpoint || a instanceof WireConnect
                || a instanceof ScopedTopicExchange || a instanceof ProtocolProbePair || a instanceof ShareCoordinatorLookup
                || a instanceof ControllerExchange || a instanceof WireAcksProduce || a instanceof WireBatchProduce);
    }
    private static void add(Map<Integer,Object> receipts, int ordinal, Object receipt) {
        if (receipts.putIfAbsent(ordinal, receipt)!=null) throw new IllegalArgumentException("duplicate action receipt");
    }
    public static void validateJava(ActorWorkload plan, Completion completion) {
        if (!supportsJava(plan)) throw new IllegalArgumentException("Java typed receipt vocabulary does not cover this plan");
        validateEnvelope(plan.actions().size(), plan.actors().stream().map(Actor::id).toList(), completion.completedActions(), completion.actors());
        var receipts = new HashMap<Integer,Object>();
        for (var report : completion.reports()) {
            if (report instanceof ScopedTopicReport s) s.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else if (report instanceof ProtocolProbeReport p) p.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else if (report instanceof ShareCoordinatorReport s) s.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else if (report instanceof ControllerExchangeReport c) c.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else if (report instanceof WireAcksReport w) w.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else if (report instanceof BatchProduceReport b) b.receipts().forEach(x -> add(receipts,x.ordinal(),x));
            else throw new IllegalArgumentException("foreign report type");
        }
        for (int i=0; i<plan.actions().size(); i++) {
            var action = plan.actions().get(i); var receipt = receipts.remove(i+1);
            if (action instanceof ScopedTopicExchange s && receipt instanceof ScopedTopicReport.Receipt x) validateScoped(s,x);
            else if (action instanceof ProtocolProbePair p && receipt instanceof ProtocolProbeReport.Receipt x) validateProbe(p,x);
            else if (action instanceof ShareCoordinatorLookup s && receipt instanceof ShareCoordinatorReport.Receipt x) validateShare(s.actor(),s.key(),x);
            else if (action instanceof ControllerExchange c && receipt instanceof ControllerExchangeReport.Receipt x) validateController(c.actor(),c.create(),c.broker(),c.topicPrefix(),c.attempts(),x);
            else if (action instanceof WireAcksProduce w && receipt instanceof WireAcksReport.Receipt x) validateAcks(w.actor(),w.mode(),x);
            else if (action instanceof WireBatchProduce b && receipt instanceof BatchProduceReport.Receipt x) validateBatchProduce(b.actor(),b.entities(),x);
            else if ((action instanceof Open || action instanceof Close || action instanceof Checkpoint || action instanceof WireConnect) && receipt==null) { /* completion ordinal only */ }
            else throw new IllegalArgumentException("missing or foreign receipt for action "+(i+1));
        }
        if (!receipts.isEmpty()) throw new IllegalArgumentException("foreign action receipt");
    }
}
