// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import java.util.Set;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/** No Kafka library or server is needed to exercise the pure support boundary. */
final class NativeActorSupportCases {
    static void catalogue() {
        var target = ExecutionTarget.of("kfake");
        var plans = Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent()).toList();
        var admitted = plans.stream().filter(e -> NativeActorSupport.unsupported(OperationRequest.of(e.definition()), target).isEmpty())
                .map(Catalogue.Entry::id).collect(Collectors.toSet());
        var original = Set.of("produce.held-head-pipeline", "produce.before-apply-disconnect-idempotent",
                "produce.before-apply-disconnect-plain", "fetch.compaction-offset-gaps", "coordinator.ordered-directory-batches");
        var expected = admitted;
        if (plans.isEmpty() || !admitted.containsAll(original)) throw new AssertionError("native support differs: " + admitted);
        for (var e : plans) {
            if (!expected.contains(e.id()) && NativeActorSupport.unsupported(OperationRequest.of(e.definition()), target).orElseThrow().isBlank())
                throw new AssertionError("no refusal reason: " + e.id());
        }
        System.out.println("PASS pure native adapter preflight: " + admitted.size() + "/" + plans.size() + " default plans; other plans explicitly refused");
    }
    /** #455: a plan whose read needs a receipt the executor cannot report is refused before provisioning, never run to a completion claim. */
    static void readReceiptsTheExecutorCannotProduceAreRefused() {
        var plan = Catalogue.instantiate("transaction.end-abort-response-loss", "5", java.util.Map.of()).actorWorkload().orElseThrow();
        if (!NativeActorSupport.unproducibleReads(plan, java.util.EnumSet.allOf(studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.class)).isEmpty())
            throw new AssertionError("every declared read kind is reported by the executor");
        var refused = NativeActorSupport.unproducibleReads(plan, java.util.EnumSet.of(studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.READBACK));
        if (refused.size() != 1 || !refused.get(0).startsWith("[not implemented] the executor does not report the records of NO_COMMITTED_RECORDS"))
            throw new AssertionError("unproduced read kind: " + refused);
        if (NativeActorSupport.unproducibleReads(plan, java.util.EnumSet.noneOf(studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.class)).size() != 2)
            throw new AssertionError("each unproduced kind is refused once");
    }
    /** #455: a plan whose exact-wire response needs a receipt the executor cannot report is refused before provisioning. */
    static void wireResponsesTheExecutorCannotProduceAreRefused() {
        var plan = Catalogue.instantiate("transaction.wire-repeated-abort", "5", java.util.Map.of()).actorWorkload().orElseThrow();
        var kinds = studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.class;
        if (!NativeActorSupport.unproducibleResponses(plan, java.util.EnumSet.allOf(kinds)).isEmpty())
            throw new AssertionError("every declared response kind is reported by the executor");
        var refused = NativeActorSupport.unproducibleResponses(plan, java.util.EnumSet.noneOf(kinds));
        if (refused.isEmpty() || !refused.get(0).startsWith("[not implemented] the executor does not report the "))
            throw new AssertionError("unproduced response kind: " + refused);
    }
    /** Capability rejection: behaviour the Java client cannot express is refused with its reason, never substituted. */
    static void refusalsAreExplicit() {
        var target = ExecutionTarget.of("kfake");
        expectRefusal("fetch.live-unknown-topic-id", "topic ID", target);
        expectRefusal("consumer.concurrent-produce-poll", "SUBSCRIBED_CONSUMER", target);
        expectRefusal("client.java37-broker-roll", "EXTERNAL_NATIVE", target);
        expectRefusal("client.java37-broker-roll", "[consumer binding]", target);
        expectRefusal("fetch.latest-offset-election", "first Fetch has been written", target);
        expectRefusal("client.throttle-response-and-recovery", "per-request throttle observation", target);
        expectRefusal("metadata.controller-advertisement-follow", "controller probes are not implemented", target);
        expectRefusal("metadata.controller-advertisement-follow", "[kfake qualification] native CreateTopics against kfake", target);
        expectRefusal("admin.validate-only", "exact controller", target);
        expectRefusal("admin.multi-resource-create-topics", "CreateTopics against kfake", target);
        expectRefusal("consumer.coordinator-outage-expiry", "45 s session timeout", target);
        var retention = Catalogue.list().stream().filter(e -> e.id().equals("consumer.group-retention-disconnected")).findFirst().orElseThrow();
        var retentionReasons = NativeActorSupport.blockers(OperationRequest.of(retention.definition()), target);
        if (!retentionReasons.isEmpty()) throw new AssertionError("consumer.group-retention-disconnected must be admitted on kfake after OffsetFetch of a never-committed group matches Kafka: " + retentionReasons);
        expectRefusal("produce.first-init-loss-unknown-id", "first read that ends in EOF", target);
        expectRefusal("metadata.auto-create-transient", "unknown-topic retries", target);
        expectRefusal("metadata.broker-directory-omission", "produce overhead", target);
        expectRefusal("produce.replica-shortfall-before-apply", "minimum interval between refreshes", target);
        expectRefusal("produce.leader-outage-bootstrap-up", "delivery.timeout.ms", target);
        expectRefusal("consumer.isolated-coordinator-move", "heartbeat cadence", target);
        expectRefusal("client.throttle-response-and-recovery", "unsupported native", target);
        expectRefusal("fetch.live-fenced-epoch", "FENCED_LEADER_EPOCH", target);
        // The default matrix (Produce v9 on the leader, ApiVersions v3 on a fresh connection) is executed; a cell this executor does not build is refused.
        var probe = Catalogue.instantiate("protocol.unknown-tag-equivalence", "1", java.util.Map.of("matrix", "0:9:LEADER,3:12:ANY_BROKER"));
        var reasons = NativeActorSupport.blockers(OperationRequest.of(probe.definition()), target);
        if (reasons.stream().noneMatch(r -> r.startsWith("[not implemented] protocol probe of API 3 v12 via ANY_BROKER"))) throw new AssertionError("probe cell refusal: " + reasons);
        if (reasons.size() != 1) throw new AssertionError("only the unbuilt cell may be refused: " + reasons);
        if (!NativeActorSupport.blockers(OperationRequest.of(Catalogue.list().stream().filter(e -> e.id().equals("protocol.unknown-tag-equivalence")).findFirst().orElseThrow().definition()), target).isEmpty())
            throw new AssertionError("the default probe matrix must be admitted");
    }
    /** Native versus exact-controller CreateTopics, the direct-controller route and another backend: pure admission, no sidecar. */
    static void createTopicsAdmissionIsScopedToTheClientThatDecodesIt() {
        var kfake = ExecutionTarget.of("kfake");
        var other = ExecutionTarget.of("kafka");
        // native CreateTopics against kfake: restricted, with the mechanism
        var nativeCreate = Catalogue.list().stream().filter(e -> e.id().equals("admin.multi-resource-create-topics")).findFirst().orElseThrow();
        var restricted = NativeActorSupport.blockers(OperationRequest.of(nativeCreate.definition()), kfake);
        if (restricted.stream().noneMatch(r -> r.startsWith("[kfake qualification] native CreateTopics against kfake") && r.contains("null configuration list")))
            throw new AssertionError("native CreateTopics must carry the kfake restriction: " + restricted);
        // the same plan against another backend carries no kfake-specific restriction
        var elsewhere = NativeActorSupport.blockers(OperationRequest.of(nativeCreate.definition()), other);
        if (elsewhere.stream().anyMatch(r -> r.startsWith("[kfake qualification]"))) throw new AssertionError("a kfake restriction leaked to another backend: " + elsewhere);
        // exact controller routes do not use the Admin client: no native-decoding restriction, only the missing routes
        var exact = Catalogue.list().stream().filter(e -> e.id().equals("admin.validate-only")).findFirst().orElseThrow();
        var exactReasons = NativeActorSupport.blockers(OperationRequest.of(exact.definition()), kfake);
        if (exactReasons.stream().anyMatch(r -> r.contains("native CreateTopics"))) throw new AssertionError("an exact controller route is not a native CreateTopics: " + exactReasons);
        if (exactReasons.stream().noneMatch(r -> r.startsWith("[not implemented] exact controller administration route (CONTROLLER)")))
            throw new AssertionError("the exact CONTROLLER route is an unimplemented operation: " + exactReasons);
        if (exactReasons.stream().noneMatch(r -> r.startsWith("[not implemented] exact controller administration route (DIRECT_CONTROLLER)") && r.contains("controller endpoint a target presents")))
            throw new AssertionError("DIRECT_CONTROLLER needs a socket to the controller the executor has no client over: " + exactReasons);
    }
    /**
     * The native identity is established beside queued work only for the plans that declare that shape, so the change cannot reach any
     * other transactional plan: exactly one catalogue plan has it.
     */
    static void identityIsEstablishedBesideQueuedWorkForExactlyOnePlan() {
        var matching = new java.util.TreeSet<String>();
        for (var entry : Catalogue.list()) {
            if (entry.actorWorkload().isEmpty()) continue;
            if (!KafkaActorSession.identityBesideQueuedWork(entry.actorWorkload().get().operations()).isEmpty()) matching.add(entry.id());
        }
        if (!matching.equals(java.util.Set.of("transaction.init-response-loss"))) throw new AssertionError("plans that establish the identity beside queued work: " + matching);
    }
    /** A restriction found only on kfake is scoped to kfake: on another target the plan is admitted (without a qualification claim). */
    static void kfakeRestrictionsAreScopedToKfake() {
        var kfake = ExecutionTarget.of("kfake");
        var other = ExecutionTarget.of("kafka");
        for (var id : java.util.List.of("fetch.live-fenced-epoch", "fetch.live-unknown-topic-id", "consumer.isolated-coordinator-move",
                "fetch.truncation-reset-policy", "fetch.successor-fresh-session")) {
            var entry = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow();
            if (NativeActorSupport.blockers(OperationRequest.of(entry.definition()), kfake).stream().noneMatch(r -> r.startsWith("[kfake qualification]")))
                throw new AssertionError(id + " must be refused on kfake as a kfake qualification restriction");
            var elsewhere = NativeActorSupport.blockers(OperationRequest.of(entry.definition()), other);
            if (elsewhere.stream().anyMatch(r -> r.startsWith("[kfake qualification]")))
                throw new AssertionError(id + " carries a kfake restriction on another target: " + elsewhere);
        }
    }
    /**
     * A restriction found by running a plan on kfake is a temporary conservative admission blocker unless its text states an established
     * cause, so each names the issue that tracks it, and none claims a proven permanent limit.
     */
    static void kfakeQualificationBlockersNameTheirIssue() {
        var kfake = ExecutionTarget.of("kfake");
        int seen = 0;
        for (var entry : Catalogue.list()) {
            if (entry.actorWorkload().isEmpty()) continue;
            for (var reason : NativeActorSupport.blockers(OperationRequest.of(entry.definition()), kfake)) {
                if (!reason.startsWith("[kfake qualification]")) continue;
                seen++;
                if (!java.util.regex.Pattern.compile("#\\d+").matcher(reason).find())
                    throw new AssertionError(entry.id() + ": a kfake qualification blocker names no tracking issue: " + reason);
                if (reason.contains("permanent") || reason.contains("cannot be expressed"))
                    throw new AssertionError(entry.id() + ": a kfake qualification blocker overclaims: " + reason);
            }
        }
        if (seen == 0) throw new AssertionError("no kfake qualification blocker was examined");
    }
    private static void expectRefusal(String id, String fragment, ExecutionTarget target) {
        var entry = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow();
        var reasons = NativeActorSupport.blockers(OperationRequest.of(entry.definition()), target);
        if (reasons.stream().noneMatch(r -> r.contains(fragment))) throw new AssertionError(id + " refusal lacks '" + fragment + "': " + reasons);
        if (NativeActorSupport.unsupported(OperationRequest.of(entry.definition()), target).isEmpty()) throw new AssertionError(id + " must be refused");
    }
    public static void main(String[] args) { catalogue(); refusalsAreExplicit(); kfakeRestrictionsAreScopedToKfake(); createTopicsAdmissionIsScopedToTheClientThatDecodesIt(); identityIsEstablishedBesideQueuedWorkForExactlyOnePlan(); }
}
