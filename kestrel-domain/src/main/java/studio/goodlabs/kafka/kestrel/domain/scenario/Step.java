// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ObservationRef;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/** One step of a scenario. Barriers and composition are added when a scenario needs them. */
public sealed interface Step {

    /** What a backend must provide to execute this step. */
    Set<CapabilityId> requiredCapabilities();

    /** Activate the one supplied workload. Rules for initial traffic must already be acknowledged. */
    record StartWorkload() implements Step {
        @Override public Set<CapabilityId> requiredCapabilities() { return Set.of(); }
    }

    /** Await the supplied workload's completion and retain its report. Never starts a workload. */
    record AwaitWorkload() implements Step {
        @Override public Set<CapabilityId> requiredCapabilities() { return Set.of(); }
    }

    /** Whether the checkpoint stops all Kafka traffic or only the workload's control lane. */
    enum CheckpointMode { QUIESCENT, LIVE_CONTROL_LANE }

    /** Wait for a named checkpoint. A live control lane explicitly leaves background actors running. */
    record AwaitWorkloadCheckpoint(String name, CheckpointMode mode) implements Step {
        public AwaitWorkloadCheckpoint(String name) { this(name, CheckpointMode.QUIESCENT); }
        public AwaitWorkloadCheckpoint { Steps.segment("a workload checkpoint", name); Objects.requireNonNull(mode); }
        @Override public Set<CapabilityId> requiredCapabilities() { return Set.of(); }
    }

    /** Permit the workload to leave the matching checkpoint after all interventions completed. */
    record ResumeWorkload(String name) implements Step {
        public ResumeWorkload { Steps.segment("a workload checkpoint", name); }
        @Override public Set<CapabilityId> requiredCapabilities() { return Set.of(); }
    }

    /** Install a named observation-only rule before traffic starts or at a quiescent checkpoint. Counts are backend-owned. */
    record PrepareObservation(RuleId id, RequestSelector selector) implements Step {
        public PrepareObservation {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(selector, "selector");
        }

        /** The reference {@code AwaitObservation} waits for. */
        public ObservationRef observation() { return new ObservationRef(id); }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            var required = new java.util.HashSet<>(new FaultRule(id, selector,
                    studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,
                    new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.Observe()).requiredCapabilities());
            required.addAll(Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.RULE_ARMED,
                    ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.RULE_MATCHED));
            return Set.copyOf(required);
        }
    }

    /** Await the recorded match of a definitely prepared observation. Does not arm or consume a rule or match. */
    record AwaitObservation(RuleId id, Optional<Duration> timeout) implements Step {
        public AwaitObservation(RuleId id) { this(id, Optional.empty()); }
        /** Waits for the observation a {@link PrepareObservation} prepared. */
        public static AwaitObservation on(ObservationRef observation) { return new AwaitObservation(observation.rule()); }
        public AwaitObservation {
            Objects.requireNonNull(id, "id"); Objects.requireNonNull(timeout);
            timeout.ifPresent(t -> { if(t.isZero() || t.isNegative() || t.compareTo(Duration.ofMillis(120000))>0 || t.toMillis()==0) throw new IllegalArgumentException("invalid observation timeout"); });
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.RULE_MATCHED,
                    ObservationCapabilities.REQUEST_OBSERVED);
        }
    }

    /** Wait for new observed incremental Fetch on a named broker (distinct connections when minimum > 1). Only positive evidence is used.
     * The frontier is the observed prefix when this step starts, not an arbitrary sleep or a client assertion. */
    record AwaitIncrementalFetch(int broker, Duration timeout, int minimumConnections, int minimumForgotten, Optional<String> afterWitness) implements Step {
        public AwaitIncrementalFetch(int broker,Duration timeout,int minimumConnections){this(broker,timeout,minimumConnections,0,Optional.empty());}
        public AwaitIncrementalFetch(int broker,Duration timeout){this(broker,timeout,1);}
        public AwaitIncrementalFetch {
            Objects.requireNonNull(timeout); Objects.requireNonNull(afterWitness);
            if(minimumForgotten<0 || minimumForgotten>256 || afterWitness.filter(String::isBlank).isPresent())throw new IllegalArgumentException("invalid Fetch wait filter");
            if(broker<0 || minimumConnections<1 || timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(2))>0
                    || !timeout.equals(Duration.ofMillis(timeout.toMillis()))) throw new IllegalArgumentException("invalid incremental Fetch wait");
        }
        @Override public Set<CapabilityId> requiredCapabilities() {
            return minimumConnections==1?Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.FETCH_SESSION):Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.FETCH_SESSION,ObservationCapabilities.REQUEST_CONNECTION);
        }
    }

    /** Wait for application of an armed hold, or for actual response withholding when an explicit bound is provided. Neither releases the hold. */
    record AwaitHold(RuleId rule, Optional<Duration> responseWithheldTimeout) implements Step {
        public AwaitHold(RuleId rule) { this(rule, Optional.empty()); }
        public AwaitHold {
            Objects.requireNonNull(rule, "rule"); Objects.requireNonNull(responseWithheldTimeout);
            responseWithheldTimeout.ifPresent(t -> {
                if(t.isNegative() || t.isZero() || t.compareTo(Duration.ofMinutes(2))>0 || !t.equals(Duration.ofMillis(t.toMillis())))
                    throw new IllegalArgumentException("response hold wait must be 1..120000 whole milliseconds");
            });
        }
        @Override public Set<CapabilityId> requiredCapabilities() {
            return responseWithheldTimeout.isPresent()?Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WITHHELD):Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.FAULT_APPLIED);
        }
    }

    /** Wait for the named fault's actual match, not its application. The response may still be pending. */
    record AwaitFaultMatched(RuleId rule,Duration timeout) implements Step {
        public AwaitFaultMatched {new AwaitFaultApplied(rule,timeout);}
        @Override public Set<CapabilityId> requiredCapabilities(){return Set.of(CoreCapabilities.OBSERVATION,ObservationCapabilities.RULE_MATCHED);}
    }

    /** Wait for an applied (not merely matched) fault. The independent step timeout is capped by the run deadline. */
    record AwaitFaultApplied(RuleId rule, Duration timeout) implements Step {
        public AwaitFaultApplied {
            Objects.requireNonNull(rule); Objects.requireNonNull(timeout);
            if (timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofMinutes(2)) > 0
                    || !timeout.equals(Duration.ofMillis(timeout.toMillis()))) throw new IllegalArgumentException("fault wait must be 1..120000 whole milliseconds");
        }
        @Override public Set<CapabilityId> requiredCapabilities() {
            return Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.FAULT_APPLIED);
        }
    }

    /** Arm a fault rule. The rule is installed and acknowledged before the step completes. */
    record Inject(FaultRule rule) implements Step {
        public Inject {
            Objects.requireNonNull(rule, "rule");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return rule.requiredCapabilities();
        }
        /** Pending Fetch faults deliberately overlap broker-local long polls. Broker scope is needed because
         * incremental Fetch may name no partition; it is not an actor or connection selector. */
        public boolean liveScoped() {
            var s=rule.selector();
            return liveBrokerFetchHold() || liveBrokerFetchPatch() || !s.includePending() && (s.group().isPresent() || s.topic().isPresent())
                    || s.includePending() && s.api().value()==1 && s.broker().isPresent()
                    && s.group().isEmpty() && s.topic().isEmpty() && s.occurrence().nth()==1 && s.occurrence().times()==1
                    && s.occurrence().scope()==studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.CLUSTER
                    && rule.phase()==studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY
                    && rule.action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError;
        }
        /** Incremental Fetch can omit its partition list. One future broker-scoped patch is explicit about that risk. */
        public boolean liveBrokerFetchPatch(){
            var s=rule.selector();return !s.includePending() && s.api().value()==1 && s.broker().isPresent() && s.topic().isEmpty() && s.group().isEmpty()
                && s.occurrence().nth()==1 && s.occurrence().times()==1 && s.occurrence().scope()==studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.CLUSTER
                && rule.phase()==studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND && rule.action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse;
        }
        /** Only a future, one-shot broker-scoped Fetch response hold. Incremental Fetch may name no partitions. */
        public boolean liveBrokerFetchHold() {
            var s=rule.selector();
            return !s.includePending() && s.api().value()==1 && s.broker().isPresent() && s.topic().isEmpty() && s.group().isEmpty()
                    && s.occurrence().nth()==1 && s.occurrence().times()==1 && s.occurrence().scope()==studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.CLUSTER
                    && rule.phase()==studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND
                    && rule.action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse h
                    && h.releaseAfter().isEmpty() && h.replaceWithSnapshot().isEmpty() && h.retainOnPeerClose().isEmpty();
        }
    }

    /** Withdraw an ordinary fault at an acknowledged cooperative checkpoint. Future matches stop; pending matches may finish. Does not release a hold. */
    record DisarmFault(RuleId rule) implements Step {
        public DisarmFault { Objects.requireNonNull(rule, "rule"); }
        @Override public Set<CapabilityId> requiredCapabilities() { return Set.of(CoreCapabilities.FAULT_ARMING); }
    }

    /**
     * Release what the hold rule {@code rule} (armed by an earlier {@link Inject} with {@code HoldRequest} or
     * {@code WithholdResponse}) holds. The step first waits, bounded by the scenario's deadline, until the rule's
     * {@code FaultApplied} has been observed (the hold is established), then releases it on signal. A release is a
     * mutation of the cluster, so the run does not continue past one whose effect is unknown. Releasing a hold that
     * was already discarded (the connection was lost) returns the discard and is not an error: the trace and the
     * assertions say what happened.
     */
    record ReleaseHold(RuleId rule, Optional<String> severCoordinatorWitness, Optional<Duration> peerCloseTimeout) implements Step {
        public ReleaseHold(RuleId rule) { this(rule, Optional.empty(),Optional.empty()); }
        public ReleaseHold(RuleId rule,Optional<String> witness){this(rule,witness,Optional.empty());}
        public ReleaseHold {
            Objects.requireNonNull(rule, "rule");
            Objects.requireNonNull(severCoordinatorWitness, "severCoordinatorWitness");
            Objects.requireNonNull(peerCloseTimeout);
            if(peerCloseTimeout.isPresent() && severCoordinatorWitness.isPresent() || peerCloseTimeout.filter(x->x.isNegative() || x.isZero() || x.compareTo(Duration.ofMinutes(2))>0 || x.toMillis()==0).isPresent())throw new IllegalArgumentException("invalid peer close wait");
            severCoordinatorWitness.ifPresent(name -> Steps.segment("coordinator witness", name));
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            // Waiting for the hold to be established reads the trace; the hold cell itself is required by the Inject.
            var required = new java.util.HashSet<>(Set.of(
                    CoreCapabilities.FAULT_ARMING, CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.FAULT_APPLIED));
            if(peerCloseTimeout.isPresent())required.addAll(Set.of(ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.CONNECTION_CLOSED,ObservationCapabilities.CONNECTION_CLOSED_CONNECTION,ObservationCapabilities.RESPONSE_WITHHELD,ObservationCapabilities.RESPONSE_RELEASED,ObservationCapabilities.RESPONSE_RELEASED_DELIVERY));
            if (severCoordinatorWitness.isPresent()) {
                required.addAll(new ClusterMutation.CloseBrokerConnections(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0)).requiredCapabilities());
                required.add(ObservationCapabilities.RESPONSE_WITHHELD);
                required.add(ObservationCapabilities.RESPONSE_RELEASED);
            }
            return Set.copyOf(required);
        }
    }

    /** Whether a mutation requires workload quiescence or explicitly overlaps the workload lifecycle. */
    enum MutationTiming { QUIESCENT, DURING_WORKLOAD }

    /** Establish group placement during setup, without changing strict MoveGroupCoordinator semantics.
     * Read the actual placement, move only if necessary, and independently confirm the postcondition. */
    record PlaceGroupCoordinator(String group, int broker) implements Step {
        public PlaceGroupCoordinator { if(group==null || group.isBlank() || broker<0) throw new IllegalArgumentException("invalid group placement"); }
        public StateRequest request() {return studio.goodlabs.kafka.kestrel.domain.state.GroupPlacement.request(group);}
        public ClusterMutation.MoveGroupCoordinator move() {return new ClusterMutation.MoveGroupCoordinator(group,Optional.of(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(broker)));}
        @Override public Set<CapabilityId> requiredCapabilities() {
            var required=new java.util.HashSet<>(request().requiredCapabilities());required.addAll(move().requiredCapabilities());return Set.copyOf(required);
        }
    }

    /** Establish an isolated group placement without moving the share partition or changing its incarnation. */
    record PlaceGroupAwayFromShare(studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key) implements Step {
        public PlaceGroupAwayFromShare{Objects.requireNonNull(key);}
        public StateRequest request(){return studio.goodlabs.kafka.kestrel.domain.state.SharePlacement.request(key,studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.UNORDERED);}
        public ClusterMutation.MoveGroupCoordinator move(int node){return new ClusterMutation.MoveGroupCoordinator(key.group(),Optional.of(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(node)));}
        @Override public Set<CapabilityId> requiredCapabilities(){var r=new java.util.HashSet<>(request().requiredCapabilities());r.addAll(move(0).requiredCapabilities());return Set.copyOf(r);}
    }

    /** Establish transaction coordinator placement during mandatory setup, independently of group placement. */
    record PlaceTransactionCoordinator(String transactionalId, int broker) implements Step {
        public PlaceTransactionCoordinator { if(transactionalId==null || transactionalId.isBlank() || broker<0) throw new IllegalArgumentException("invalid transaction placement"); }
        public StateRequest request() {return studio.goodlabs.kafka.kestrel.domain.state.GroupPlacement.transactionRequest(transactionalId);}
        public ClusterMutation.MoveTransactionCoordinator move() {return new ClusterMutation.MoveTransactionCoordinator(transactionalId,Optional.of(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(broker)));}
        @Override public Set<CapabilityId> requiredCapabilities() {
            var required=new java.util.HashSet<>(request().requiredCapabilities());required.addAll(move().requiredCapabilities());return Set.copyOf(required);
        }
    }

    /** Apply a cluster mutation directly, not triggered by a request. DURING_WORKLOAD makes no request-relative guarantee. */
    record Mutate(ClusterMutation mutation, MutationTiming timing) implements Step {
        public Mutate(ClusterMutation mutation) { this(mutation, MutationTiming.QUIESCENT); }

        public Mutate {
            Objects.requireNonNull(mutation, "mutation");
            Objects.requireNonNull(timing, "timing");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return mutation.requiredCapabilities();
        }
    }

    /** Wait for exact durable extent and, optionally, a positive observed routed request after an earlier witness. */
    record AwaitPartitionProgress(String name,String priorWitness,studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition partition,long expectedEnd,java.util.OptionalInt api,java.util.OptionalInt broker,Duration timeout) implements Step {
        public AwaitPartitionProgress {Steps.segment("partition progress witness",name);Steps.segment("prior partition witness",priorWitness);Objects.requireNonNull(partition);Objects.requireNonNull(api);Objects.requireNonNull(broker);Objects.requireNonNull(timeout);if(name.equals(priorWitness)||expectedEnd<0||api.isPresent()!=broker.isPresent()||api.orElse(0)<0||api.orElse(0)>Short.MAX_VALUE||broker.orElse(0)<0||timeout.isZero()||timeout.isNegative()||timeout.compareTo(Duration.ofMinutes(2))>0||!timeout.equals(Duration.ofMillis(timeout.toMillis())))throw new IllegalArgumentException("invalid partition progress wait");}
        public StateRequest request(){return studio.goodlabs.kafka.kestrel.domain.state.PartitionProgress.request(partition);}
        @Override public Set<CapabilityId> requiredCapabilities(){var caps=new java.util.HashSet<>(request().requiredCapabilities());if(api.isPresent()){caps.add(CoreCapabilities.OBSERVATION);caps.add(ObservationCapabilities.REQUEST_OBSERVED);if(api.getAsInt()==0){caps.add(ObservationCapabilities.RESPONSE_WRITTEN);caps.add(ObservationCapabilities.RESPONSE_ERRORS);}}return Set.copyOf(caps);}
    }
    /** Retain a broker counter read only after new connection refusals are independently observed. */
    record AwaitConnectionRejection(String name,String priorWitness,int broker,long minimum,Duration timeout) implements Step {
        public AwaitConnectionRejection {
            Steps.segment("rejection witness",name);Steps.segment("prior connection witness",priorWitness);Objects.requireNonNull(timeout);
            if(name.equals(priorWitness) || broker<0 || minimum<1 || timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(2))>0 || !timeout.equals(Duration.ofMillis(timeout.toMillis())))throw new IllegalArgumentException("invalid rejection wait");
        }
        public StateRequest request(){return studio.goodlabs.kafka.kestrel.domain.state.ConnectionRejectionEvidence.request(broker);}
        @Override public Set<CapabilityId> requiredCapabilities(){return request().requiredCapabilities();}
    }

    /** Retain the first independently read empty group state after a definite prior membership witness. */
    record AwaitGroupEmpty(String name,String priorWitness,String group,Duration timeout) implements Step {
        public AwaitGroupEmpty {
            Steps.segment("empty group witness",name);Steps.segment("prior group witness",priorWitness);Objects.requireNonNull(timeout);
            if(name.equals(priorWitness) || group.isBlank() || timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(2))>0 || !timeout.equals(Duration.ofMillis(timeout.toMillis())))throw new IllegalArgumentException("invalid group expiry wait");
        }
        public StateRequest request(){return new StateRequest(new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.GroupState(group),studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.AT_LEAST_FRONTIER);}
        @Override public Set<CapabilityId> requiredCapabilities(){return request().requiredCapabilities();}
    }

    /** When a {@link Witness} step reads state. */
    /** Observe a broker-owned epoch advance after a witnessed open transaction, without mutating the broker. */
    record AwaitTransactionExpiry(String name, String priorWitness, String transactionalId, int expectedTimeoutMillis, Duration timeout) implements Step {
        public AwaitTransactionExpiry {
            Steps.segment("transaction expiry witness",name);
            Steps.segment("prior transaction witness",priorWitness);
            if(name.equals(priorWitness) || transactionalId == null || transactionalId.isBlank() || expectedTimeoutMillis<1 || expectedTimeoutMillis>120000)
                throw new IllegalArgumentException("invalid transaction expiry witness");
            Objects.requireNonNull(timeout);
            if(timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofSeconds(120))>0 || !timeout.equals(Duration.ofMillis(timeout.toMillis())))
                throw new IllegalArgumentException("invalid transaction expiry deadline");
        }
        public StateRequest request() {
            return StateRequest.unordered(new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.TransactionState(transactionalId));
        }
        @Override public Set<CapabilityId> requiredCapabilities() { return request().requiredCapabilities(); }
    }

    enum WitnessTiming {
        /** In the order of the steps, where it is written: the workload may still be running. */
        WHEN_REACHED,
        /**
         * After the workload has finished and before the session closes: the state at the end of the run, which
         * is what an assertion about the outcome of the workload needs.
         */
        AFTER_WORKLOAD
    }

    /**
     * Take one state witness while the session is open (ADR-0012, amended by #133) and keep it in the run as
     * evidence under {@code name}. An assertion reads the record only after the trace is complete, and it says
     * what the state was when the witness was taken, "as of its frontier" only if the backend supplied one. The
     * session is never read after it has closed.
     */
    record Witness(String name, StateRequest request, WitnessTiming timing) implements Step {
        /** A witness step together with the typed reference an oracle takes, so the name and the kind of its query are written once. */
        public record Declared<Q extends studio.goodlabs.kafka.kestrel.domain.state.StateQuery>(Witness step, WitnessRef<Q> ref) {}

        /** Declares a witness of a query: the step to add to the definition and the {@link WitnessRef} that names it, of the query's own kind. */
        public static <Q extends studio.goodlabs.kafka.kestrel.domain.state.StateQuery> Declared<Q> of(String name, Q query,
                WitnessTiming timing) {
            @SuppressWarnings("unchecked") var kind = (Class<Q>) query.getClass();
            return new Declared<>(new Witness(name, StateRequest.unordered(query), timing), new WitnessRef<>(name, kind));
        }

        public Witness {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("a witness step needs a name");
            }
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(timing, "timing");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return request.requiredCapabilities();
        }
    }

    // ---- composition (D8-05 to D8-14, S9). Composition is the engine's own: it adds nothing a backend must provide. ----

    /** How a {@link Parallel} ends when a branch ends badly. */
    enum JoinPolicy {
        /** Every branch runs to its own end, and the run ends with the most decisive failure among them. */
        WAIT_ALL
    }

    /** One branch of a {@link Parallel}: a named, ordered list of steps. Its name is a segment of the path of its steps. */
    record Branch(String name, List<Step> steps) {
        public Branch {
            Steps.segment("a branch", name);
            steps = List.copyOf(steps);
            if (steps.isEmpty()) {
                throw new IllegalArgumentException("branch " + name + " has no steps");
            }
        }
    }

    /**
     * Bounded structured parallelism: the branches start together and the step ends when every branch has ended. A
     * branch is a thread of the run, owns nothing beyond the run's own rules, and is joined before the next step; the
     * run's deadline and cancellation reach every branch.
     */
    record Parallel(String name, List<Branch> branches, JoinPolicy policy) implements Step {
        public static final int MAX_BRANCHES = 16;

        public Parallel {
            Steps.segment("a parallel step", name);
            branches = List.copyOf(branches);
            Objects.requireNonNull(policy, "policy");
            if (branches.size() < 2) {
                throw new IllegalArgumentException("parallel " + name + " needs at least two branches: one branch is not parallel");
            }
            if (branches.size() > MAX_BRANCHES) {
                throw new IllegalArgumentException("parallel " + name + " has " + branches.size() + " branches, more than " + MAX_BRANCHES);
            }
            Set<String> names = new java.util.HashSet<>();
            for (Branch branch : branches) {
                if (!names.add(branch.name())) {
                    throw new IllegalArgumentException("parallel " + name + " has two branches named " + branch.name());
                }
            }
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Steps.requiredBy(branches.stream().flatMap(branch -> branch.steps().stream()).toList());
        }
    }

    /**
     * Runs {@code then} when the {@code condition} holds on the witnesses taken so far, {@code otherwise} when it does not.
     * A condition that cannot be decided from the evidence (a witness missing, unavailable or of another kind) never
     * selects an arm: the run ends.
     */
    record Conditional(String name, Condition condition, List<Step> then, List<Step> otherwise) implements Step {
        public Conditional {
            Steps.segment("a conditional step", name);
            Objects.requireNonNull(condition, "condition");
            then = List.copyOf(then);
            otherwise = List.copyOf(otherwise);
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            List<Step> both = new java.util.ArrayList<>(then);
            both.addAll(otherwise);
            return Steps.requiredBy(both);
        }
    }

    /**
     * Runs {@code body} up to {@code maxIterations} times. With {@code until}, it stops after the first iteration at the end of
     * which the condition holds, and a repetition that used every iteration without it ending is a failed scenario
     * ({@code RETRIES_EXHAUSTED}); without it, it runs exactly {@code maxIterations} times. A body may not arm a rule, release a
     * hold or defer a witness (those are done once), and a witness it takes is kept as {@code name#k} for iteration k (nested repetitions append each enclosing iteration, e.g. {@code name#2#1}) and as
     * {@code name} for the latest. The separator {@code #} is reserved in declared witness names.
     */
    record Repeat(String name, int maxIterations, List<Step> body, Optional<Condition> until) implements Step {
        public static final int MAX_ITERATIONS = 100;

        public Repeat {
            Steps.segment("a repetition", name);
            body = List.copyOf(body);
            Objects.requireNonNull(until, "until");
            if (maxIterations < 1 || maxIterations > MAX_ITERATIONS) {
                throw new IllegalArgumentException("repetition " + name + " must run between 1 and " + MAX_ITERATIONS
                        + " times, not " + maxIterations);
            }
            if (body.isEmpty()) {
                throw new IllegalArgumentException("repetition " + name + " has no steps");
            }
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Steps.requiredBy(body);
        }
    }

    /** The branches of the enclosing {@link Parallel} that name it wait here until all of them have arrived. */
    record Barrier(String name) implements Step {
        public Barrier {
            Steps.segment("a barrier", name);
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Set.of();
        }
    }

    /**
     * Wait for an external workload to say it has reached {@code name}. The signal is a claim of the caller about its own
     * traffic, never evidence of what the backend did, and a run without a source of signals refuses the scenario.
     */
    record AwaitSignal(String name) implements Step {
        public AwaitSignal {
            Steps.segment("an external barrier", name);
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Set.of();
        }
    }
}
