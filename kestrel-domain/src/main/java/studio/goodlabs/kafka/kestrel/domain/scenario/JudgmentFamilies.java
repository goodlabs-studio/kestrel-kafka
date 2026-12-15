// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.Answer;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorInitOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorLookupOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControllerCreateOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupBindingOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RawDisconnectOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ScopedTopicOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationJudgment.Context;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationJudgment.Family;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationJudgment.Statement;

/**
 * The families of verdict-bearing operation of the plan vocabulary and the shape of the statement each one's definition makes, applied by
 * {@link OperationJudgment}. A statement of a family agrees with the request it judges (its actor, the keys, partitions or groups the request names) and
 * states only what the operation can come to; what the observation actually was is the assertion's verdict.
 */
final class JudgmentFamilies {
    private JudgmentFamilies() {}

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** A family whose statements are the {@code action()} of one kind of assertion. */
    private record Single<A extends Assertion>(String label, Predicate<Action> declares, Class<A> kind, Function<A, List<ActionRef>> judged, ShapeCheck<A> check, boolean observedAllowed, Predicate<Action> optional) implements Family {
        /** A family whose receipt the completion's admission requires for every operation, so that observing only waives nothing but the verdict. */
        static <A extends Assertion> Single<A> observable(String label, Predicate<Action> declares, Class<A> kind, Function<A, List<ActionRef>> judged, ShapeCheck<A> check) {
            return new Single<>(label, declares, kind, judged, check, true, a -> false);
        }
        /** A family whose bespoke oracle is the operation's own independent-evidence contract: it cannot be waived. */
        static <A extends Assertion> Single<A> independent(String label, Predicate<Action> declares, Class<A> kind, Function<A, List<ActionRef>> judged, ShapeCheck<A> check) {
            return new Single<>(label, declares, kind, judged, check, false, a -> false);
        }
        /** As {@link #independent}, and the statement may also judge an operation that another family already requires a judgment of (it is never required of it). */
        static <A extends Assertion> Single<A> independentOrAlso(String label, Predicate<Action> declares, Predicate<Action> also, Class<A> kind, Function<A, List<ActionRef>> judged, ShapeCheck<A> check) {
            return new Single<>(label, declares, kind, judged, check, false, also);
        }
        interface ShapeCheck<A> { void check(Context plan, PlannedAction operation, A oracle, List<? extends Assertion> all); }
        @Override public boolean declares(Action action) { return declares.test(action); }
        @Override public boolean mayJudge(Action action) { return optional.test(action); }
        @Override public List<Statement> statements(List<? extends Assertion> assertions) {
            var out = new ArrayList<Statement>();
            for (var assertion : assertions) if (kind.isInstance(assertion)) { var a = kind.cast(assertion); for (var action : judged.apply(a)) out.add(new Statement(action, a, a)); }
            return out;
        }
        @Override public void shape(Context plan, PlannedAction operation, Statement statement, List<? extends Assertion> all) {
            check.check(plan, operation, kind.cast(statement.body()), all);
        }
    }

    // ---- exact-wire requests: ActorWireOracle -------------------------------------------------------------------------------------------------------------

    private static final Family WIRE = new Family() {
        @Override public String label() { return "exact-wire request"; }
        @Override public boolean declares(Action action) { return ActorWireAdmission.judgedKind(action) != null; }
        /** The wire family has its own explicit unrestricted form (Match.ANY), which also states the error codes it accepts. */
        @Override public boolean observedAllowed() { return false; }
        @Override public List<Statement> statements(List<? extends Assertion> assertions) {
            var out = new ArrayList<Statement>();
            for (var assertion : assertions) if (assertion instanceof ActorWireOracle o) for (var e : o.responses()) out.add(new Statement(e.action(), o, e));
            return out;
        }
        @Override public void shape(Context plan, PlannedAction planned, Statement statement, List<? extends Assertion> all) {
            var e = (ActorWireOracle.Expected) statement.body();
            var kind = ActorWireAdmission.judgedKind(planned.action());
            require(e.kind() == kind, "the assertion for action '" + planned.id() + "' states a " + e.kind() + " response, but the action is a " + kind + " request");
            boolean success = e.match() == ActorWireOracle.Match.EXACT && e.errors().stream().allMatch(c -> c == 0);
            boolean answersOffset = planned.action() instanceof WireListOffset || planned.action() instanceof GroupExchange g && g.operation() == GroupOperation.FETCH;
            require(e.offset().isPresent() == (answersOffset && success), "the expectation of action '" + planned.id() + "' must state an offset exactly when the response answers one successfully");
            if (planned.action() instanceof GroupExchange g) {
                boolean exact = e.match() == ActorWireOracle.Match.EXACT;
                require(g.operation() != GroupOperation.DISCOVER && g.operation() != GroupOperation.JOIN_STABLE && g.operation() != GroupOperation.SYNC_OR_REJOIN || exact && e.errors().equals(List.of(0)),
                        "a group recovery exchange ends in success: action '" + planned.id() + "'");
                require(g.operation() != GroupOperation.JOIN_PHASE_ONE || exact && e.errors().equals(List.of(79)), "a first join is answered MEMBER_ID_REQUIRED: action '" + planned.id() + "'");
            }
        }
        @Override public void whole(Context plan, List<? extends Assertion> assertions) {
            var actions = plan.actions();
            var order = new HashMap<ActionId, Integer>();
            for (int i = 0; i < actions.size(); i++) order.put(actions.get(i).id(), i);
            for (var assertion : assertions) if (assertion instanceof ActorWireOracle oracle) for (var d : oracle.distinct()) {
                var later = order.containsKey(d.later().id()) ? actions.get(order.get(d.later().id())).action() : null;
                var earlier = order.containsKey(d.earlier().id()) ? actions.get(order.get(d.earlier().id())).action() : null;
                require(later instanceof TransactionExchange l && l.operation() == TransactionOperation.INIT && earlier instanceof TransactionExchange e && e.operation() == TransactionOperation.INIT
                        && l.actor().equals(e.actor()) && order.get(d.earlier().id()) < order.get(d.later().id()),
                        "a distinct identity names " + d.later() + " and " + d.earlier() + ", which are not two InitProducerId exchanges of one actor in that order");
            }
        }
    };

    // ---- operations with an answer: ActionAnswerOracle ----------------------------------------------------------------------------------------------------

    private static final Family ANSWERS = new Family() {
        /** Every receipt these operations answer with is required by the completion's admission (a missing one is refused), so observing only waives nothing but the verdict. */
        @Override public boolean observedAllowed() { return true; }
        @Override public String label() { return "operation with an answer"; }
        @Override public boolean declares(Action action) { return ActionAnswerAdmission.kind(action) != null; }
        @Override public List<Statement> statements(List<? extends Assertion> assertions) {
            var out = new ArrayList<Statement>();
            for (var assertion : assertions) if (assertion instanceof ActionAnswerOracle o) for (var a : o.answers()) if (!(a instanceof ActionAnswerOracle.Observed)) out.add(new Statement(a.action(), o, a));
            return out;
        }
        @Override public void shape(Context plan, PlannedAction planned, Statement statement, List<? extends Assertion> all) {
            var actors = plan.actors().stream().collect(Collectors.toMap(Actor::id, a -> a, (x, y) -> x, HashMap::new));
            var answer = (Answer) statement.body();
            require(ActionAnswerAdmission.kind(planned.action()).isInstance(answer), "the assertion for action '" + planned.id() + "' states a " + answer.getClass().getSimpleName() + ", but the action is a " + planned.action().getClass().getSimpleName());
            ActionAnswerAdmission.shape(planned.id(), planned.action(), answer, actors, plan.actions());
        }
    };

    // ---- sends and transaction transitions: ClientOperationOracle -----------------------------------------------------------------------------------------

    private static final Family CLIENT_OPERATION = new Family() {
        /** Every receipt these operations answer with is required by the completion's admission (a missing one is refused), so observing only waives nothing but the verdict. */
        @Override public boolean observedAllowed() { return true; }
        @Override public String label() { return "client operation (a send or a transaction transition)"; }
        @Override public boolean declares(Action action) { return ClientOperationAdmission.supports(action); }
        @Override public List<Statement> statements(List<? extends Assertion> assertions) {
            var out = new ArrayList<Statement>();
            for (var assertion : assertions) if (assertion instanceof ClientOperationOracle o) for (var e : o.operations()) out.add(new Statement(e.action(), o, e));
            return out;
        }
        @Override public void shape(Context plan, PlannedAction planned, Statement statement, List<? extends Assertion> all) {
            var e = (ClientOperationOracle.Expected) statement.body();
            // an abandonment is a disposal that is always performed: it is only ever acknowledged
            require(!(planned.action() instanceof AbandonTransaction) || e.outcome() == ClientOperationOracle.Outcome.ACKNOWLEDGED,
                    "an abandonment is always performed, so it is only ever acknowledged: action '" + planned.id() + "'");
        }
    };

    // ---- multi-partition offset requests: PartitionedOffsetOracle -----------------------------------------------------------------------------------------

    private static final Family PARTITIONED_OFFSET = Single.observable("partitioned offset request",
            a -> a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch, PartitionedOffsetOracle.class, a -> List.of(a.action()),
            (plan, planned, oracle, all) -> {
                var action = planned.action();
                var actor = action instanceof PartitionedOffsetCommit c ? c.actor() : ((PartitionedOffsetFetch) action).actor();
                var partitions = action instanceof PartitionedOffsetCommit c ? c.partitions() : ((PartitionedOffsetFetch) action).partitions();
                var stated = oracle.expected();
                boolean same = oracle.actor().equals(actor) && stated.stream().map(studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult::partition).toList().equals(partitions);
                // a commit answers the offset it was asked to commit, whatever its error: the request and the statement of its answer must agree on it
                if (same && action instanceof PartitionedOffsetCommit c) for (int i = 0; i < stated.size(); i++) same &= stated.get(i).offset() == c.offsets().get(i).offset();
                require(same, "the assertion judging partitioned offset request '" + planned.id() + "' states answers for other partitions or offsets than the request names");
            });

    // ---- coordinator discovery, binding and the batched offset fetch --------------------------------------------------------------------------------------

    private static final Family COORDINATOR_LOOKUP = Single.observable("coordinator lookup", a -> a instanceof LookupCoordinator,
            CoordinatorLookupOracle.class, a -> List.of(a.action()), (plan, planned, oracle, all) -> {
                var a = (LookupCoordinator) planned.action();
                require(oracle.actor().equals(a.actor()) && oracle.kind() == a.kind() && oracle.version() == a.version()
                                && ActorWorkload.keyNames(oracle.expected()).equals(a.keys()),
                        "the assertion judging coordinator lookup '" + planned.id() + "' states answers for another actor, kind, version or keys than the request names");
            });

    private static final Family COORDINATOR_INIT = Single.observable("coordinator InitProducerID", a -> a instanceof InitAtCoordinator,
            CoordinatorInitOracle.class, a -> List.of(a.action()), (plan, planned, oracle, all) -> {
                var a = (InitAtCoordinator) planned.action();
                require(oracle.actor().equals(a.actor()) && oracle.lookup().equals(a.lookup()) && oracle.key().equals(a.key()) && oracle.route() == a.route(),
                        "the assertion judging coordinator InitProducerID '" + planned.id() + "' states another actor, lookup, key or route than the request names");
            });

    private static final Family GROUP_BINDING = Single.observable("group coordinator binding", a -> a instanceof BindGroupCoordinator,
            GroupBindingOracle.class, a -> List.of(a.action()), (plan, planned, oracle, all) -> {
                var a = (BindGroupCoordinator) planned.action();
                var actor = plan.actors().stream().filter(x -> x.id().equals(a.actor())).findFirst().orElse(null);
                require(oracle.actor().equals(a.actor()) && oracle.lookupActor().equals(a.lookupActor()) && oracle.lookup().equals(a.lookup()) && (plan.actors().isEmpty() || actor != null && oracle.group().equals(actor.group())),
                        "the assertion judging group coordinator binding '" + planned.id() + "' states another actor, lookup or group than the request names");
            });

    private static final Family BATCH_OFFSET = Single.observable("batched offset fetch", a -> a instanceof BatchOffsetFetch,
            BatchOffsetFetchOracle.class, a -> List.of(a.action()), (plan, planned, oracle, all) -> {
                var a = (BatchOffsetFetch) planned.action();
                require(oracle.actor().equals(a.actor()) && oracle.partition().partition() == a.partition() && (plan.topic().isEmpty() || oracle.partition().topic().equals(plan.topic()))
                                && ActorWorkload.groupNames(oracle.expected()).equals(a.groups()),
                        "the assertion judging batched offset fetch '" + planned.id() + "' states another actor, partition or groups than the request names");
            });

    // ---- operations whose only judgment is a bespoke oracle over the client's report and the backend's evidence ---------------------------------------------

    private static <A extends Assertion> Family bespoke(String label, Predicate<Action> declares, Class<A> kind, Function<A, List<ActionRef>> judged) {
        return Single.independent(label, declares, kind, judged, (plan, planned, oracle, all) -> {});
    }

    private static final Family PROTOCOL_PROBE = bespoke("paired protocol probe", a -> a instanceof ProtocolProbePair, ProtocolProbeOracle.class, a -> List.of(a.action()));
    private static final Family SCOPED_TOPIC = bespoke("scoped multi-topic exchange", a -> a instanceof ScopedTopicExchange, ScopedTopicOracle.class, a -> List.of(a.action()));
    private static final Family SHARE_COORDINATOR = bespoke("share coordinator lookup", a -> a instanceof ShareCoordinatorLookup, ShareCoordinatorOracle.class, a -> List.of(a.action()));
    /** A Fetch v13 is judged by this oracle alone; a Fetch v16 is judged by its error in the exact-wire family and may also be held to the identity the application found (the receipt names it). */
    private static final Family TOPIC_ID_FETCH = Single.independentOrAlso("topic-ID Fetch", a -> a instanceof WirePartitionRead r && r.version() == 13, a -> a instanceof WirePartitionRead r && r.version() == 16,
            TopicIdFetchOracle.class, a -> List.of(a.action()), (plan, planned, oracle, all) -> {});
    private static final Family PRODUCER_IDENTITY = bespoke("native producer identity observation", a -> a instanceof ObserveProducerIdentity, NativeProducerIdentityOracle.class, a -> List.of(a.action()));
    private static final Family ACKS_PRODUCE = bespoke("exact acknowledgment Produce", a -> a instanceof WireAcksProduce, WireAcksOracle.class, a -> List.of(a.action()));
    private static final Family CONTROLLER_CREATE = bespoke("controller-routed creation", a -> a instanceof ControllerExchange c && c.create(), ControllerCreateOracle.class, a -> List.of(a.action()));
    private static final Family KEYED_PRODUCE = bespoke("keyed Produce", a -> a instanceof ProduceKeyed, KeyedLogOracle.class, KeyedLogOracle::produces);

    private static final Family RAW_PRODUCE = bespoke("raw Produce", a -> a instanceof StartRawProduce, RawDisconnectOracle.class, a -> List.of(a.action()));
    private static final Family OVERLAPPING_INIT = bespoke("overlapping InitProducerID", a -> a instanceof AwaitTransactionInit || a instanceof ProbeSupersededTransaction, OverlappingInitOracle.class,
            a -> List.of(a.oldInit(), a.newInit(), a.probe()));

    // ---- data reads: ActorReadOracle ----------------------------------------------------------------------------------------------------------------------

    private static final Family READS = new Family() {
        @Override public String label() { return "data read"; }
        @Override public boolean declares(Action action) { return ActorReadAdmission.kind(action) != null; }
        /** A read states the records it must have returned; a read that restricts nothing is not a read the experiment needs. */
        @Override public boolean observedAllowed() { return false; }
        @Override public List<Statement> statements(List<? extends Assertion> assertions) {
            var out = new ArrayList<Statement>();
            for (var assertion : assertions) if (assertion instanceof ActorReadOracle o) for (var e : o.reads()) out.add(new Statement(e.action(), o, e));
            return out;
        }
        @Override public void shape(Context plan, PlannedAction planned, Statement statement, List<? extends Assertion> all) {
            if (plan.topic().isEmpty()) return;
            ActorReadAdmission.shape(plan.topic(), planned.id(), planned.action(), (ActorReadOracle.Expected) statement.body());
        }
        /** One independent witness answers one window: two windows that name the same witness would be compared with a log that is the other's. */
        @Override public void whole(Context plan, List<? extends Assertion> assertions) {
            var named = new java.util.HashSet<String>();
            for (var planned : plan.actions())
                if (planned.action() instanceof ReadValuesWindow w && !w.logWitness().isEmpty())
                    require(named.add(w.logWitness()), "two windows name the log witness '" + w.logWitness() + "'");
        }
    };

    static final List<Family> ALL = List.of(WIRE, ANSWERS, READS, CLIENT_OPERATION, PARTITIONED_OFFSET, COORDINATOR_LOOKUP, COORDINATOR_INIT, GROUP_BINDING, BATCH_OFFSET,
            PROTOCOL_PROBE, SCOPED_TOPIC, SHARE_COORDINATOR, TOPIC_ID_FETCH, PRODUCER_IDENTITY, ACKS_PRODUCE, CONTROLLER_CREATE, KEYED_PRODUCE, RAW_PRODUCE, OVERLAPPING_INIT);
}
