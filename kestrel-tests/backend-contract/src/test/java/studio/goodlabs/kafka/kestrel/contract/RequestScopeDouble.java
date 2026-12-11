// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * A test double of the request-scope capabilities of slice 2 (#56) for the contracts that so far had only Go negative controls
 * ({@code negative-controls.sh}): the broker predicate ({@link BrokerPredicateContract}), the move of one group's or transaction's
 * coordinator ({@link CoordinatorMoveContract}), the error codes a client does not report as what they are
 * ({@link RawErrorCodeContract}) and the composition of a typed error with a response patch on one request
 * ({@link ResponsePatchContract}). The session plumbing (arming, replay, delivery, stamps) is {@link ObservingBackend}'s; the model of
 * brokers, rule matching and counting, coordinators, commits and groups is this class's, and each {@code Flaw} departs from it in
 * exactly one way. A flaw is only the test of a contract when the contract fails it: the bites tests say so and also require that the
 * flawless double really ran the contract test (a skipped test is not a pass).
 */
final class RequestScopeDouble implements ClusterBackend {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }


    enum BrokerFlaw {
        NONE,
        /** The rule matches the requests of every broker. */
        IGNORES_THE_BROKER,
        /** A request of another broker is counted towards the rule's occurrence although it is not acted on. */
        COUNTS_OTHER_BROKERS_REQUESTS,
        /** A request of another broker is recorded as matched although it is answered genuinely. */
        RECORDS_A_MATCH_FOR_OTHER_BROKERS,
        /** The rule on broker b acts on the requests of broker b + 1. */
        MATCHES_THE_NEXT_BROKER
    }

    enum RawFlaw {
        NONE,
        /** The answer carries 0 where the rule's code was. */
        ANSWER_CODE_LOST,
        /** The code -1 is worded as 1 on the wire. */
        MINUS_ONE_ANSWERED_AS_ANOTHER_CODE,
        /** The request that was answered with the error is applied all the same. */
        REQUEST_STILL_APPLIED,
        /** The rule answers every request from its occurrence on. */
        FIRES_EVERY_TIME,
        /** The fault is applied but never recorded. */
        NOT_RECORDED,
        /** The fault is recorded at the phase after the request was applied. */
        WRONG_PHASE
    }

    enum MoveFlaw {
        NONE,
        /** The move is the global redistribution: every key's coordinator moves. */
        MOVES_EVERY_KEY,
        /** A move without a destination leaves the key where it was. */
        NEXT_BROKER_IS_THE_SAME_BROKER,
        /** A named destination is ignored: the next broker is chosen. */
        DESTINATION_IGNORED,
        /** A destination that already coordinates the key is accepted. */
        SAME_DESTINATION_ACCEPTED,
        /** A broker the cluster does not have is accepted. */
        UNKNOWN_BROKER_ACCEPTED,
        /** A move to a broker the cluster does not have is refused, and moves the key all the same. */
        REFUSED_MOVE_STILL_MOVES
    }

    enum ComposeFlaw {
        NONE,
        /** An error armed first answers alone: the patch armed after it is dropped. */
        PATCH_DROPPED_WHEN_THE_ERROR_IS_FIRST,
        /** A patch armed first answers alone: the error armed after it is dropped. */
        ERROR_DROPPED_WHEN_THE_PATCH_IS_FIRST,
        /** Two patches both act (the rule of the earliest armed alone is not kept). */
        TWO_PATCHES_BOTH_ACT,
        /** Two errors both act. */
        TWO_ERRORS_BOTH_ACT,
        /** The patch of a composed answer is applied but not recorded as applied. */
        COMPOSED_PATCH_NOT_RECORDED
    }

    private final ObservingBackend inner;
    private final BrokerFlaw brokerFlaw;
    private final RawFlaw rawFlaw;
    private final MoveFlaw moveFlaw;
    private final ComposeFlaw composeFlaw;
    /** The API a broker or raw-code flaw departs on (0: every API), so each cell of a contract can be shown to bite alone. */
    private final int flawApi;
    private final Map<String, Model> models = new ConcurrentHashMap<>();

    RequestScopeDouble(Set<CapabilityId> advertised, BrokerFlaw brokerFlaw, RawFlaw rawFlaw, MoveFlaw moveFlaw, ComposeFlaw composeFlaw) {
        this(advertised, brokerFlaw, rawFlaw, moveFlaw, composeFlaw, 0);
    }

    RequestScopeDouble(Set<CapabilityId> advertised, BrokerFlaw brokerFlaw, RawFlaw rawFlaw, MoveFlaw moveFlaw, ComposeFlaw composeFlaw,
            int flawApi) {
        this.flawApi = flawApi;
        this.inner = new ObservingBackend(advertised, 256, ObservingBackend.Flaw.NONE);
        this.brokerFlaw = brokerFlaw;
        this.rawFlaw = rawFlaw;
        this.moveFlaw = moveFlaw;
        this.composeFlaw = composeFlaw;
    }

    /** This double on time a test controls, observation waits bounded on it (see {@link ObservingBackend#withLogicalObservationDeadlines}). */
    RequestScopeDouble onLogicalTime(studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time) {
        inner.withVirtualTime(time).withLogicalObservationDeadlines();
        return this;
    }

    /** The double whose sessions this wraps: what the runner watches for work in flight and for work left scheduled. */
    ObservingBackend inner() {
        return inner;
    }

    @Override
    public BackendCapabilities capabilities() {
        return inner.capabilities();
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        return inner.preflight(spec, required);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        ClusterSession session = inner.start(spec);
        Model model = new Model(inner.scribe(session));
        models.put(session.id().value(), model);
        return (ClusterSession) Proxy.newProxyInstance(
                ClusterSession.class.getClassLoader(), new Class<?>[] {ClusterSession.class, ObservationClock.class}, (proxy, method, args) -> {
                    try {
                        if (method.getName().equals("mutations") && method.getParameterCount() == 0) {
                            ClusterMutationPort delegate = session.mutations();
                            return (ClusterMutationPort) mutation -> {
                                if (mutation instanceof ClusterMutation.SetFollowers) {
                                    return; // the double's brokers serve the leader and the named followers alike
                                }
                                if (mutation instanceof ClusterMutation.MoveGroupCoordinator move) {
                                    model.move(model.groupCoordinators, move.group(), move.destination());
                                } else if (mutation instanceof ClusterMutation.MoveTransactionCoordinator move) {
                                    model.move(model.transactionCoordinators, move.transactionalId(), move.destination());
                                } else {
                                    delegate.execute(mutation);
                                }
                            };
                        }
                        if (method.getName().equals("state") && method.getParameterCount() == 0) {
                            return (studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort) model::snapshot;
                        }
                        return method.invoke(session, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private Model model(ClusterSession session) {
        return models.get(session.id().value());
    }

    // --- what the test classes of the contracts are given ---

    BrokerPredicateContract.BrokerTraffic brokerTraffic() {
        return new BrokerPredicateContract.BrokerTraffic() {
            @Override
            public int fetch(ClusterSession session, int broker) {
                return model(session).serve(1, broker, "", () -> { });
            }

            @Override
            public int produce(ClusterSession session, int broker) {
                return model(session).serve(0, broker, "", () -> model(session).log++);
            }

            @Override
            public int findCoordinator(ClusterSession session, int broker) {
                return model(session).serve(10, broker, "", () -> { });
            }

            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return model(session).scribe.lastRecorded();
            }
        };
    }

    ClusterMutationContract.LeaderView leaderView() {
        return (session, partition) -> 1; // not broker 0, so a predicate that reads "the first broker" is not the leader's by luck
    }

    RawErrorCodeContract.RawErrorTraffic rawErrorTraffic() {
        return new RawErrorCodeContract.RawErrorTraffic() {
            @Override
            public int joinGroup(ClusterSession session, String group) {
                return model(session).serve(11, 0, group, () -> model(session).groups.add(group));
            }

            @Override
            public int offsetCommit(ClusterSession session, String group) {
                return model(session).serve(8, 0, group, () -> model(session).commits.computeIfAbsent(group, g -> new HashMap<>())
                        .put(new TopicPartition("contract-topic", 0), 7L));
            }

            @Override
            public int fetch(ClusterSession session) {
                return model(session).serve(1, 0, "", () -> { });
            }

            @Override
            public java.util.List<RawErrorCodeContract.InitProducerIdAnswer> initProducerIdTwice(ClusterSession session) {
                int first = model(session).serve(22, 0, "", () -> { });
                int second = model(session).serve(22, 0, "", () -> { });
                return java.util.List.of(
                        new RawErrorCodeContract.InitProducerIdAnswer(RawErrorCodeContract.INITPID_FIRST_CORRELATION, first, first == 0 ? 1000 : -1, first == 0 ? 0 : -1),
                        new RawErrorCodeContract.InitProducerIdAnswer(RawErrorCodeContract.INITPID_FIRST_CORRELATION + 1, second, second == 0 ? 1000 : -1, second == 0 ? 0 : -1));
            }
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return model(session).scribe.lastRecorded();
            }
        };
    }

    CoordinatorRehashContract.CoordinatorView coordinatorView() {
        return new CoordinatorRehashContract.CoordinatorView() {
            @Override
            public int coordinatorOf(ClusterSession session, String group) {
                return model(session).coordinator(model(session).groupCoordinators, group);
            }

            @Override
            public int coordinatorOfTransaction(ClusterSession session, String transactionalId) {
                return model(session).coordinator(model(session).transactionCoordinators, transactionalId);
            }
        };
    }

    ResponsePatchContract.PatchTraffic patchTraffic() {
        return new ResponsePatchContract.PatchTraffic() {
            @Override
            public long lastRecordedSequence(ClusterSession session) {
                return model(session).scribe.lastRecorded();
            }

            @Override
            public ResponsePatchContract.MetadataAnswer metadata(ClusterSession session, int broker) {
                throw new AssertionError("the double answers the composition of Produce answers only");
            }

            @Override
            public int produceThrottleMillis(ClusterSession session) {
                throw new AssertionError("the double answers the composition of Produce answers only");
            }

            @Override
            public Map<String, String> reported(ClusterSession session, int api, String topic) {
                if (api != 0) {
                    throw new AssertionError("the double reports nothing of API " + api);
                }
                return model(session).reportedProduce();
            }
        };
    }

    // --- the model of one session ---

    private final class Model {

        final ObservingBackend.Scribe scribe;
        long connections;
        long log;
        int epoch;
        final Map<String, Integer> groupCoordinators = new HashMap<>();
        final Map<String, Integer> transactionCoordinators = new HashMap<>();
        final Set<String> groups = new HashSet<>();
        final Map<String, Map<TopicPartition, Long>> commits = new HashMap<>();
        final Map<studio.goodlabs.kafka.kestrel.domain.fault.RuleId, Integer> counts = new HashMap<>();

        Model(ObservingBackend.Scribe scribe) {
            this.scribe = scribe;
        }

        // coordinators: a key is coordinated by the broker its hash names, unless it was moved

        int coordinator(Map<String, Integer> moved, String key) {
            synchronized (this) {
                return moved.getOrDefault(key, Math.floorMod(key.hashCode() + epoch, 3));
            }
        }

        void move(Map<String, Integer> moved, String key, Optional<studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId> destination) {
            synchronized (this) {
                int from = coordinator(moved, key);
                int to = destination.map(b -> b.value()).orElse((from + 1) % 3);
                if (destination.isPresent() && moveFlaw == MoveFlaw.DESTINATION_IGNORED) {
                    to = (from + 1) % 3;
                }
                if (destination.isEmpty() && moveFlaw == MoveFlaw.NEXT_BROKER_IS_THE_SAME_BROKER) {
                    to = from;
                }
                boolean unknown = to < 0 || to > 2;
                if (unknown && moveFlaw != MoveFlaw.UNKNOWN_BROKER_ACCEPTED) {
                    if (moveFlaw == MoveFlaw.REFUSED_MOVE_STILL_MOVES) {
                        moved.put(key, to);
                    }
                    throw new BackendError.NotFound("no broker " + to);
                }
                if (to == from && destination.isPresent() && moveFlaw != MoveFlaw.SAME_DESTINATION_ACCEPTED) {
                    throw new BackendError.InvalidArgument("broker " + to + " already coordinates " + key);
                }
                moved.put(key, to);
                if (moveFlaw == MoveFlaw.MOVES_EVERY_KEY) {
                    epoch++; // every key that was not named is rehashed
                }
            }
        }

        // request scope: one request of an API, the rules that select it, its answer and its events

        int serve(int api, int broker, String group, Runnable effect) {
            BrokerFlaw brokerFlaw = flawApi == 0 || flawApi == api ? RequestScopeDouble.this.brokerFlaw : BrokerFlaw.NONE;
            RawFlaw rawFlaw = flawApi == 0 || flawApi == api ? RequestScopeDouble.this.rawFlaw : RawFlaw.NONE;
            long number = scribe.nextRequest();
            long connection;
            synchronized (this) {
                connection = ++connections;
            }
            RequestId request = new RequestId("req-" + number);
            EventId observed = scribe.observed(request, new KafkaApiKey((short) api), broker, connection);
            FaultRule acting = null;
            EventId actingMatch = null;
            for (FaultRule rule : scribe.armed()) {
                if (!(rule.action() instanceof RuleAction.ReturnError) || rule.selector().api().value() != api) {
                    continue;
                }
                boolean onThisBroker = rule.selector().broker().isEmpty() || brokerFlaw == BrokerFlaw.IGNORES_THE_BROKER
                        || (brokerFlaw == BrokerFlaw.MATCHES_THE_NEXT_BROKER
                                ? broker == (rule.selector().broker().get() + 1) % 3
                                : rule.selector().broker().get() == broker);
                if (!onThisBroker && brokerFlaw != BrokerFlaw.COUNTS_OTHER_BROKERS_REQUESTS
                        && brokerFlaw != BrokerFlaw.RECORDS_A_MATCH_FOR_OTHER_BROKERS) {
                    continue;
                }
                int count;
                synchronized (this) {
                    count = counts.merge(rule.id(), 1, Integer::sum);
                }
                int nth = rule.selector().occurrence().nth();
                boolean due = count == nth || (rawFlaw == RawFlaw.FIRES_EVERY_TIME && count >= nth);
                if (!due) {
                    continue;
                }
                if (!onThisBroker) {
                    if (brokerFlaw == BrokerFlaw.RECORDS_A_MATCH_FOR_OTHER_BROKERS) {
                        scribe.matched(rule, request, observed);
                    }
                    continue;
                }
                EventId match = scribe.matched(rule, request, observed);
                if (acting == null) {
                    acting = rule;
                    actingMatch = match;
                }
            }
            EventId cause = observed;
            int code = 0;
            if (acting != null) {
                int asked = ((RuleAction.ReturnError) acting.action()).error().value();
                code = rawFlaw == RawFlaw.ANSWER_CODE_LOST ? 0 : rawFlaw == RawFlaw.MINUS_ONE_ANSWERED_AS_ANOTHER_CODE && asked == -1 ? 1 : asked;
                if (rawFlaw != RawFlaw.NOT_RECORDED) {
                    cause = scribe.applied(acting, request, rawFlaw == RawFlaw.WRONG_PHASE
                            ? RequestPhase.AFTER_APPLY_BEFORE_RESPONSE : RequestPhase.BEFORE_APPLY, actingMatch);
                }
                if (rawFlaw == RawFlaw.REQUEST_STILL_APPLIED) {
                    effect.run();
                }
            } else {
                effect.run();
            }
            scribe.written(request, connection, cause, code);
            return code;
        }

        // composition: the answer of one Produce, its error and its throttle, with every rule that selects it

        Map<String, String> reportedProduce() {
            long number = scribe.nextRequest();
            long connection;
            synchronized (this) {
                connection = ++connections;
            }
            RequestId request = new RequestId("req-" + number);
            EventId observed = scribe.observed(request, new KafkaApiKey((short) 0), 0, connection);
            List<FaultRule> matched = new java.util.ArrayList<>();
            for (FaultRule rule : scribe.armed()) {
                if (rule.selector().api().value() != 0) {
                    continue;
                }
                int count;
                synchronized (this) {
                    count = counts.merge(rule.id(), 1, Integer::sum);
                }
                if (count == rule.selector().occurrence().nth()) {
                    matched.add(rule);
                    scribe.matched(rule, request, observed);
                }
            }
            List<FaultRule> errors = matched.stream().filter(r -> r.action() instanceof RuleAction.ReturnError).toList();
            List<FaultRule> patches = matched.stream().filter(r -> r.action() instanceof RuleAction.PatchResponse).toList();
            List<FaultRule> acting = new java.util.ArrayList<>();
            boolean compose = !errors.isEmpty() && !patches.isEmpty();
            boolean errorFirst = compose && matched.get(0) == errors.get(0);
            if (compose && composeFlaw == ComposeFlaw.PATCH_DROPPED_WHEN_THE_ERROR_IS_FIRST && errorFirst
                    || compose && composeFlaw == ComposeFlaw.ERROR_DROPPED_WHEN_THE_PATCH_IS_FIRST && !errorFirst) {
                compose = false;
            }
            if (compose) {
                acting.add(errors.get(0));
                acting.add(patches.get(0));
            } else if (!matched.isEmpty()) {
                if (composeFlaw == ComposeFlaw.TWO_PATCHES_BOTH_ACT && matched.get(0).action() instanceof RuleAction.PatchResponse) {
                    acting.addAll(patches);
                } else if (composeFlaw == ComposeFlaw.TWO_ERRORS_BOTH_ACT && matched.get(0).action() instanceof RuleAction.ReturnError) {
                    acting.addAll(errors);
                } else {
                    acting.add(matched.get(0));
                }
            }
            String error = "0";
            String throttle = "0";
            EventId cause = observed;
            for (FaultRule rule : acting) {
                if (rule.action() instanceof RuleAction.ReturnError e) {
                    error = Integer.toString(e.error().value());
                    cause = scribe.applied(rule, request, RequestPhase.BEFORE_APPLY, observed);
                } else {
                    for (ResponsePatch patch : ((RuleAction.PatchResponse) rule.action()).patches()) {
                        if (patch instanceof ResponsePatch.SetThrottle set) {
                            throttle = Integer.toString(set.millis());
                        }
                    }
                    if (!(compose && composeFlaw == ComposeFlaw.COMPOSED_PATCH_NOT_RECORDED)) {
                        cause = scribe.applied(rule, request, RequestPhase.BEFORE_SEND, observed);
                    }
                }
            }
            scribe.written(request, connection, cause);
            Map<String, String> reported = new java.util.LinkedHashMap<>();
            reported.put("partitionError", error);
            reported.put("throttle", throttle);
            return reported;
        }

        // the state witness: the commits and the groups the requests applied

        StateSnapshot snapshot(studio.goodlabs.kafka.kestrel.domain.state.StateRequest request) {
            StateQuery query = request.query();
            StateValue value;
            synchronized (this) {
                if (query instanceof StateQuery.CommittedOffsets committed) {
                    value = new StateValue.CommittedOffsetsValue(new HashMap<>(commits.getOrDefault(committed.group(), Map.of())));
                } else if (query instanceof StateQuery.GroupState group) {
                    boolean exists = groups.contains(group.group());
                    value = new StateValue.GroupStateValue(group.group(), exists, exists ? "Empty" : "", 0, List.of(), Optional.empty());
                } else {
                    throw new BackendError.NotFound("the double witnesses commits and groups only");
                }
            }
            return new StateSnapshot(query, new StateAnswer.Present(value), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED,
                    "request-scope double (in-memory model)");
        }
    }
}
