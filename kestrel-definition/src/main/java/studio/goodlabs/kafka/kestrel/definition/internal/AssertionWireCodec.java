// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** The wire forms of the actor read and wire-response assertions and of the few identifiers they and a mutation name, shared by the host and the definition encoder. */
public final class AssertionWireCodec {
    private AssertionWireCodec() {}

    public static RemoteProto.ActorReadKind actorReadKind(ActorReadReport.Kind kind) {
        return switch (kind) {
            case READBACK -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK;
            case READ_TOPICS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_TOPICS;
            case READ_WINDOW -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_WINDOW;
            case NO_COMMITTED_RECORDS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_NO_COMMITTED_RECORDS;
        };
    }

    public static RemoteProto.ReadIsolation readIsolation(ReadIsolation isolation) {
        return isolation == ReadIsolation.READ_COMMITTED ? RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED
                : RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED;
    }

    public static RemoteProto.ActorReadAssertion actorReadAssertion(ActorReadOracle oracle, ActionRefs.Form form) {
        var wire = RemoteProto.ActorReadAssertion.newBuilder();
        for (var read : oracle.reads()) {
            var e = RemoteProto.ActorReadExpectation.newBuilder().setAction(ActionRefs.encode(read.action(),form)).setKind(actorReadKind(read.kind())).setIsolation(readIsolation(read.isolation()));
            if (read instanceof ActorReadOracle.Prefix prefix) {
                for (var topic : prefix.topics()) {
                    var t = RemoteProto.ActorTopicPrefix.newBuilder().setTopic(topic.topic());
                    for (var r : topic.records()) {
                        var record = RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(r.partition()).setOffset(r.offset()).setValue(r.value());
                        if (r.key() != null) record.setKey(r.key());
                        t.addRecords(record);
                    }
                    e.addTopics(t);
                }
            } else if (read instanceof ActorReadOracle.Window window) {
                e.setTopic(window.topic()).setPartition(window.partition()).addAllValues(window.values());
            }
            wire.addReads(e);
        }
        return wire.build();
    }

    public static RemoteProto.ClientOperationAssertion clientOperationAssertion(ClientOperationOracle oracle, ActionRefs.Form form) {
        var wire = RemoteProto.ClientOperationAssertion.newBuilder();
        for (var expected : oracle.operations()) {
            wire.addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ActionRefs.encode(expected.action().id(), form))
                    .setOutcome(expected.outcome() == ClientOperationOracle.Outcome.ACKNOWLEDGED
                            ? RemoteProto.ClientOperationOutcome.CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED
                            : RemoteProto.ClientOperationOutcome.CLIENT_OPERATION_OUTCOME_FAILED));
        }
        return wire.build();
    }

    /** The oracle a wire assertion states; an unspecified or unknown outcome is malformed, never a default. */
    public static ClientOperationOracle clientOperationOracle(RemoteProto.ClientOperationAssertion wire) {
        var operations = new java.util.ArrayList<ClientOperationOracle.Expected>();
        for (var e : wire.getOperationsList()) {
            var outcome = switch (e.getOutcome()) {
                case CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED -> ClientOperationOracle.Outcome.ACKNOWLEDGED;
                case CLIENT_OPERATION_OUTCOME_FAILED -> ClientOperationOracle.Outcome.FAILED;
                default -> throw new IllegalArgumentException("a client operation assertion must state the outcome it requires");
            };
            operations.add(new ClientOperationOracle.Expected(new ActionRef(ActionRefs.idOf(e.getAction())), outcome));
        }
        return new ClientOperationOracle(operations);
    }

    public static RemoteProto.ActorWireKind actorWireKind(ActorWireReport.Kind kind) {
        return switch (kind) {
            case PRODUCE -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE;
            case LIST_OFFSET -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_LIST_OFFSET;
            case PARTITION_READ -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PARTITION_READ;
            case GROUP -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_GROUP;
            case TRANSACTION -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_TRANSACTION;
            case ROUTING -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_ROUTING;
        };
    }

    public static RemoteProto.ActorWireAssertion actorWireAssertion(ActorWireOracle oracle, ActionRefs.Form form) {
        var wire = RemoteProto.ActorWireAssertion.newBuilder();
        for (var expected : oracle.responses()) {
            var e = RemoteProto.ActorWireExpectation.newBuilder().setAction(ActionRefs.encode(expected.action(),form)).setKind(actorWireKind(expected.kind()))
                    .setMatch(switch (expected.match()) {
                        case EXACT -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT;
                        case NONZERO -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_NONZERO;
                        case ANY -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_ANY;
                    }).addAllErrorCodes(expected.errors());
            expected.offset().ifPresent(e::setOffset);
            wire.addResponses(e);
        }
        for (var d : oracle.distinct()) {
            wire.addDistinctIdentities(RemoteProto.ActorWireDistinctIdentity.newBuilder().setLater(ActionRefs.encode(d.later().id(), form)).setEarlier(ActionRefs.encode(d.earlier().id(), form)));
        }
        return wire.build();
    }

    private static RemoteProto.TopicPartitionRef partitionRef(studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition p) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(p.topic()).setPartition(p.partition()).build();
    }

    private static RemoteProto.MetadataPartitionExpectation metadataPartition(ActionAnswerOracle.MetadataPartition p) {
        var x = RemoteProto.MetadataPartitionExpectation.newBuilder().setPartition(p.partition()).setErrorCode(p.error())
                .addAllRequiredReplicas(p.requiredReplicas()).addAllRequiredOfflineReplicas(p.requiredOfflineReplicas());
        p.leader().ifPresent(x::setLeader);
        return x.build();
    }

    /** What the definition requires of the answer to each client operation, in the wire form (feature scenario.action-answers.v1). */
    public static RemoteProto.ActionAnswerAssertion actionAnswerAssertion(ActionAnswerOracle oracle, ActionRefs.Form form) {
        var wire = RemoteProto.ActionAnswerAssertion.newBuilder();
        for (var answer : oracle.answers()) {
            var a = RemoteProto.ActionAnswer.newBuilder().setAction(ActionRefs.encode(answer.action(), form));
            if (answer instanceof ActionAnswerOracle.ListOffset x) a.setListOffset(x.offset());
            else if (answer instanceof ActionAnswerOracle.EpochEndOffset x) a.setEpochEndOffset(x.endOffset());
            else if (answer instanceof ActionAnswerOracle.MemberError x) a.setMemberError(x.error());
            else if (answer instanceof ActionAnswerOracle.OffsetCommit x) a.setOffsetCommitError(x.error());
            else if (answer instanceof ActionAnswerOracle.OffsetFetch x) a.setOffsetFetch(RemoteProto.OffsetFetchAnswer.newBuilder().setError(x.error()).setOffset(x.offset()));
            else if (answer instanceof ActionAnswerOracle.CommitAttempt x) {
                var c = RemoteProto.CommitAttemptAnswer.newBuilder().setResult(x.result() == ActionAnswerOracle.CommitResult.REFUSED
                        ? RemoteProto.CommitResult.COMMIT_RESULT_REFUSED : RemoteProto.CommitResult.COMMIT_RESULT_SUCCEEDED);
                x.error().ifPresent(c::setError);
                a.setCommitAttempt(c);
            } else if (answer instanceof ActionAnswerOracle.ConsumerErrors x) {
                var c = RemoteProto.ConsumerErrorsAnswer.newBuilder().setNonRetriable(x.nonRetriable());
                x.error().ifPresent(c::setError);
                a.setConsumerErrors(c);
            } else if (answer instanceof ActionAnswerOracle.Throttle x) {
                var c = RemoteProto.ThrottleAnswer.newBuilder();
                x.millis().ifPresent(c::setMillis);
                a.setThrottle(c);
            } else if (answer instanceof ActionAnswerOracle.TopicVerdicts x) {
                var c = RemoteProto.TopicVerdictsAnswer.newBuilder();
                for (var v : x.verdicts()) {
                    var t = RemoteProto.TopicVerdictAnswer.newBuilder().setTopic(v.topic()).setError(v.error());
                    v.configValue().ifPresent(t::setConfigValue);
                    c.addVerdicts(t);
                }
                a.setTopicVerdicts(c);
            } else if (answer instanceof ActionAnswerOracle.Metadata x) {
                var c = RemoteProto.MetadataAnswer.newBuilder().setTopicError(x.topicError()).addAllAbsentBrokers(x.absentBrokers());
                for (var p : x.partitions()) c.addPartitions(metadataPartition(p));
                a.setMetadata(c);
            } else if (answer instanceof ActionAnswerOracle.ProduceAttempt x) {
                a.setProduceAttempt(RemoteProto.ProduceAttemptAnswer.newBuilder()
                        .setOutcome(RemoteProto.ProducerAttemptOutcome.valueOf("PRODUCER_ATTEMPT_OUTCOME_" + x.outcome().name()))
                        .addAllErrorCodes(x.errorCodes().stream().sorted().toList()));
            } else if (answer instanceof ActionAnswerOracle.BatchProduce x) {
                var c = RemoteProto.BatchProduceAnswer.newBuilder();
                for (var e : x.entities()) c.addEntities(RemoteProto.BatchProduceEntityAnswer.newBuilder().setEntity(partitionRef(e.entity())).addAllErrors(e.errors().stream().sorted().toList()));
                a.setBatchProduce(c);
            } else if (answer instanceof ActionAnswerOracle.AllAcknowledged) {
                a.setAllAcknowledged(RemoteProto.ActionOutcomeAnswer.getDefaultInstance());
            } else if (answer instanceof ActionAnswerOracle.NoCompletion) {
                a.setNoCompletion(RemoteProto.ActionOutcomeAnswer.getDefaultInstance());
            } else if (answer instanceof ActionAnswerOracle.OffsetStaged) {
                a.setOffsetStaged(RemoteProto.ActionOutcomeAnswer.getDefaultInstance());
            } else if (answer instanceof ActionAnswerOracle.PipelineQuiet) {
                a.setPipelineQuiet(RemoteProto.ActionOutcomeAnswer.getDefaultInstance());
            } else if (answer instanceof ActionAnswerOracle.FeatureLevel x) {
                a.setFeatureLevel(RemoteProto.FeatureLevelAnswer.newBuilder().setLevel(x.level()));
            } else if (answer instanceof ActionAnswerOracle.TimedProduce x) {
                var c = RemoteProto.TimedProduceAnswer.newBuilder().setMinimumMillis(x.minimumMillis());
                x.maximumExclusiveMillis().ifPresent(c::setMaximumExclusiveMillis);
                x.throttleMillis().ifPresent(c::setThrottleMillis);
                a.setTimedProduce(c);
            } else if (answer instanceof ActionAnswerOracle.ResolutionAbort x) {
                a.setResolutionAbort(RemoteProto.ResolutionAbortAnswer.newBuilder().setMustAbortCleanly(x.mustAbortCleanly()));
            } else if (answer instanceof ActionAnswerOracle.KeyedDestinations x) {
                a.setKeyedDestinations(RemoteProto.KeyedDestinationsAnswer.newBuilder().addAllPartitions(x.partitions()));
            } else if (answer instanceof ActionAnswerOracle.StableOffset x) {
                var c = RemoteProto.StableOffsetAnswer.newBuilder().setPartitionError(x.partitionError());
                x.offset().ifPresent(c::setOffset);
                a.setStableOffset(c);
            } else if (answer instanceof ActionAnswerOracle.Observed) {
                a.setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance());
            } else throw new IllegalStateException("unsupported action answer " + answer);
            wire.addAnswers(a);
        }
        return wire.build();
    }

    /** The definition's answers, from the wire form; an answer that states no kind, or a value its kind cannot have, is refused. */
    public static ActionAnswerOracle actionAnswerOracle(RemoteProto.ActionAnswerAssertion wire) {
        var answers = new java.util.ArrayList<ActionAnswerOracle.Answer>();
        for (var a : wire.getAnswersList()) {
            var action = new ActionRef(ActionRefs.idOf(a.getAction()));
            answers.add(switch (a.getAnswerCase()) {
                case LIST_OFFSET -> new ActionAnswerOracle.ListOffset(action, a.getListOffset());
                case EPOCH_END_OFFSET -> new ActionAnswerOracle.EpochEndOffset(action, a.getEpochEndOffset());
                case MEMBER_ERROR -> new ActionAnswerOracle.MemberError(action, a.getMemberError());
                case OFFSET_COMMIT_ERROR -> new ActionAnswerOracle.OffsetCommit(action, a.getOffsetCommitError());
                case OFFSET_FETCH -> new ActionAnswerOracle.OffsetFetch(action, a.getOffsetFetch().getError(), a.getOffsetFetch().getOffset());
                case COMMIT_ATTEMPT -> {
                    var c = a.getCommitAttempt();
                    var result = switch (c.getResult()) {
                        case COMMIT_RESULT_REFUSED -> ActionAnswerOracle.CommitResult.REFUSED;
                        case COMMIT_RESULT_SUCCEEDED -> ActionAnswerOracle.CommitResult.SUCCEEDED;
                        default -> throw new IllegalArgumentException("a commit attempt answer must state whether the commit was refused or succeeded");
                    };
                    yield new ActionAnswerOracle.CommitAttempt(action, result, c.hasError() ? java.util.OptionalInt.of(c.getError()) : java.util.OptionalInt.empty());
                }
                case CONSUMER_ERRORS -> {
                    var c = a.getConsumerErrors();
                    yield new ActionAnswerOracle.ConsumerErrors(action, c.hasError() ? java.util.OptionalInt.of(c.getError()) : java.util.OptionalInt.empty(), c.getNonRetriable());
                }
                case THROTTLE -> new ActionAnswerOracle.Throttle(action, a.getThrottle().hasMillis() ? java.util.OptionalInt.of(a.getThrottle().getMillis()) : java.util.OptionalInt.empty());
                case TOPIC_VERDICTS -> new ActionAnswerOracle.TopicVerdicts(action, a.getTopicVerdicts().getVerdictsList().stream().map(v ->
                        new ActionAnswerOracle.TopicVerdict(v.getTopic(), v.getError(), v.hasConfigValue() ? java.util.Optional.of(v.getConfigValue()) : java.util.Optional.empty())).toList());
                case METADATA -> {
                    var m = a.getMetadata();
                    yield new ActionAnswerOracle.Metadata(action, m.getTopicError(), m.getPartitionsList().stream().map(p -> {
                        if (!p.hasErrorCode()) throw new IllegalArgumentException("a Metadata partition answer states its error");
                        return new ActionAnswerOracle.MetadataPartition(p.getPartition(), p.getErrorCode(),
                                p.hasLeader() ? java.util.OptionalInt.of(p.getLeader()) : java.util.OptionalInt.empty(), p.getRequiredReplicasList(), p.getRequiredOfflineReplicasList());
                    }).toList(), m.getAbsentBrokersList());
                }
                case PRODUCE_ATTEMPT -> {
                    var p = a.getProduceAttempt();
                    if (p.getOutcome() == RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_UNSPECIFIED || p.getOutcome() == RemoteProto.ProducerAttemptOutcome.UNRECOGNIZED)
                        throw new IllegalArgumentException("a Produce attempt answer must state its outcome");
                    yield new ActionAnswerOracle.ProduceAttempt(action,
                            ActionAnswerOracle.AttemptOutcome.valueOf(p.getOutcome().name().substring("PRODUCER_ATTEMPT_OUTCOME_".length())), java.util.Set.copyOf(p.getErrorCodesList()));
                }
                case OBSERVED_ONLY -> new ActionAnswerOracle.Observed(action);
                case ALL_ACKNOWLEDGED -> new ActionAnswerOracle.AllAcknowledged(action);
                case NO_COMPLETION -> new ActionAnswerOracle.NoCompletion(action);
                case OFFSET_STAGED -> new ActionAnswerOracle.OffsetStaged(action);
                case PIPELINE_QUIET -> new ActionAnswerOracle.PipelineQuiet(action);
                case FEATURE_LEVEL -> new ActionAnswerOracle.FeatureLevel(action, a.getFeatureLevel().getLevel());
                case TIMED_PRODUCE -> {
                    var t = a.getTimedProduce();
                    yield new ActionAnswerOracle.TimedProduce(action, t.getMinimumMillis(), t.hasMaximumExclusiveMillis() ? java.util.OptionalInt.of(t.getMaximumExclusiveMillis()) : java.util.OptionalInt.empty(),
                            t.hasThrottleMillis() ? java.util.OptionalInt.of(t.getThrottleMillis()) : java.util.OptionalInt.empty());
                }
                case RESOLUTION_ABORT -> new ActionAnswerOracle.ResolutionAbort(action, a.getResolutionAbort().getMustAbortCleanly());
                case KEYED_DESTINATIONS -> new ActionAnswerOracle.KeyedDestinations(action, a.getKeyedDestinations().getPartitionsList());
                case STABLE_OFFSET -> new ActionAnswerOracle.StableOffset(action, a.getStableOffset().getPartitionError(),
                        a.getStableOffset().hasOffset() ? java.util.OptionalLong.of(a.getStableOffset().getOffset()) : java.util.OptionalLong.empty());
                case BATCH_PRODUCE -> new ActionAnswerOracle.BatchProduce(action, a.getBatchProduce().getEntitiesList().stream().map(e -> {
                    if (!e.hasEntity()) throw new IllegalArgumentException("a batched Produce answer names its entity");
                    return new ActionAnswerOracle.EntityErrors(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(e.getEntity().getTopic(), e.getEntity().getPartition()), java.util.Set.copyOf(e.getErrorsList()));
                }).toList());
                case ANSWER_NOT_SET -> throw new IllegalArgumentException("an action answer states no answer");
            });
        }
        return new ActionAnswerOracle(answers);
    }

    public static List<RemoteProto.ScopedTopicVerdict> scopedTopicVerdicts(Map<String,Integer> values){return new TreeMap<>(values).entrySet().stream().map(e->RemoteProto.ScopedTopicVerdict.newBuilder().setTopic(e.getKey()).setErrorCode(e.getValue()).build()).toList();}

    public static SaslMechanism saslMechanism(RemoteProto.SaslMechanismSpec wire) {
        switch (wire) {
            case SASL_MECHANISM_SPEC_PLAIN:
                return SaslMechanism.PLAIN;
            case SASL_MECHANISM_SPEC_SCRAM_SHA_256:
                return SaslMechanism.SCRAM_SHA_256;
            case SASL_MECHANISM_SPEC_SCRAM_SHA_512:
                return SaslMechanism.SCRAM_SHA_512;
            default:
                throw new IllegalArgumentException("a SASL user states a mechanism this host knows");
        }
    }
}
