// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.Timestamp;
import java.time.Instant;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * An observed event as the remote API states it (ADR-0006, ADR-0017). Every typed field is set only when the backend
 * reported it: an absent field is "not reported", never a default. The remote messages mirror the event types and share
 * no message with the backend wire, so the two can change independently.
 */
final class RemoteEvents {

    private RemoteEvents() {}

    /** The ADR-0006 type of an event, in kebab case. */
    static String typeName(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RuleArmed) {
            return "rule-armed";
        } else if (event instanceof ScenarioEvent.RequestObserved) {
            return "request-observed";
        } else if (event instanceof ScenarioEvent.RuleMatched) {
            return "rule-matched";
        } else if (event instanceof ScenarioEvent.FaultApplied) {
            return "fault-applied";
        } else if (event instanceof ScenarioEvent.ResponseWritten) {
            return "response-written";
        } else if (event instanceof ScenarioEvent.ConnectionClosed) {
            return "connection-closed";
        } else if (event instanceof ScenarioEvent.ConnectionStalled) {
            return "connection-stalled";
        } else if (event instanceof ScenarioEvent.ControllerRequestDelegated) {
            return "controller-request-delegated";
        } else if (event instanceof ScenarioEvent.ControllerMoved) {
            return "controller-moved";
        } else if (event instanceof ScenarioEvent.ResponseSnapshotAcquired) {
            return "response-snapshot-acquired";
        } else if (event instanceof ScenarioEvent.RequestHoldResolved) {
            return "request-hold-resolved";
        } else if (event instanceof ScenarioEvent.ResponseWithheld) {
            return "response-withheld";
        } else if (event instanceof ScenarioEvent.ResponseReleased) {
            return "response-released";
        }
        throw new IllegalStateException("no remote type name for event " + event.getClass().getName());
    }

    private static Timestamp toWire(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    private static RemoteProto.ConnectionCloseReason toWire(ConnectionCloseReason reason) {
        switch (reason) {
            case FAULT:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_FAULT;
            case PEER:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_PEER;
            case SHUTDOWN:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_SHUTDOWN;
            case BROKER_REMOVED:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_REMOVED;
            case REFUSED:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED;
            case BROKER_UNAVAILABLE:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE;
            case BROKER_CRASHED:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_CRASHED;
            case CONNECTIONS_CLOSED:
                return RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED;
            default:
                throw new IllegalStateException("unmapped connection close reason " + reason);
        }
    }

    private static RemoteProto.RequestPhase toWire(RequestPhase phase) {
        switch (phase) {
            case BEFORE_APPLY:
                return RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY;
            case AFTER_APPLY_BEFORE_RESPONSE:
                return RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE;
            case BEFORE_SEND:
                return RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND;
            default:
                throw new IllegalStateException("unmapped request phase " + phase);
        }
    }

    static RemoteProto.ObservedEvent toWire(ScenarioEvent event) {
        RemoteProto.ObservedEvent.Builder builder = RemoteProto.ObservedEvent.newBuilder()
                .setEventId(event.eventId().value())
                .setSequence(event.sequence())
                .setTimestamp(toWire(event.timestamp()))
                .setType(typeName(event))
                .setCursor(Cursors.of(event.sequence() + 1));
        event.causedBy().ifPresent(cause -> builder.setCausedBy(cause.value()));
        if (event instanceof ScenarioEvent.RuleArmed e) {
            RemoteProto.ObservedEvent.RuleArmed.Builder armed =
                    RemoteProto.ObservedEvent.RuleArmed.newBuilder().setRuleId(e.ruleId().value());
            e.arming().ifPresent(armed::setArming);
            builder.setRuleArmed(armed);
        } else if (event instanceof ScenarioEvent.RequestObserved e) {
            RemoteProto.ObservedEvent.RequestObserved.Builder observed =
                    RemoteProto.ObservedEvent.RequestObserved.newBuilder()
                            .setRequestId(e.requestId().value())
                            .setApiKey(e.api().value())
                            .setApiVersion(e.version())
                            .setBroker(e.broker())
                            .setPartitionsTruncated(e.partitionsTruncated());
            for (PartitionReference partition : e.partitions()) {
                observed.addPartitions(toWire(partition));
            }
            e.producer().ifPresent(producer -> observed.setProducer(toWire(producer)));
            e.fetchSession().ifPresent(session -> observed.setFetchSession(RemoteProto.FetchSession.newBuilder()
                    .setSessionId(session.sessionId())
                    .setSessionEpoch(session.sessionEpoch())
                    .setForgottenPartitions(session.forgottenPartitions())));
            e.groupMember().ifPresent(group -> observed.setGroupMember(toWire(group)));
            e.requestBytes().ifPresent(observed::setRequestBytes);
            observed.setResponseAttributionUnknown(e.responseAttributionUnknown());
            e.connection().ifPresent(connection -> observed.setConnectionId(connection.value()));
            e.produceAcks().ifPresent(observed::setProduceAcks);
            if (!e.details().isEmpty()) {
                observed.setDetails(toWire(e.details()));
            }
            builder.setRequestObserved(observed);
        } else if (event instanceof ScenarioEvent.RuleMatched e) {
            RemoteProto.ObservedEvent.RuleMatched.Builder matched = RemoteProto.ObservedEvent.RuleMatched.newBuilder()
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value())
                    .setScopeKey(e.scopeKey());
            e.arming().ifPresent(matched::setArming);
            builder.setRuleMatched(matched);
        } else if (event instanceof ScenarioEvent.FaultApplied e) {
            RemoteProto.ObservedEvent.FaultApplied.Builder applied = RemoteProto.ObservedEvent.FaultApplied.newBuilder()
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value())
                    .setPhase(toWire(e.phase()))
                    .setActionKind(e.actionKind());
            e.arming().ifPresent(applied::setArming);
            // Typed fields are carried only when the backend reported them; absent stays absent on the wire.
            e.mechanism().ifPresent(m -> applied.setMechanism(RemoteProto.FaultMechanism.valueOf("FAULT_MECHANISM_" + m.name())));
            e.errorOrigin().ifPresent(o -> applied.setErrorOrigin(RemoteProto.FaultErrorOrigin.valueOf("FAULT_ERROR_ORIGIN_" + o.name())));
            builder.setFaultApplied(applied);
        } else if (event instanceof ScenarioEvent.ResponseWritten e) {
            RemoteProto.ObservedEvent.ResponseWritten.Builder written =
                    RemoteProto.ObservedEvent.ResponseWritten.newBuilder().setRequestId(e.requestId().value());
            e.error().ifPresent(error -> written.setErrorCode(error.value()));
            e.errors().ifPresent(errors -> written.setErrors(toWire(errors)));
            e.bytes().ifPresent(written::setResponseBytes);
            e.connection().ifPresent(connection -> written.setConnectionId(connection.value()));
            builder.setResponseWritten(written);
        } else if (event instanceof ScenarioEvent.ControllerRequestDelegated e) {
            builder.setControllerRequestDelegated(RemoteProto.ObservedEvent.ControllerRequestDelegated.newBuilder()
                    .setRequestId(e.requestId().value()).setApiKey(e.apiKey()).setFromBroker(e.fromBroker()).setToBroker(e.toBroker()));
        } else if (event instanceof ScenarioEvent.ControllerMoved e) {
            builder.setControllerMoved(RemoteProto.ObservedEvent.ControllerMoved.newBuilder()
                    .setFromBroker(e.fromBroker()).setToBroker(e.toBroker()));
        } else if (event instanceof ScenarioEvent.ResponseSnapshotAcquired e) {
            builder.setResponseSnapshotAcquired(RemoteProto.ObservedEvent.ResponseSnapshotAcquired.newBuilder()
                    .setSnapshot(e.snapshot()).setApiKey(e.apiKey()).setApiVersion(e.apiVersion()));
        } else if (event instanceof ScenarioEvent.ConnectionStalled e) {
            RemoteProto.ObservedEvent.ConnectionStalled.Builder stalled =
                    RemoteProto.ObservedEvent.ConnectionStalled.newBuilder().setRuleId(e.ruleId().value());
            e.connection().ifPresent(connection -> stalled.setConnectionId(connection.value()));
            builder.setConnectionStalled(stalled);
        } else if (event instanceof ScenarioEvent.ConnectionClosed e) {
            RemoteProto.ObservedEvent.ConnectionClosed.Builder closed =
                    RemoteProto.ObservedEvent.ConnectionClosed.newBuilder().setReason(toWire(e.reason()));
            e.requestId().ifPresent(request -> closed.setRequestId(request.value()));
            e.connection().ifPresent(connection -> closed.setConnectionId(connection.value()));
            builder.setConnectionClosed(closed);
        } else if (event instanceof ScenarioEvent.RequestHoldResolved e) {
            RemoteProto.ObservedEvent.RequestHoldResolved.Builder resolved =
                    RemoteProto.ObservedEvent.RequestHoldResolved.newBuilder()
                            .setHoldId(e.holdId().value())
                            .setRuleId(e.ruleId().value())
                            .setRequestId(e.requestId().value())
                            .setConnectionId(e.connection().value())
                            .setState(RemoteFaults.toWire(e.state()))
                            .setCause(RemoteFaults.toWire(e.cause()));
            e.arming().ifPresent(resolved::setArming);
            builder.setRequestHoldResolved(resolved);
        } else if (event instanceof ScenarioEvent.ResponseWithheld e) {
            RemoteProto.ObservedEvent.ResponseWithheld.Builder withheld = RemoteProto.ObservedEvent.ResponseWithheld.newBuilder()
                    .setHoldId(e.holdId().value())
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value());
            e.arming().ifPresent(withheld::setArming);
            builder.setResponseWithheld(withheld);
        } else if (event instanceof ScenarioEvent.ResponseReleased e) {
            RemoteProto.ObservedEvent.ResponseReleased.Builder released = RemoteProto.ObservedEvent.ResponseReleased.newBuilder()
                    .setHoldId(e.holdId().value())
                    .setRequestId(e.requestId().value())
                    .setState(RemoteFaults.toWire(e.state()))
                    .setCause(RemoteFaults.toWire(e.cause()));
            e.delivery().ifPresent(d -> released.setDelivery(RemoteFaults.toWire(d)));
            builder.setResponseReleased(released);
        } else {
            throw new IllegalStateException("no wire mapping for event " + event.getClass().getName()
                    + ": add it to the remote schema and to RemoteEvents");
        }
        return builder.build();
    }

    /** The remote form of the details of a request: a member is set exactly when the session reported it, never defaulted. */
    private static RemoteProto.RequestDetails toWire(studio.goodlabs.kafka.kestrel.domain.event.RequestDetails details) {
        RemoteProto.RequestDetails.Builder wire = RemoteProto.RequestDetails.newBuilder();
        details.coordinatorKeys().ifPresent(keys -> {
            RemoteProto.CoordinatorKeys.Builder out =
                    RemoteProto.CoordinatorKeys.newBuilder().addAllKeys(keys.keys()).setTruncated(keys.truncated());
            keys.keyType().ifPresent(out::setKeyType);
            wire.setCoordinatorKeys(out);
        });
        details.groups().ifPresent(groups -> wire.setGroups(
                RemoteProto.RequestGroups.newBuilder().addAllGroups(groups.groups()).setTruncated(groups.truncated())));
        details.topics().ifPresent(topics -> {
            RemoteProto.RequestTopics.Builder out =
                    RemoteProto.RequestTopics.newBuilder().setAllTopics(topics.allTopics()).setTruncated(topics.truncated());
            for (studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target target : topics.targets()) {
                RemoteProto.RequestTopics.Target.Builder t = RemoteProto.RequestTopics.Target.newBuilder();
                if (target.topic() instanceof TopicReference.Resolved resolved) {
                    t.setTopicName(resolved.name());
                } else if (target.topic() instanceof TopicReference.Unresolved unresolved) {
                    t.setTopicId(unresolved.id());
                } else {
                    throw new IllegalStateException("unmapped topic reference " + target.topic());
                }
                target.partition().ifPresent(t::setPartition);
                out.addTargets(t);
            }
            wire.setTopics(out);
        });
        details.produceCompression().ifPresent(compression -> {
            RemoteProto.ProduceCompression.Builder out =
                    RemoteProto.ProduceCompression.newBuilder().setTruncated(compression.truncated());
            for (studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression.BatchCodec batch : compression.batches()) {
                out.addBatches(RemoteProto.ProduceCompression.BatchCodec.newBuilder()
                        .setPartition(toWire(batch.partition()))
                        .setCodec(batch.codec()));
            }
            wire.setProduceCompression(out);
        });
        details.endTxnCommit().ifPresent(wire::setEndTxnCommit);
        return wire.build();
    }

    private static RemoteProto.PartitionReference toWire(PartitionReference partition) {
        RemoteProto.PartitionReference.Builder wire =
                RemoteProto.PartitionReference.newBuilder().setPartition(partition.partition());
        if (partition.topic() instanceof TopicReference.Resolved resolved) {
            wire.setTopicName(resolved.name());
        } else if (partition.topic() instanceof TopicReference.Unresolved unresolved) {
            wire.setTopicId(unresolved.id());
        } else {
            throw new IllegalStateException("unmapped topic reference " + partition.topic());
        }
        return wire.build();
    }

    private static RemoteProto.ProducerIdentity toWire(ProducerIdentity producer) {
        RemoteProto.ProducerIdentity.Builder wire = RemoteProto.ProducerIdentity.newBuilder()
                .setProducerId(producer.producerId())
                .setProducerEpoch(producer.producerEpoch())
                .setBatchesTruncated(producer.batchesTruncated());
        producer.transactionalId().ifPresent(wire::setTransactionalId);
        for (ProducerIdentity.ProducedBatch batch : producer.batches()) {
            wire.addBatches(RemoteProto.ProducerIdentity.ProducedBatch.newBuilder()
                    .setPartition(toWire(batch.partition()))
                    .setBaseSequence(batch.baseSequence()));
        }
        return wire.build();
    }

    private static RemoteProto.GroupMember toWire(GroupMember group) {
        RemoteProto.GroupMember.Builder wire = RemoteProto.GroupMember.newBuilder().setGroupId(group.groupId());
        group.memberId().ifPresent(wire::setMemberId);
        group.instanceId().ifPresent(wire::setInstanceId);
        group.generation().ifPresent(wire::setGeneration);
        group.memberEpoch().ifPresent(wire::setMemberEpoch);
        group.generationOrMemberEpoch().ifPresent(wire::setGenerationOrMemberEpoch);
        return wire.build();
    }

    private static RemoteProto.ResponseErrors toWire(ResponseErrors errors) {
        RemoteProto.ResponseErrors.Builder wire =
                RemoteProto.ResponseErrors.newBuilder().setEntitiesTruncated(errors.entitiesTruncated());
        errors.topLevel().ifPresent(code -> wire.setTopLevelErrorCode(code.value()));
        for (ResponseErrors.EntityError entity : errors.entities()) {
            RemoteProto.ResponseErrors.EntityError.Builder out =
                    RemoteProto.ResponseErrors.EntityError.newBuilder().setErrorCode(entity.error().value());
            entity.group().ifPresent(out::setGroupScope);
            if (entity.entity() instanceof ResponseErrors.Entity.Partition p) {
                out.setPartition(toWire(p.partition()));
            } else if (entity.entity() instanceof ResponseErrors.Entity.Topic t) {
                RemoteProto.ResponseErrors.TopicEntity.Builder topic = RemoteProto.ResponseErrors.TopicEntity.newBuilder();
                if (t.topic() instanceof TopicReference.Resolved resolved) {
                    topic.setTopicName(resolved.name());
                } else if (t.topic() instanceof TopicReference.Unresolved unresolved) {
                    topic.setTopicId(unresolved.id());
                } else {
                    throw new IllegalStateException("unmapped topic reference " + t.topic());
                }
                out.setTopic(topic);
            } else if (entity.entity() instanceof ResponseErrors.Entity.Group g) {
                out.setGroupId(g.groupId());
            } else if (entity.entity() instanceof ResponseErrors.Entity.CoordinatorKey k) {
                out.setCoordinatorKey(k.key());
            } else if (entity.entity() instanceof ResponseErrors.Entity.ConfigResource r) {
                out.setConfigResource(RemoteProto.ResponseErrors.ConfigResource.newBuilder()
                        .setResourceType(r.resourceType()).setName(r.name()));
            } else {
                throw new IllegalStateException("unmapped response entity " + entity.entity());
            }
            wire.addEntities(out);
        }
        return wire.build();
    }
}
