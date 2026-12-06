// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.ByteString;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the remote witness messages and the domain's {@link StateRequest} and {@link StateSnapshot}
 * (B4b). No semantics live here beyond the representation rules of the schema: nothing is defaulted (an
 * absent frontier, last stable offset, key or value stays absent), a request that does not say what it asks is refused
 * {@code INVALID_ARGUMENT} and never read as a default, and a domain value this mapping does not know is reported as an
 * infrastructure failure, never as a present witness.
 */
final class RemoteWitnesses {

    private RemoteWitnesses() {}

    // ---- request ----------------------------------------------------------------------------------------------------

    /** The domain request, or {@code INVALID_ARGUMENT} for anything that does not state a complete question. */
    static StateRequest toDomain(RemoteProto.ReadStateRequest request) {
        try {
            if (!request.hasQuery()) {
                throw invalid("a witness request states its query");
            }
            ConsistencyGuarantee minimum = minimum(request.getMinimum());
            return new StateRequest(query(request.getQuery()), minimum);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid(String.valueOf(bad.getMessage()));
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    static ConsistencyGuarantee minimum(RemoteProto.StateGuarantee wire) {
        switch (wire) {
            case STATE_GUARANTEE_UNORDERED:
                return ConsistencyGuarantee.UNORDERED;
            case STATE_GUARANTEE_AT_LEAST_FRONTIER:
                return ConsistencyGuarantee.AT_LEAST_FRONTIER;
            case STATE_GUARANTEE_ATOMIC_AT_FRONTIER:
                return ConsistencyGuarantee.ATOMIC_AT_FRONTIER;
            default:
                // Unspecified or a guarantee this host does not know: never read as the weakest.
                throw invalid("minimum must state a guarantee this host knows (got " + wire + ")");
        }
    }

    static StateQuery query(RemoteProto.StateQuery wire) {
        switch (wire.getKindCase()) {
            case COMMITTED_OFFSETS:
                return new StateQuery.CommittedOffsets(
                        wire.getCommittedOffsets().getGroup(), partitions(wire.getCommittedOffsets().getPartitionsList()));
            case PARTITION_OFFSETS:
                return new StateQuery.PartitionOffsets(partitions(wire.getPartitionOffsets().getPartitionsList()));
            case LOG:
                RemoteProto.LogReadQuery log = wire.getLog();
                if (!log.hasPartition()) {
                    throw invalid("a log read names its partition");
                }
                // An unsigned wire value above Integer.MAX_VALUE reads as a negative int here.
                if (log.getMaxRecords() < 1) {
                    throw invalid("max_records must be between 1 and " + Integer.MAX_VALUE);
                }
                return new StateQuery.LogRead(partition(log.getPartition()), log.getMaxRecords(), isolation(log.getIsolation()));
            case GROUP_STATE:
                return new StateQuery.GroupState(wire.getGroupState().getGroup());
            case TOPOLOGY: {
                var t=wire.getTopology();
                var topics=new LinkedHashSet<>(t.getTopicsList());
                var groups=new LinkedHashSet<>(t.getGroupsList());
                var transactions=new LinkedHashSet<>(t.getTransactionalIdsList());
                if(topics.size()!=t.getTopicsCount() || groups.size()!=t.getGroupsCount() || transactions.size()!=t.getTransactionalIdsCount())throw invalid("duplicate topology identity");
                var shares=t.getShareKeysList().stream().map(RemoteWitnesses::shareKey).collect(java.util.stream.Collectors.toSet());if(shares.size()!=t.getShareKeysCount())throw invalid("duplicate share partition");return new StateQuery.Topology(topics,groups,transactions,shares);
            }
            case TRANSACTION_STATE:
                try {
                    return new StateQuery.TransactionState(wire.getTransactionState().getTransactionalId());
                } catch (IllegalArgumentException bad) {
                    throw invalid("a transaction state query names its transactional id");
                }
            case CONNECTION_STATS: {
                LinkedHashSet<Integer> brokers = new LinkedHashSet<>(wire.getConnectionStats().getBrokersList());
                if (brokers.size() != wire.getConnectionStats().getBrokersCount()) {
                    throw invalid("a connection stats query names a broker twice");
                }
                try {
                    return new StateQuery.ConnectionStats(brokers);
                } catch (IllegalArgumentException bad) {
                    throw invalid(bad.getMessage());
                }
            }
            default:
                throw invalid("a witness request states exactly one kind of query");
        }
    }

    private static ReadIsolation isolation(RemoteProto.ReadIsolation wire) {
        switch (wire) {
            case READ_ISOLATION_READ_UNCOMMITTED:
                return ReadIsolation.READ_UNCOMMITTED;
            case READ_ISOLATION_READ_COMMITTED:
                return ReadIsolation.READ_COMMITTED;
            default:
                throw invalid("isolation must state READ_UNCOMMITTED or READ_COMMITTED (got " + wire + ")");
        }
    }

    private static Set<TopicPartition> partitions(List<RemoteProto.TopicPartitionRef> wire) {
        Set<TopicPartition> partitions = new LinkedHashSet<>();
        for (RemoteProto.TopicPartitionRef ref : wire) {
            partitions.add(partition(ref));
        }
        return partitions;
    }

    private static TopicPartition partition(RemoteProto.TopicPartitionRef ref) {
        // An unsigned wire value above Integer.MAX_VALUE reads as a negative int here.
        if (ref.getPartition() < 0) {
            throw invalid("partition index out of range: " + Integer.toUnsignedString(ref.getPartition()));
        }
        return new TopicPartition(ref.getTopic(), ref.getPartition());
    }

    // ---- witness ----------------------------------------------------------------------------------------------------

    /** The wire witness of a domain snapshot, with nothing defaulted. */
    static RemoteProto.StateWitness toWire(StateSnapshot snapshot) {
        RemoteProto.StateWitness.Builder witness = RemoteProto.StateWitness.newBuilder()
                .setQuery(queryToWire(snapshot.query()))
                .setGuarantee(guaranteeToWire(snapshot.guarantee()))
                .setProvenance(snapshot.provenance());
        if (snapshot.frontier().isPresent()) {
            witness.setFrontier(snapshot.frontier().getAsLong());
        }
        StateAnswer answer = snapshot.answer();
        if (answer instanceof StateAnswer.Present present) {
            witness.setPresent(valueToWire(present.value()));
        } else if (answer instanceof StateAnswer.Unsupported unsupported) {
            witness.setUnsupported(RemoteProto.StateRefusal.newBuilder().setReason(unsupported.reason()));
        } else if (answer instanceof StateAnswer.Unavailable unavailable) {
            witness.setUnavailable(RemoteProto.StateRefusal.newBuilder().setReason(unavailable.reason()));
        } else {
            throw unmapped(answer);
        }
        return witness.build();
    }

    private static IllegalStateException unmapped(Object value) {
        return new IllegalStateException("the host does not map a " + value.getClass().getName());
    }

    static RemoteProto.StateGuarantee guaranteeToWire(ConsistencyGuarantee guarantee) {
        switch (guarantee) {
            case UNORDERED:
                return RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED;
            case AT_LEAST_FRONTIER:
                return RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER;
            case ATOMIC_AT_FRONTIER:
                return RemoteProto.StateGuarantee.STATE_GUARANTEE_ATOMIC_AT_FRONTIER;
            default:
                throw unmapped(guarantee);
        }
    }

    static RemoteProto.StateQuery queryToWire(StateQuery query) {
        RemoteProto.StateQuery.Builder wire = RemoteProto.StateQuery.newBuilder();
        if (query instanceof StateQuery.CommittedOffsets committed) {
            wire.setCommittedOffsets(RemoteProto.CommittedOffsetsQuery.newBuilder()
                    .setGroup(committed.group())
                    .addAllPartitions(refs(committed.partitions())));
        } else if (query instanceof StateQuery.PartitionOffsets offsets) {
            wire.setPartitionOffsets(RemoteProto.PartitionOffsetsQuery.newBuilder().addAllPartitions(refs(offsets.partitions())));
        } else if (query instanceof StateQuery.LogRead log) {
            wire.setLog(RemoteProto.LogReadQuery.newBuilder()
                    .setPartition(ref(log.partition()))
                    .setMaxRecords(log.maxRecords())
                    .setIsolation(log.isolation() == ReadIsolation.READ_COMMITTED
                            ? RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED
                            : RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED));
        } else if (query instanceof StateQuery.GroupState group) {
            wire.setGroupState(RemoteProto.GroupStateQuery.newBuilder().setGroup(group.group()));
        } else if (query instanceof StateQuery.TransactionState transaction) {
            wire.setTransactionState(RemoteProto.TransactionStateQuery.newBuilder().setTransactionalId(transaction.transactionalId()));
        } else if (query instanceof StateQuery.ConnectionStats stats) {
            wire.setConnectionStats(RemoteProto.ConnectionStatsQuery.newBuilder()
                    .addAllBrokers(stats.brokers().stream().sorted().toList()));
        } else if (query instanceof StateQuery.Topology topology) {
            wire.setTopology(RemoteProto.TopologyQuery.newBuilder()
                    .addAllTopics(topology.topics().stream().sorted().toList())
                    .addAllGroups(topology.groups().stream().sorted().toList()).addAllTransactionalIds(topology.transactionalIds().stream().sorted().toList()).addAllShareKeys(topology.shareKeys().stream().sorted().map(RemoteWitnesses::shareKey).toList()));
        } else {
            throw unmapped(query);
        }
        return wire.build();
    }

    private static List<RemoteProto.TopicPartitionRef> refs(Collection<TopicPartition> partitions) {
        return partitions.stream().sorted(ORDER).map(RemoteWitnesses::ref).toList();
    }

    private static final Comparator<TopicPartition> ORDER =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);

    private static RemoteProto.TopicPartitionRef ref(TopicPartition partition) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(partition.topic()).setPartition(partition.partition()).build();
    }

    private static RemoteProto.StateValue valueToWire(StateValue value) {
        RemoteProto.StateValue.Builder wire = RemoteProto.StateValue.newBuilder();
        if (value instanceof StateValue.CommittedOffsetsValue committed) {
            RemoteProto.CommittedOffsetsValue.Builder out = RemoteProto.CommittedOffsetsValue.newBuilder();
            committed.offsets().entrySet().stream()
                    .sorted(Map.Entry.comparingByKey(ORDER))
                    .forEach(e -> out.addOffsets(RemoteProto.CommittedOffsetsValue.Entry.newBuilder()
                            .setPartition(ref(e.getKey())).setOffset(e.getValue())));
            wire.setCommittedOffsets(out);
        } else if (value instanceof StateValue.PartitionOffsetsValue offsets) {
            RemoteProto.PartitionOffsetsValue.Builder out = RemoteProto.PartitionOffsetsValue.newBuilder();
            offsets.offsets().entrySet().stream().sorted(Map.Entry.comparingByKey(ORDER)).forEach(e -> {
                RemoteProto.PartitionOffsetsValue.Entry.Builder entry = RemoteProto.PartitionOffsetsValue.Entry.newBuilder()
                        .setPartition(ref(e.getKey()))
                        .setLogStart(e.getValue().logStart())
                        .setHighWatermark(e.getValue().highWatermark());
                if (e.getValue().lastStableOffset().isPresent()) {
                    entry.setLastStableOffset(e.getValue().lastStableOffset().getAsLong());
                }
                out.addOffsets(entry);
            });
            wire.setPartitionOffsets(out);
        } else if (value instanceof StateValue.LogValue log) {
            List<RemoteProto.LogValue.Record> records = new ArrayList<>();
            for (StateValue.LogRecord record : log.records()) {
                RemoteProto.LogValue.Record.Builder out = RemoteProto.LogValue.Record.newBuilder().setOffset(record.offset());
                byte[] key = record.key();
                byte[] recordValue = record.value();
                if (key != null) {
                    out.setKey(ByteString.copyFrom(key));
                }
                if (recordValue != null) {
                    out.setValue(ByteString.copyFrom(recordValue));
                }
                records.add(out.build());
            }
            wire.setLog(RemoteProto.LogValue.newBuilder()
                    .setLogStart(log.logStart())
                    .setEnd(log.end())
                    .addAllRecords(records)
                    .setComplete(log.complete()));
        } else if (value instanceof StateValue.GroupStateValue group) {
            RemoteProto.GroupStateValue.Builder out = RemoteProto.GroupStateValue.newBuilder().setGroup(group.group()).setExists(group.exists());
            if (group.exists()) {
                out.setState(group.state()).setEpoch(group.epoch());
                group.protocol().ifPresent(out::setProtocol);
            }
            for (StateValue.GroupMemberState member : group.members()) {
                RemoteProto.GroupStateValue.Member.Builder m = RemoteProto.GroupStateValue.Member.newBuilder().setMemberId(member.memberId());
                member.instanceId().ifPresent(m::setInstanceId);
                member.assignment().entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e -> m.addAssignment(
                        RemoteProto.GroupStateValue.TopicAssignment.newBuilder().setTopic(e.getKey())
                                .addAllPartitions(e.getValue().stream().sorted().toList())));
                out.addMembers(m);
            }
            wire.setGroupState(out);
        } else if (value instanceof StateValue.TransactionStateValue transaction) {
            RemoteProto.TransactionStateValue.Builder out = RemoteProto.TransactionStateValue.newBuilder()
                    .setTransactionalId(transaction.transactionalId()).setExists(transaction.exists());
            if (transaction.exists()) {
                out.setState(transaction.state())
                        .setProducerId(transaction.producerId())
                        .setProducerEpoch(transaction.producerEpoch())
                        .setTimeoutMs(transaction.timeoutMs());
                transaction.startMs().ifPresent(out::setStartMs);
                transaction.partitions().stream().sorted(ORDER).forEach(p -> out.addPartitions(ref(p)));
            }
            wire.setTransactionState(out);
        } else if (value instanceof StateValue.ConnectionStatsValue stats) {
            RemoteProto.ConnectionStatsValue.Builder out = RemoteProto.ConnectionStatsValue.newBuilder();
            new java.util.TreeMap<>(stats.brokers()).forEach((broker, counts) -> {
                RemoteProto.ConnectionStatsValue.Broker.Builder entry = RemoteProto.ConnectionStatsValue.Broker.newBuilder()
                        .setBrokerId(broker)
                        .setAccepted(counts.accepted())
                        .setRejected(counts.rejected())
                        .setOpen(counts.open());
                counts.tlsHandshakesCompleted().ifPresent(entry::setTlsHandshakesCompleted);
                counts.tlsHandshakesFailed().ifPresent(entry::setTlsHandshakesFailed);
                out.addBrokers(entry);
            });
            wire.setConnectionStats(out);
        } else if (value instanceof StateValue.TopologyValue topology) {
            RemoteProto.TopologyValue.Builder out = RemoteProto.TopologyValue.newBuilder().addAllBrokers(topology.brokers());
            topology.topics().stream().sorted(Comparator.comparing(StateValue.TopicTopology::topic)).forEach(t -> {
                RemoteProto.TopologyValue.Topic.Builder topic = RemoteProto.TopologyValue.Topic.newBuilder().setTopic(t.topic()).setExists(t.exists());
                if (t.exists()) {
                    topic.setTopicId(t.topicId()).setReplicationFactor(t.replicationFactor());
                    t.partitions().stream().sorted(Comparator.comparingInt(StateValue.PartitionLeader::partition)).forEach(l -> {
                        RemoteProto.TopologyValue.PartitionLeader.Builder leader = RemoteProto.TopologyValue.PartitionLeader.newBuilder()
                                .setPartition(l.partition()).setLeader(l.leader());
                        if (l.leaderEpoch().isPresent()) {
                            leader.setLeaderEpoch(l.leaderEpoch().getAsInt());
                        }
                        topic.addPartitions(leader);
                    });
                }
                out.addTopics(topic);
            });
            topology.coordinators().stream().sorted(Comparator.comparing(StateValue.GroupCoordinator::group)).forEach(c ->
                    out.addCoordinators(RemoteProto.TopologyValue.Coordinator.newBuilder().setGroup(c.group()).setCoordinator(c.coordinator())));
            topology.transactionCoordinators().stream().sorted(Comparator.comparing(StateValue.TransactionCoordinator::transactionalId)).forEach(c -> out.addTransactionCoordinators(RemoteProto.TopologyValue.TransactionCoordinator.newBuilder().setTransactionalId(c.transactionalId()).setCoordinator(c.coordinator())));
            topology.shareCoordinators().stream().sorted(Comparator.comparing(StateValue.ShareCoordinator::key)).forEach(c->out.addShareCoordinators(RemoteProto.ShareCoordinatorEntry.newBuilder().setKey(shareKey(c.key())).setTopicId(c.topicId()).setCoordinator(c.coordinator())));
            wire.setTopology(out);
        } else {
            throw unmapped(value);
        }
        return wire.build();
    }
    static RemoteProto.ShareCoordinatorKey shareKey(studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key){return RemoteProto.ShareCoordinatorKey.newBuilder().setGroup(key.group()).setTopic(key.topic()).setPartition(key.partition()).build();}
    static studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey shareKey(RemoteProto.ShareCoordinatorKey key){return new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(key.getGroup(),key.getTopic(),key.getPartition());}
}
