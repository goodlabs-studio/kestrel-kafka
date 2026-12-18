// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** The wire form of a state query and of the identifiers it names, shared by the host's witnesses and a definition's encoder. */
public final class StateQueryCodec {
    private StateQueryCodec() {}

    /** Partitions in the order the wire states them: by topic, then partition. */
    public static final Comparator<TopicPartition> ORDER =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);

    public static RemoteProto.StateQuery queryToWire(StateQuery query) {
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
                    .addAllGroups(topology.groups().stream().sorted().toList()).addAllTransactionalIds(topology.transactionalIds().stream().sorted().toList()).addAllShareKeys(topology.shareKeys().stream().sorted().map(StateQueryCodec::shareKey).toList()));
        } else {
            throw new IllegalStateException("the host does not map a " + query.getClass().getName());
        }
        return wire.build();
    }

    public static List<RemoteProto.TopicPartitionRef> refs(Collection<TopicPartition> partitions) {
        return partitions.stream().sorted(ORDER).map(StateQueryCodec::ref).toList();
    }

    public static RemoteProto.TopicPartitionRef ref(TopicPartition partition) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(partition.topic()).setPartition(partition.partition()).build();
    }

    public static RemoteProto.ShareCoordinatorKey shareKey(studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key){return RemoteProto.ShareCoordinatorKey.newBuilder().setGroup(key.group()).setTopic(key.topic()).setPartition(key.partition()).build();}

    public static studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey shareKey(RemoteProto.ShareCoordinatorKey key){return new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(key.getGroup(),key.getTopic(),key.getPartition());}

}
