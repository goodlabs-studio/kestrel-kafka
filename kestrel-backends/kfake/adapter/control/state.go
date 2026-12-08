// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/session"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// ReadState serves one state witness (protocol version 2, ADR-0006 section 3, ADR-0012; #62).
//
// It is a read: it changes nothing, so a failure is never unresolved. The request says it is a version 2
// request, because the version a connection negotiated is not known per call, and any other value is refused.
// What the backend cannot substantiate (a kind or a guarantee it does not advertise) is a capability-missing
// refusal that names it: a backend never answers a weaker witness than the one asked for.
func (s *Server) ReadState(ctx context.Context, req *wire.ReadStateRequest) (*wire.ReadStateResponse, error) {
	if req.GetProtocolVersion() != StateVersion {
		return nil, invalid(ctx, "a state read is a protocol version %d call and the request says version %d", StateVersion, req.GetProtocolVersion())
	}
	query := req.GetQuery()
	kind, partitions, group, err := parseQuery(query)
	if err != nil {
		return nil, invalid(ctx, "%v", err)
	}
	required := []string{capability.StateInspection, kind}
	if len(query.GetTopology().GetTransactionalIds()) != 0 {
		required = append(required, capability.StateTransactionCoordinator)
	}
	if len(query.GetTopology().GetShareKeys()) != 0 {
		required = append(required, capability.StateShareCoordinator)
	}
	switch req.GetMinimum() {
	case wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED:
	case wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER:
		required = append(required, capability.StateAtLeastFrontier)
	case wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_ATOMIC_AT_FRONTIER:
		required = append(required, capability.StateAtomicAtFrontier)
	default:
		return nil, invalid(ctx, "a state read states the weakest guarantee it accepts")
	}
	if gone := capability.Missing(required); len(gone) > 0 {
		return nil, missing(ctx, &session.MissingError{IDs: gone, Reason: "this backend cannot substantiate the witness that was asked for"})
	}
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	snapshot := &wire.StateSnapshot{
		Query:      query,
		Guarantee:  wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED,
		Provenance: session.Provenance,
	}
	var at session.StateRead
	var value *wire.StateValue
	switch kind {
	case capability.StateCommittedOffsets:
		var offsets map[cluster.Partition]int64
		offsets, at, err = sess.CommittedOffsets(ctx, group, partitions)
		if err == nil {
			value = committedValue(offsets)
		}
	case capability.StateGroupState:
		var g cluster.Group
		g, at, err = sess.GroupState(ctx, group)
		if err == nil {
			value = groupValue(group, g)
		}
	case capability.StateTransactionState:
		var txn cluster.Transaction
		id := query.GetTransactionState().GetTransactionalId()
		txn, at, err = sess.TransactionState(ctx, id)
		if err == nil {
			value = transactionValue(id, txn)
		}
	case capability.StateTopology:
		var topology cluster.Topology
		var shares []cluster.ShareCoordinatorKey
		for _, key := range query.GetTopology().GetShareKeys() {
			shares = append(shares, cluster.ShareCoordinatorKey{Group: key.GetGroup(), Topic: key.GetTopic(), Partition: key.GetPartition()})
		}
		topology, at, err = sess.Topology(ctx, query.GetTopology().GetTopics(), query.GetTopology().GetGroups(), query.GetTopology().GetTransactionalIds(), shares...)
		if err == nil {
			value = topologyValue(topology)
		}
	case capability.StateConnectionStats:
		var stats map[int32]cluster.ConnStats
		stats, at, err = sess.ConnectionStats(ctx, query.GetConnectionStats().GetBrokers())
		if err == nil {
			value = connectionStatsValue(stats)
		}
	case capability.StateLog:
		q := query.GetLogRead()
		var log cluster.LogRead
		log, at, err = sess.ReadLog(ctx, partitions[0], int(q.GetMaxRecords()), q.GetIsolation() == wire.ReadIsolation_READ_ISOLATION_COMMITTED)
		snapshot.Provenance = "kestrel-kfake: internal unobserved Fetch with stable physical log boundaries"
		if err == nil {
			body := &wire.LogValue{LogStart: log.Start, End: log.End, Complete: log.Complete}
			for _, r := range log.Records {
				body.Records = append(body.Records, &wire.LogRecord{Offset: r.Offset, Key: r.Key, Value: r.Value})
			}
			value = &wire.StateValue{Value: &wire.StateValue_Log{Log: body}}
		}
	case capability.StatePartitionOffsets:
		var offsets map[cluster.Partition]cluster.PartitionOffsets
		offsets, at, err = sess.PartitionOffsets(ctx, partitions)
		if err == nil {
			value = offsetsValue(offsets)
		}
	}
	switch {
	case err == nil:
		frontier := int64(at.Frontier)
		snapshot.Answer = &wire.StateSnapshot_Present{Present: value}
		snapshot.Frontier = &frontier
		snapshot.Guarantee = wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER
	case errors.Is(err, cluster.ErrUnavailable):
		// The state exists but could not be read now: a witness of its own, never an empty answer.
		snapshot.Answer = &wire.StateSnapshot_Unavailable{Unavailable: &wire.StateRefusal{Reason: err.Error()}}
	default:
		return nil, translate(ctx, err)
	}
	return &wire.ReadStateResponse{Snapshot: snapshot}, nil
}

// parseQuery reads the question: the capability its kind needs, the partitions it names and the group.
func parseQuery(q *wire.StateQuery) (kind string, partitions []cluster.Partition, group string, err error) {
	refs := func(in []*wire.PartitionRef) ([]cluster.Partition, error) {
		out := make([]cluster.Partition, 0, len(in))
		for _, r := range in {
			if r.GetTopic() == "" || r.GetPartition() < 0 {
				return nil, errors.New("a partition names a topic and a non-negative partition")
			}
			out = append(out, cluster.Partition{Topic: r.GetTopic(), Partition: r.GetPartition()})
		}
		return out, nil
	}
	switch {
	case q.GetCommittedOffsets() != nil:
		c := q.GetCommittedOffsets()
		if c.GetGroup() == "" {
			return "", nil, "", errors.New("a committed offsets query names its group")
		}
		partitions, err = refs(c.GetPartitions())
		return capability.StateCommittedOffsets, partitions, c.GetGroup(), err
	case q.GetGroupState() != nil:
		if q.GetGroupState().GetGroup() == "" {
			return "", nil, "", errors.New("a group state query names its group")
		}
		return capability.StateGroupState, nil, q.GetGroupState().GetGroup(), nil
	case q.GetTransactionState() != nil:
		if q.GetTransactionState().GetTransactionalId() == "" {
			return "", nil, "", errors.New("a transaction state query names its transactional id")
		}
		return capability.StateTransactionState, nil, "", nil
	case q.GetTopology() != nil:
		t := q.GetTopology()
		if len(t.GetTopics())+len(t.GetGroups())+len(t.GetTransactionalIds())+len(t.GetShareKeys()) == 0 {
			return "", nil, "", errors.New("a topology query names at least one topic, group or transactional id")
		}
		for _, names := range [][]string{t.GetTopics(), t.GetGroups(), t.GetTransactionalIds()} {
			seen := map[string]bool{}
			for _, n := range names {
				if strings.TrimSpace(n) == "" || seen[n] {
					return "", nil, "", errors.New("blank or duplicate topology name within its namespace")
				}
				seen[n] = true
			}
		}
		if len(t.GetShareKeys()) > 64 {
			return "", nil, "", errors.New("too many share keys")
		}
		seenShares := map[cluster.ShareCoordinatorKey]bool{}
		for _, key := range t.GetShareKeys() {
			k := cluster.ShareCoordinatorKey{Group: key.GetGroup(), Topic: key.GetTopic(), Partition: key.GetPartition()}
			if key == nil || strings.TrimSpace(k.Group) == "" || strings.TrimSpace(k.Topic) == "" || k.Partition < 0 || seenShares[k] {
				return "", nil, "", errors.New("invalid or duplicate share partition")
			}
			seenShares[k] = true
		}
		return capability.StateTopology, nil, "", nil
	case q.GetConnectionStats() != nil:
		for _, b := range q.GetConnectionStats().GetBrokers() {
			if b < 0 {
				return "", nil, "", errors.New("a connection stats query names no negative broker id")
			}
		}
		return capability.StateConnectionStats, nil, "", nil
	case q.GetPartitionOffsets() != nil:
		p := q.GetPartitionOffsets()
		if len(p.GetPartitions()) == 0 {
			return "", nil, "", errors.New("a partition offsets query names at least one partition")
		}
		partitions, err = refs(p.GetPartitions())
		return capability.StatePartitionOffsets, partitions, "", err
	case q.GetLogRead() != nil:
		l := q.GetLogRead()
		if l.GetPartition() == nil || l.GetMaxRecords() < 1 {
			return "", nil, "", errors.New("a log read names its partition and a positive bound")
		}
		if l.GetIsolation() != wire.ReadIsolation_READ_ISOLATION_UNCOMMITTED && l.GetIsolation() != wire.ReadIsolation_READ_ISOLATION_COMMITTED {
			return "", nil, "", errors.New("log read requires known isolation")
		}
		partitions, err = refs([]*wire.PartitionRef{l.GetPartition()})
		return capability.StateLog, partitions, "", err
	}
	return "", nil, "", errors.New("a state read names no query, or one this version does not know")
}

func partitionRef(p cluster.Partition) *wire.PartitionRef {
	return &wire.PartitionRef{Topic: p.Topic, Partition: p.Partition}
}

func sortedPartitions[V any](m map[cluster.Partition]V) []cluster.Partition {
	keys := make([]cluster.Partition, 0, len(m))
	for p := range m {
		keys = append(keys, p)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Topic != keys[j].Topic {
			return keys[i].Topic < keys[j].Topic
		}
		return keys[i].Partition < keys[j].Partition
	})
	return keys
}

func committedValue(offsets map[cluster.Partition]int64) *wire.StateValue {
	body := &wire.CommittedOffsetsValue{}
	for _, p := range sortedPartitions(offsets) {
		body.Offsets = append(body.Offsets, &wire.CommittedOffset{Partition: partitionRef(p), Offset: offsets[p]})
	}
	return &wire.StateValue{Value: &wire.StateValue_CommittedOffsets{CommittedOffsets: body}}
}

func connectionStatsValue(stats map[int32]cluster.ConnStats) *wire.StateValue {
	ids := make([]int32, 0, len(stats))
	for id := range stats {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	body := &wire.ConnectionStatsValue{}
	for _, id := range ids {
		st := stats[id]
		completed, failed := st.TLSCompleted, st.TLSFailed
		body.Brokers = append(body.Brokers, &wire.ConnectionStatsValue_Broker{BrokerId: id, Accepted: st.Accepted, Rejected: st.Rejected, Open: int64(st.Open),
			TlsHandshakesCompleted: &completed, TlsHandshakesFailed: &failed})
	}
	return &wire.StateValue{Value: &wire.StateValue_ConnectionStats{ConnectionStats: body}}
}

func transactionValue(id string, t cluster.Transaction) *wire.StateValue {
	body := &wire.TransactionStateValue{TransactionalId: id, Exists: t.Exists}
	if t.Exists {
		body.State = t.State
		body.ProducerId = t.ProducerID
		body.ProducerEpoch = t.ProducerEpoch
		body.TimeoutMs = t.TimeoutMillis
		if t.StartMillis >= 0 {
			start := t.StartMillis
			body.StartMs = &start
		}
		for _, p := range t.Partitions {
			body.Partitions = append(body.Partitions, partitionRef(p))
		}
	}
	return &wire.StateValue{Value: &wire.StateValue_TransactionState{TransactionState: body}}
}

func topologyValue(t cluster.Topology) *wire.StateValue {
	body := &wire.TopologyValue{Brokers: t.Brokers}
	for _, topic := range t.Topics {
		entry := &wire.TopicTopologyEntry{Topic: topic.Topic, Exists: topic.Exists, TopicId: topic.TopicID, ReplicationFactor: topic.ReplicationFactor}
		for _, p := range topic.Partitions {
			epoch := p.LeaderEpoch
			entry.Partitions = append(entry.Partitions, &wire.PartitionLeaderEntry{Partition: p.Partition, Leader: p.Leader, LeaderEpoch: &epoch})
		}
		body.Topics = append(body.Topics, entry)
	}
	for _, c := range t.Coordinators {
		body.Coordinators = append(body.Coordinators, &wire.GroupCoordinatorEntry{Group: c.Group, Coordinator: c.Coordinator})
	}
	for _, c := range t.TransactionCoordinators {
		body.TransactionCoordinators = append(body.TransactionCoordinators, &wire.TransactionCoordinatorEntry{TransactionalId: c.TransactionalID, Coordinator: c.Coordinator})
	}
	for _, c := range t.ShareCoordinators {
		node := c.Coordinator
		body.ShareCoordinators = append(body.ShareCoordinators, &wire.ShareCoordinatorEntry{Key: &wire.ShareCoordinatorKey{Group: c.Key.Group, Topic: c.Key.Topic, Partition: c.Key.Partition}, TopicId: c.TopicID, Coordinator: &node})
	}
	return &wire.StateValue{Value: &wire.StateValue_Topology{Topology: body}}
}

func groupValue(name string, g cluster.Group) *wire.StateValue {
	body := &wire.GroupStateValue{Group: name, Exists: g.Exists, State: g.State, Epoch: g.Epoch}
	if g.Protocol != "" {
		body.Protocol = &g.Protocol
	}
	for _, m := range g.Members {
		entry := &wire.GroupMemberEntry{MemberId: m.MemberID, InstanceId: m.InstanceID}
		topics := make([]string, 0, len(m.Assignment))
		for topic := range m.Assignment {
			topics = append(topics, topic)
		}
		sort.Strings(topics)
		for _, topic := range topics {
			partitions := append([]int32(nil), m.Assignment[topic]...)
			sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
			entry.Assignment = append(entry.Assignment, &wire.GroupAssignedTopic{Topic: topic, Partitions: partitions})
		}
		body.Members = append(body.Members, entry)
	}
	return &wire.StateValue{Value: &wire.StateValue_GroupState{GroupState: body}}
}

func offsetsValue(offsets map[cluster.Partition]cluster.PartitionOffsets) *wire.StateValue {
	body := &wire.PartitionOffsetsValue{}
	for _, p := range sortedPartitions(offsets) {
		o := offsets[p]
		lso := o.LastStableOffset
		body.Offsets = append(body.Offsets, &wire.PartitionOffsetEntry{
			Partition: partitionRef(p), LogStart: o.LogStart, HighWatermark: o.HighWatermark, LastStableOffset: &lso,
		})
	}
	return &wire.StateValue{Value: &wire.StateValue_PartitionOffsets{PartitionOffsets: body}}
}
