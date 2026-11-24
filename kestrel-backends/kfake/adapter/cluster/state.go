package cluster

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// ErrUnavailable is returned when the cluster could not answer a state read in time: the state exists and
// could be read, but not now (kfake answers its readers from its request loop, which a closing or wedged
// cluster does not run). The control layer reports it as an unavailable witness, never as a failure and
// never as an empty answer.
var ErrUnavailable = errors.New("the cluster did not answer a state read in time")

// StateReadTimeout bounds one read of broker state.
var StateReadTimeout = 10 * time.Second

// Partition names one partition of a topic.
type Partition struct {
	Topic     string
	Partition int32
}

// PartitionOffsets is where the log of a partition starts and ends, as kfake holds it.
type PartitionOffsets struct {
	LogStart         int64
	HighWatermark    int64
	LastStableOffset int64
}

// read runs fn, which asks kfake (which answers from its request loop), and gives up after StateReadTimeout.
// The cluster's lock is not held while kfake answers, so a slow read never blocks the cluster's own bookkeeping.
func (c *Cluster) read(fn func()) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return ErrClosed
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	timer := time.NewTimer(StateReadTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
		return ErrUnavailable
	}
}

// CommittedOffsets are the offsets group has committed, by partition. A partition the group has no commit for is
// absent (never offset 0), and a group that does not exist has no commits. When partitions is not empty only
// those are reported.
func (c *Cluster) CommittedOffsets(group string, partitions []Partition) (map[Partition]int64, error) {
	var info *groupCommits
	if err := c.read(func() { info = c.groupCommits(group) }); err != nil {
		return nil, err
	}
	want := map[Partition]bool{}
	for _, p := range partitions {
		want[p] = true
	}
	out := map[Partition]int64{}
	if info == nil {
		return out, nil
	}
	for p, offset := range info.commits {
		if len(want) == 0 || want[p] {
			out[p] = offset
		}
	}
	return out, nil
}

// GroupMember is one member of a group as kfake holds it.
type GroupMember struct {
	MemberID   string
	InstanceID *string
	Assignment map[string][]int32
}

// Group is a consumer group as kfake holds it. Exists is false for a group kfake has never heard of; then nothing
// else is set. Epoch is the generation of a classic group or the group epoch of a KIP-848 group.
type Group struct {
	Exists  bool
	State   string
	Epoch   int64
	Members []GroupMember
	// Protocol is "classic" or "consumer", from the join requests this cluster saw for the group; empty when none was seen,
	// which is not a default: kfake does not say which protocol a group uses, so it is learned only from traffic.
	Protocol string
}

// groupProtocols learns which protocol a group uses from the requests that reach the cluster, because kfake does not
// say. A request that carries a member epoch (ConsumerGroupHeartbeat) is the consumer protocol; JoinGroup, SyncGroup,
// Heartbeat and LeaveGroup are the classic one. The latest wins, since an empty group may change protocol; a group
// no member ever joined has none, and that is reported as unknown.
type groupProtocols struct {
	mu sync.Mutex
	m  map[string]string
}

func (g *groupProtocols) note(r requestmatch.Request) {
	if r.Group == nil || r.Group.Group == "" {
		return
	}
	var protocol string
	switch kmsg.Key(r.API) {
	case kmsg.ConsumerGroupHeartbeat:
		protocol = "consumer"
	case kmsg.JoinGroup, kmsg.SyncGroup, kmsg.Heartbeat, kmsg.LeaveGroup:
		protocol = "classic"
	default:
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.m == nil {
		g.m = map[string]string{}
	}
	g.m[r.Group.Group] = protocol
}

func (g *groupProtocols) of(group string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.m[group]
}

// GroupState reads the state of a group. A group kfake does not know is Exists == false, never an empty group.
func (c *Cluster) GroupState(group string) (Group, error) {
	var out Group
	if err := c.read(func() {
		gi := c.c.GroupInfo(group)
		if gi == nil {
			return
		}
		out = Group{Exists: true, State: gi.State, Epoch: int64(gi.Epoch), Protocol: c.protocols.of(group)}
		for _, m := range gi.Members {
			out.Members = append(out.Members, GroupMember{MemberID: m.MemberID, InstanceID: m.InstanceID, Assignment: m.Assignment})
		}
	}); err != nil {
		return Group{}, err
	}
	return out, nil
}

// Transaction is the state of one transactional id as the cluster reports it to DescribeTransactions. Exists is false for
// an id the cluster has no producer for; then nothing else is set.
type Transaction struct {
	Exists        bool
	State         string // as kfake names it: Ongoing, or Empty when the producer has no transaction open
	ProducerID    int64
	ProducerEpoch int32
	TimeoutMillis int32
	// StartMillis is when the open transaction began, in epoch milliseconds, or -1 when none is open.
	StartMillis int64
	// Partitions are the partitions the open transaction has added, in topic and partition order.
	Partitions []Partition
}

// TransactionState reads the state of a transactional id by asking the cluster itself, with the request DescribeTransactions,
// on a connection of the backend's own (see own.go): kfake exports no transaction state, and the answer is what it holds.
// The request goes to each broker in turn until one is the id's coordinator. The backend's own connection is trusted by
// the patched kfake without being a principal, so the read works on a cluster that authenticates its clients too.
func (c *Cluster) TransactionState(ctx context.Context, id string) (Transaction, error) {
	n := c.tr.ownListeners()
	if n == 0 {
		return Transaction{}, ErrClosed
	}
	var lastErr error
	for i := 0; i < n; i++ {
		req := kmsg.NewPtrDescribeTransactionsRequest()
		req.TransactionalIDs = []string{id}
		resp, err := c.ownRequest(ctx, i, req)
		if err != nil {
			if errors.Is(err, ErrClosed) || ctx.Err() != nil {
				return Transaction{}, err
			}
			lastErr = err
			continue
		}
		states := resp.(*kmsg.DescribeTransactionsResponse).TransactionStates
		if len(states) != 1 || states[0].TransactionalID != id {
			return Transaction{}, fmt.Errorf("%w: the cluster answered for %d transactional ids, not the one asked", ErrUnavailable, len(states))
		}
		st := states[0]
		switch st.ErrorCode {
		case 0:
		case kerr.NotCoordinator.Code:
			lastErr = fmt.Errorf("broker %d is not the coordinator of the transactional id", i)
			continue
		case kerr.TransactionalIDNotFound.Code:
			return Transaction{}, nil
		default:
			return Transaction{}, fmt.Errorf("%w: the cluster answered %s", ErrUnavailable, kerr.ErrorForCode(st.ErrorCode))
		}
		out := Transaction{Exists: true, State: st.State, ProducerID: st.ProducerID, ProducerEpoch: int32(st.ProducerEpoch), TimeoutMillis: st.TimeoutMillis, StartMillis: st.StartTimestamp}
		for _, t := range st.Topics {
			for _, p := range t.Partitions {
				out.Partitions = append(out.Partitions, Partition{Topic: t.Topic, Partition: p})
			}
		}
		sort.Slice(out.Partitions, func(a, b int) bool {
			if out.Partitions[a].Topic != out.Partitions[b].Topic {
				return out.Partitions[a].Topic < out.Partitions[b].Topic
			}
			return out.Partitions[a].Partition < out.Partitions[b].Partition
		})
		return out, nil
	}
	return Transaction{}, fmt.Errorf("%w: no broker answered for the transactional id: %v", ErrUnavailable, lastErr)
}

// PartitionLeader is the leader of one partition. LeaderEpoch is how many times kfake moved the partition to another
// leader (its partition epoch).
type PartitionLeader struct {
	Partition   int32
	Leader      int32
	LeaderEpoch int32
}

// TopicTopology is one topic. Exists is false for a topic kfake does not have; then nothing else is set.
type TopicTopology struct {
	Topic             string
	Exists            bool
	TopicID           string
	ReplicationFactor int32
	Partitions        []PartitionLeader
}

// GroupCoordinator is the broker that coordinates a group.
type GroupCoordinator struct {
	Group       string
	Coordinator int32
}

// Topology is the brokers there are, in id order, and the topics and group coordinators that were asked for, in name
// order.
type Topology struct {
	Brokers      []int32
	Topics       []TopicTopology
	Coordinators []GroupCoordinator
}

// Topology reads the topology: the brokers the cluster has now (from its own bookkeeping, which kfake mirrors), and
// the named topics and groups from kfake. A topic kfake does not have is Exists == false.
func (c *Cluster) Topology(topics, groups []string) (Topology, error) {
	topics = sortedCopy(topics)
	groups = sortedCopy(groups)
	var out Topology
	c.mu.Lock()
	out.Brokers = append(out.Brokers, c.sortedIDs()...)
	c.mu.Unlock()
	if err := c.read(func() {
		for _, name := range topics {
			info := c.c.TopicInfo(name)
			if info == nil {
				out.Topics = append(out.Topics, TopicTopology{Topic: name})
				continue
			}
			entry := TopicTopology{Topic: name, Exists: true, TopicID: hex.EncodeToString(info.TopicID[:]), ReplicationFactor: int32(info.NumReplicas)}
			for _, p := range c.c.PartitionInfos(name) {
				entry.Partitions = append(entry.Partitions, PartitionLeader{Partition: p.Partition, Leader: p.Leader, LeaderEpoch: p.Epoch})
			}
			sort.Slice(entry.Partitions, func(i, j int) bool { return entry.Partitions[i].Partition < entry.Partitions[j].Partition })
			out.Topics = append(out.Topics, entry)
		}
		for _, g := range groups {
			out.Coordinators = append(out.Coordinators, GroupCoordinator{Group: g, Coordinator: c.c.CoordinatorFor(g)})
		}
	}); err != nil {
		return Topology{}, err
	}
	return out, nil
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

type groupCommits struct{ commits map[Partition]int64 }

func (c *Cluster) groupCommits(group string) *groupCommits {
	gi := c.c.GroupInfo(group)
	if gi == nil {
		return nil
	}
	out := &groupCommits{commits: map[Partition]int64{}}
	for topic, parts := range gi.Commits {
		for partition, commit := range parts {
			out.commits[Partition{Topic: topic, Partition: partition}] = commit.Offset
		}
	}
	return out
}

// Offsets are the log start, high watermark and last stable offset of each partition. A partition that does not
// exist is ErrNotFound for the whole read: no partition is answered with zero offsets.
func (c *Cluster) Offsets(partitions []Partition) (map[Partition]PartitionOffsets, error) {
	sorted := append([]Partition(nil), partitions...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Topic != sorted[j].Topic {
			return sorted[i].Topic < sorted[j].Topic
		}
		return sorted[i].Partition < sorted[j].Partition
	})
	out := make(map[Partition]PartitionOffsets, len(sorted))
	var missing *Partition
	if err := c.read(func() {
		for i := range sorted {
			p := sorted[i]
			info := c.c.PartitionInfo(p.Topic, p.Partition)
			if info == nil {
				missing = &p
				return
			}
			out[p] = PartitionOffsets{LogStart: info.LogStartOffset, HighWatermark: info.HighWatermark, LastStableOffset: info.LastStableOffset}
		}
	}); err != nil {
		return nil, err
	}
	if missing != nil {
		return nil, fmt.Errorf("%w: partition %s-%d does not exist", ErrNotFound, missing.Topic, missing.Partition)
	}
	return out, nil
}
