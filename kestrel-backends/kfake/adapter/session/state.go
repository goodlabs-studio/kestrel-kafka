// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
)

// A state witness (ADR-0006 section 3, ADR-0012; #62) is read from kfake's own state, so it is a simulator-truth
// witness: what kfake holds, not necessarily what a real broker's administrative API would answer.
//
// The frontier is the last event the recorder held BEFORE the state was read. kfake handles a request, and so
// applies its effect, within one turn of its request loop, and it answers a state read between turns. Every
// event recorded by that moment is therefore either about a request already applied (RequestObserved, RuleMatched,
// FaultApplied, ResponseWritten) or about nothing that changes state (RuleArmed, ConnectionClosed), so the state
// read afterwards reflects every one of them. It may also reflect later effects: the guarantee is
// at-least-the-frontier, never atomic.

// Provenance names the mechanism that read the state.
const Provenance = "kestrel-kfake: kfake internal state, read between request-loop turns (simulator truth)"

// StateRead is the common part of an answer: the frontier the witness is placed at.
type StateRead struct {
	Frontier uint64
}

// begin fixes the frontier and refuses a closed session.
func (s *Session) begin() (StateRead, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return StateRead{}, ErrAborted
	}
	return StateRead{Frontier: s.rec.Latest()}, nil
}

// CommittedOffsets reads the offsets a group committed.
func (s *Session) CommittedOffsets(group string, partitions []cluster.Partition) (map[cluster.Partition]int64, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return nil, at, err
	}
	offsets, err := s.cl.CommittedOffsets(group, partitions)
	return offsets, at, err
}

// GroupState reads the state of a consumer group.
func (s *Session) GroupState(group string) (cluster.Group, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return cluster.Group{}, at, err
	}
	g, err := s.cl.GroupState(group)
	return g, at, err
}

// TransactionState reads the state of a transactional id, by asking the cluster (see cluster.TransactionState).
func (s *Session) TransactionState(ctx context.Context, id string) (cluster.Transaction, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return cluster.Transaction{}, at, err
	}
	t, err := s.cl.TransactionState(ctx, id)
	return t, at, err
}

// Topology reads the brokers there are and the named topics and group coordinators.
func (s *Session) Topology(topics, groups, transactionalIDs []string, shareKeys ...cluster.ShareCoordinatorKey) (cluster.Topology, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return cluster.Topology{}, at, err
	}
	t, err := s.cl.Topology(topics, groups, transactionalIDs, shareKeys...)
	return t, at, err
}

// ConnectionStats reads the connection accounting of the named brokers, every broker when none is named.
func (s *Session) ConnectionStats(brokers []int32) (map[int32]cluster.ConnStats, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return nil, at, err
	}
	stats, err := s.cl.ConnectionStats(brokers)
	return stats, at, err
}

// PartitionOffsets reads the log start, high watermark and last stable offset of partitions.
func (s *Session) PartitionOffsets(partitions []cluster.Partition) (map[cluster.Partition]cluster.PartitionOffsets, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return nil, at, err
	}
	offsets, err := s.cl.Offsets(partitions)
	return offsets, at, err
}

// ReadLog obtains actual record bytes without introducing SUT traffic.
func (s *Session) ReadLog(ctx context.Context, p cluster.Partition, maxRecords int, committed bool) (cluster.LogRead, StateRead, error) {
	at, err := s.begin()
	if err != nil {
		return cluster.LogRead{}, at, err
	}
	log, err := s.cl.ReadLog(ctx, p, maxRecords, committed)
	return log, at, err
}
