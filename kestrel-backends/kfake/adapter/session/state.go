// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
)

// A state witness (ADR-0006 section 3, ADR-0012; #62) is read from kfake's own state, so it is a simulator-truth
// witness: what kfake holds, not necessarily what a real broker's administrative API would answer.
//
// The frontier is the last event the recorder held BEFORE the state was read, once every response that had reached a client was
// recorded (begin drains them first: a response is visible to its client before its ResponseWritten is recorded). kfake handles a request, and so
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

// recordedLimit bounds how long a state read waits for responses in flight to be recorded.
const recordedLimit = 10 * time.Second

// ErrRecordingBehind is the answer of a state read that could not place its frontier: a response a client can already have read was
// still not recorded after recordedLimit, so any frontier would be short of what the client had been given.
var ErrRecordingBehind = errors.New("a response a client had received was not recorded in time; the state read has no sound frontier")

// begin fixes the frontier and refuses a closed session or a caller that has given up.
//
// A response is visible to its client before its ResponseWritten is recorded, so the frontier is taken only once every response
// that reached a client has been recorded. Otherwise a read made just after a client call returned could be placed before the
// record of the very response that call received, and an observation correlated by frontier would find it "missing". If the
// recorder does not catch up within recordedLimit the read fails; it never answers with a frontier that may be short.
func (s *Session) begin(ctx context.Context) (StateRead, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return StateRead{}, ErrAborted
	}
	if err := awaitSettled(ctx, s.AwaitRecorded); err != nil {
		return StateRead{}, err
	}
	return StateRead{Frontier: s.rec.Latest()}, nil
}

// Settle makes the record of every response a client has already been given precede whatever the caller does next. A control action
// (arming or disarming a rule, releasing a hold, a mutation) is taken after the workload reached a checkpoint, that is after clients read
// their responses; without this the action's own events could be sequenced before the record of a response its client had already read,
// and a trace consumer would read the action as having come first. It refuses, as a state read does, when the recording is too far behind
// to give that order.
func (s *Session) Settle(ctx context.Context) error {
	if s.Closed() {
		return ErrAborted
	}
	return awaitSettled(ctx, s.AwaitRecorded)
}

// awaitSettled drains the responses in flight with await (Session.AwaitRecorded). It refuses if the caller gave up first (the
// caller's own error is the answer, not a verdict about the recorder) or if any response is still unrecorded afterwards.
func awaitSettled(ctx context.Context, await func(context.Context, time.Duration) int) error {
	outstanding := await(ctx, recordedLimit)
	if err := ctx.Err(); err != nil {
		return err
	}
	if outstanding > 0 {
		return ErrRecordingBehind
	}
	return nil
}

// CommittedOffsets reads the offsets a group committed.
func (s *Session) CommittedOffsets(ctx context.Context, group string, partitions []cluster.Partition) (map[cluster.Partition]int64, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return nil, at, err
	}
	offsets, err := s.cl.CommittedOffsets(group, partitions)
	return offsets, at, err
}

// GroupState reads the state of a consumer group.
func (s *Session) GroupState(ctx context.Context, group string) (cluster.Group, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return cluster.Group{}, at, err
	}
	g, err := s.cl.GroupState(group)
	return g, at, err
}

// TransactionState reads the state of a transactional id, by asking the cluster (see cluster.TransactionState).
func (s *Session) TransactionState(ctx context.Context, id string) (cluster.Transaction, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return cluster.Transaction{}, at, err
	}
	t, err := s.cl.TransactionState(ctx, id)
	return t, at, err
}

// Topology reads the brokers there are and the named topics and group coordinators.
func (s *Session) Topology(ctx context.Context, topics, groups, transactionalIDs []string, shareKeys ...cluster.ShareCoordinatorKey) (cluster.Topology, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return cluster.Topology{}, at, err
	}
	t, err := s.cl.Topology(topics, groups, transactionalIDs, shareKeys...)
	return t, at, err
}

// ConnectionStats reads the connection accounting of the named brokers, every broker when none is named.
func (s *Session) ConnectionStats(ctx context.Context, brokers []int32) (map[int32]cluster.ConnStats, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return nil, at, err
	}
	stats, err := s.cl.ConnectionStats(brokers)
	return stats, at, err
}

// PartitionOffsets reads the log start, high watermark and last stable offset of partitions.
func (s *Session) PartitionOffsets(ctx context.Context, partitions []cluster.Partition) (map[cluster.Partition]cluster.PartitionOffsets, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return nil, at, err
	}
	offsets, err := s.cl.Offsets(partitions)
	return offsets, at, err
}

// ReadLog obtains actual record bytes without introducing SUT traffic.
func (s *Session) ReadLog(ctx context.Context, p cluster.Partition, maxRecords int, committed bool) (cluster.LogRead, StateRead, error) {
	at, err := s.begin(ctx)
	if err != nil {
		return cluster.LogRead{}, at, err
	}
	log, err := s.cl.ReadLog(ctx, p, maxRecords, committed)
	return log, at, err
}
