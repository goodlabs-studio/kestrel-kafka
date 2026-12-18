// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// groupMember is a member of a consumer group in a team's application: the client must keep polling (a member that does not poll leaves the group), so one goroutine
// polls from the member's subscription to its close, and everything the application wants to know about the member is what that goroutine recorded: the values it
// received, the partitions it holds, the partitions it was told to give up and the errors it met.
type groupMember struct {
	client *kgo.Client
	stop   context.CancelFunc
	done   chan struct{}

	mu          sync.Mutex
	changed     chan struct{}
	values      []string
	errors      []string
	assigned    map[int32]bool
	revocations [][]int32
	// joined is set once the client has completed a join of the group: it called its assignment callback, which it does even when nothing was assigned.
	joined bool
}

func (m *groupMember) signal() {
	close(m.changed)
	m.changed = make(chan struct{})
}

// openMember subscribes the member and starts its polling goroutine. The assignment is what the client's own callbacks say: partitions assigned are added, partitions
// revoked (or lost) are removed, and a revocation that gave up partitions is recorded.
func newGroupMember(opts []kgo.Opt) (*groupMember, error) {
	m := &groupMember{assigned: map[int32]bool{}, changed: make(chan struct{}), done: make(chan struct{})}
	opts = append(opts,
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.joined = true
			for _, partitions := range assigned {
				for _, p := range partitions {
					m.assigned[p] = true
				}
			}
			m.signal()
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			m.mu.Lock()
			defer m.mu.Unlock()
			var given []int32
			for _, partitions := range revoked {
				for _, p := range partitions {
					delete(m.assigned, p)
					given = append(given, p)
				}
			}
			if len(given) > 0 {
				sort.Slice(given, func(i, j int) bool { return given[i] < given[j] })
				m.revocations = append(m.revocations, given)
			}
			m.signal()
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			m.mu.Lock()
			defer m.mu.Unlock()
			for _, partitions := range lost {
				for _, p := range partitions {
					delete(m.assigned, p)
				}
			}
			m.signal()
		}))
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	m.client = client
	ctx, stop := context.WithCancel(context.Background())
	m.stop = stop
	go m.poll(ctx)
	return m, nil
}

func (m *groupMember) poll(ctx context.Context) {
	defer close(m.done)
	for ctx.Err() == nil {
		fetches := m.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		for _, failure := range fetches.Errors() {
			m.errors = append(m.errors, failure.Err.Error())
		}
		fetches.EachRecord(func(r *kgo.Record) { m.values = append(m.values, string(r.Value)) })
		m.signal()
		m.mu.Unlock()
	}
}

// await waits until the condition holds or the deadline passes, and says which: what the member did observe is reported either way.
func (m *groupMember) await(ctx context.Context, condition func() bool, timeout time.Duration) (bool, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		m.mu.Lock()
		held := condition()
		changed := m.changed
		m.mu.Unlock()
		if held {
			return true, nil
		}
		select {
		case <-changed:
		case <-deadline.C:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (m *groupMember) partitions() []int32 {
	out := make([]int32, 0, len(m.assigned))
	for p := range m.assigned {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (m *groupMember) close() {
	m.stop()
	<-m.done
	m.client.Close() // leaves the group
}

func (c *ConsumerClient) memberOf(actor string) (*groupMember, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open group member", actor)
	}
	return m, nil
}

// awaitAssignment waits until the named members hold disjoint, non-empty assignments that together cover the partitions asked for, then reports what each holds.
func (c *ConsumerClient) awaitAssignment(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAwaitAssignment()
	members := map[string]*groupMember{}
	for _, actor := range action.GetActors() {
		m, err := c.memberOf(actor)
		if err != nil {
			return nil, err
		}
		members[actor] = m
	}
	covers := func() bool {
		seen := map[int32]bool{}
		total := 0
		for _, m := range members {
			if len(m.assigned) == 0 {
				return false
			}
			total += len(m.assigned)
			for p := range m.assigned {
				seen[p] = true
			}
		}
		return len(seen) == total && total == int(action.GetPartitionCount())
	}
	// the members' views change under their own locks: the joint condition is re-checked on a short bound while one of them is waited on
	deadline := time.Now().Add(millis(action.GetTimeoutMillis()))
	first := members[action.GetActors()[0]]
	for {
		held := true
		for _, m := range members {
			m.mu.Lock()
		}
		held = covers()
		for _, m := range members {
			m.mu.Unlock()
		}
		left := time.Until(deadline)
		if held || left <= 0 {
			break
		}
		if _, err := first.await(ctx, func() bool { return false }, minDuration(50*time.Millisecond, left)); err != nil {
			return nil, err
		}
	}
	snapshot := &remotev1.ActorAssignmentSnapshot{}
	for _, actor := range action.GetActors() {
		m := members[actor]
		m.mu.Lock()
		held := m.partitions()
		m.mu.Unlock()
		if c.defect == ClaimsEveryPartition {
			held = held[:0]
			for p := int32(0); p < int32(action.GetPartitionCount()); p++ {
				held = append(held, p)
			}
		}
		snapshot.Members = append(snapshot.Members, &remotev1.ActorAssignedMember{Actor: actor, Partitions: held})
	}
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: call.Ref, Observation: &remotev1.ActorControlReceipt_Assignment{Assignment: snapshot}}}}, nil
}

// bindPartition gives the single partition the member owns a name the plan's later requests use.
func (c *ConsumerClient) bindPartition(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetBindPartition()
	m, err := c.memberOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	owned := m.partitions()
	m.mu.Unlock()
	if len(owned) != 1 {
		return nil, fmt.Errorf("a binding needs exactly one owned partition: %q owns %v", action.GetActor(), owned)
	}
	c.publisher.bindPartition(action.GetName(), owned[0])
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: call.Ref,
		Observation: &remotev1.ActorControlReceipt_PartitionBinding{PartitionBinding: &remotev1.ActorPartitionBindingSnapshot{Actor: action.GetActor(), Name: action.GetName(), Owned: owned}}}}}, nil
}

// checkRevocations reports the revocation callbacks the member has been given so far.
func (c *ConsumerClient) checkRevocations(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetCheckRevocations()
	m, err := c.memberOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	snapshot := &remotev1.ActorRevocationSnapshot{Actor: action.GetActor()}
	m.mu.Lock()
	if c.defect != HidesTheRevocations {
		for _, given := range m.revocations {
			snapshot.Events = append(snapshot.Events, &remotev1.ActorRevocationObservation{Partitions: append([]int32(nil), given...)})
		}
	}
	m.mu.Unlock()
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: call.Ref, Observation: &remotev1.ActorControlReceipt_Revocations{Revocations: snapshot}}}}, nil
}
