// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// GroupDefect is what a faulty group tool does. GroupHonest is the tool that does what it reports.
type GroupDefect int

const (
	GroupHonest GroupDefect = iota
	// ForgetsToReport performs the exchanges, lookups and commits and says nothing of them.
	ForgetsToReport
	// CommitsAnotherOffset commits one more than the offset it was asked to, and reports honestly what the broker answered.
	CommitsAnotherOffset
	// CommitsThePrimaryTopic commits to the primary topic whatever topic the request addressed, and reports the topic it was asked.
	CommitsThePrimaryTopic
	// ReportsEveryCommitAsAccepted says every commit was accepted whatever the broker answered.
	ReportsEveryCommitAsAccepted
	// NamesTheWrongCoordinator reports another broker than the one a lookup named.
	NamesTheWrongCoordinator
)

// Unreported is the negative control of a consumer that performs every operation it is handed and reports none of them: whatever the cluster then shows, KESTREL
// cannot tell the run from one whose operations were skipped, so the verdict is INVALID and never a pass.
func Unreported(binding *bs.Binding) *bs.Binding {
	for name, operation := range binding.Operations {
		binding.Operations[name] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
			_, err := operation(ctx, call)
			return nil, err
		}
	}
	return binding
}

// GroupClient is a team's group tooling: the order publisher (a publisher on franz-go) with an offset tool that talks to the group coordinator itself. It
// discovers the coordinator of the group the plan declares for its actor, commits and fetches offsets without joining the group, and looks coordinators up,
// over plain Kafka protocol frames encoded with the client library's message types. It is told what to do and which group an actor commits for (the
// configuration of its actors, never what the experiment expects) and reports what the cluster answered, exactly as received.
type GroupClient struct {
	publisher *OrderPublisher
	defect    GroupDefect

	mu    sync.Mutex
	wires map[string]*groupWire
}

// NewGroupClient is the tool; the defect is its negative control.
func NewGroupClient(defect GroupDefect) *GroupClient {
	return &GroupClient{publisher: NewOrderPublisher(true), defect: defect, wires: map[string]*groupWire{}}
}

// Binding registers the publisher's operations and the group tool's.
func (g *GroupClient) Binding() *bs.Binding {
	binding := g.publisher.Binding()
	binding.Product = g
	binding.Operations["close"] = g.close
	binding.Operations["group_exchange"] = g.groupExchange
	binding.Operations["lookup_coordinator"] = g.lookupCoordinator
	binding.Operations["partitioned_offset_commit"] = g.partitionedCommit
	binding.Operations["partitioned_offset_fetch"] = g.partitionedFetch
	return binding
}

// Open remembers where the cluster is and which group each actor commits for.
func (g *GroupClient) Open(ctx context.Context, opened bs.Opened) error {
	g.releaseWires()
	return g.publisher.Open(ctx, opened)
}

// Release closes every client and connection the tool opened.
func (g *GroupClient) Release(ctx context.Context) error {
	g.releaseWires()
	return g.publisher.Release(ctx)
}

func (g *GroupClient) releaseWires() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for actor, w := range g.wires {
		w.close()
		delete(g.wires, actor)
	}
}

func (g *GroupClient) close(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	g.mu.Lock()
	if w, ok := g.wires[call.Action.GetClose().GetActor()]; ok {
		w.close()
		delete(g.wires, call.Action.GetClose().GetActor())
	}
	g.mu.Unlock()
	return g.publisher.closePublisher(ctx, call)
}

// wireOf is the actor's connection, opened to the first bootstrap server when it has none.
func (g *GroupClient) wireOf(actor string, call *bs.Call, timeout time.Duration) (*groupWire, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if w, ok := g.wires[actor]; ok {
		return w, nil
	}
	if len(call.Opened.BootstrapServers) == 0 {
		return nil, errors.New("the host named no bootstrap server")
	}
	w, err := dialWire(call.Opened.BootstrapServers[0], timeout)
	if err != nil {
		return nil, err
	}
	g.wires[actor] = w
	return w, nil
}

// groupOf is the group the plan declares for the actor; a binding that was not told commits for no group at all rather than one of its own choosing.
func groupOf(call *bs.Call, actor string) (string, error) {
	group := call.Opened.Group(actor)
	if group == "" {
		return "", fmt.Errorf("the plan declares no group for actor %q (the host sent no configuration of it)", actor)
	}
	return group, nil
}

func millis(v uint32) time.Duration { return time.Duration(v) * time.Millisecond }

func (g *GroupClient) groupExchange(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetGroupExchange()
	group, err := groupOf(call, action.GetActor())
	if err != nil {
		return nil, err
	}
	timeout := millis(action.GetTimeoutMillis())
	wire, err := g.wireOf(action.GetActor(), call, timeout)
	if err != nil {
		return nil, err
	}
	var code int32
	var offset *int64
	switch action.GetOperation() {
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_DISCOVER:
		found, err := findCoordinator(wire, coordinatorGroup, group, timeout)
		if err != nil {
			return nil, err
		}
		code = int32(found.ErrorCode)
		if code == 0 {
			// A discovered coordinator is where the tool talks to from then on: the actor's connection moves to it.
			next, err := dialWire(fmt.Sprintf("%s:%d", found.Host, found.Port), timeout)
			if err != nil {
				return nil, err
			}
			g.mu.Lock()
			g.wires[action.GetActor()] = next
			g.mu.Unlock()
			wire.close()
		}
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_COMMIT:
		asked := action.GetOffset()
		if g.defect == CommitsAnotherOffset {
			asked++
		}
		results, err := commitOffsets(wire, call.Opened.Topic, group, []*remotev1.ActorCommitOffset{{Partition: 0, Offset: asked}}, timeout)
		if err != nil {
			return nil, err
		}
		code = results[0].Error
		if g.defect == ReportsEveryCommitAsAccepted {
			code = 0
		}
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_FETCH:
		results, err := fetchOffsets(wire, call.Opened.Topic, group, []uint32{0}, timeout)
		if err != nil {
			return nil, err
		}
		code = results[0].Error
		if code == 0 && !results[0].Absent {
			offset = results[0].Offset
		}
	default:
		return nil, fmt.Errorf("the group tool does not perform the group operation %s", action.GetOperation())
	}
	if g.defect == ForgetsToReport {
		return nil, nil
	}
	return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP,
		ErrorCodes: []int32{code}, Offset: offset}}}, nil
}

func (g *GroupClient) lookupCoordinator(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetLookupCoordinator()
	if len(action.GetKeyNames()) != 1 {
		return nil, fmt.Errorf("the group tool looks up one coordinator key at a time, the request names %d", len(action.GetKeyNames()))
	}
	key := action.GetKeyNames()[0]
	kind := coordinatorGroup
	if action.GetKind() != remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP {
		kind = coordinatorTransaction
	}
	timeout := millis(action.GetTimeoutMillis())
	wire, err := g.wireOf(action.GetActor(), call, timeout)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(timeout)
	var preceding []int32
	for {
		found, err := findCoordinator(wire, kind, key, timeout)
		if err != nil {
			return nil, err
		}
		// Only the coordinator's own retriable answers (load in progress, not available) are repeated, and each one is reported.
		if action.GetRetryRetriable() && (found.ErrorCode == 14 || found.ErrorCode == 15) && time.Now().Before(deadline) {
			preceding = append(preceding, int32(found.ErrorCode))
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			continue
		}
		code, node := int32(found.ErrorCode), found.NodeID
		observed := &remotev1.CoordinatorKeyObservation{Key: key, ErrorCode: &code}
		if code == 0 {
			if g.defect == NamesTheWrongCoordinator {
				node++
			}
			observed.Node, observed.Endpoint = &node, fmt.Sprintf("%s:%d", found.Host, found.Port)
		} else {
			minusOne := int32(-1)
			observed.Node = &minusOne
		}
		if g.defect == ForgetsToReport {
			return nil, nil
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), CoordinatorLookups: []*remotev1.ActorCoordinatorLookupObservation{{
			Action: call.Ref, Kind: action.GetKind(), Version: action.GetVersion(), Attempts: uint32(len(preceding) + 1), PrecedingErrors: preceding,
			Keys: []*remotev1.CoordinatorKeyObservation{observed}}}}}}, nil
	}
}

func (g *GroupClient) partitionedCommit(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetPartitionedOffsetCommit()
	group, err := groupOf(call, action.GetActor())
	if err != nil {
		return nil, err
	}
	timeout := millis(action.GetTimeoutMillis())
	wire, err := g.wireOf(action.GetActor(), call, timeout)
	if err != nil {
		return nil, err
	}
	asked := make([]*remotev1.ActorCommitOffset, 0, len(action.GetOffsets()))
	for _, o := range action.GetOffsets() {
		next := o.GetOffset()
		if g.defect == CommitsAnotherOffset {
			next++
		}
		asked = append(asked, &remotev1.ActorCommitOffset{Partition: o.GetPartition(), Offset: next})
	}
	topic := topicOf(call, action.GetTopic())
	sent := topic
	if g.defect == CommitsThePrimaryTopic {
		sent = call.Opened.Topic
	}
	results, err := commitOffsets(wire, sent, group, asked, timeout)
	if err != nil {
		return nil, err
	}
	if g.defect == ReportsEveryCommitAsAccepted {
		for _, r := range results {
			r.Error = 0
		}
	}
	return g.offsetReceipt(action.GetActor(), call, topic, results), nil
}

func (g *GroupClient) partitionedFetch(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetPartitionedOffsetFetch()
	group, err := groupOf(call, action.GetActor())
	if err != nil {
		return nil, err
	}
	timeout := millis(action.GetTimeoutMillis())
	wire, err := g.wireOf(action.GetActor(), call, timeout)
	if err != nil {
		return nil, err
	}
	topic := topicOf(call, action.GetTopic())
	results, err := fetchOffsets(wire, topic, group, action.GetPartitions(), timeout)
	if err != nil {
		return nil, err
	}
	return g.offsetReceipt(action.GetActor(), call, topic, results), nil
}

func (g *GroupClient) offsetReceipt(actor string, call *bs.Call, topic string, results []*remotev1.ActorPartitionOffset) *remotev1.ActorCompletionReport {
	if g.defect == ForgetsToReport {
		return nil
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: actor, PartitionedOffsets: []*remotev1.ActorPartitionedOffsetObservation{{
		Action: call.Ref, Topic: topic, Results: results}}}}}
}

// ---- the frames ----

// groupWire is one plaintext connection with one request in flight: the frames are the Kafka protocol's, the answer is read as it came and nothing is retried.
type groupWire struct {
	conn        net.Conn
	correlation int32
}

func dialWire(address string, timeout time.Duration) (*groupWire, error) {
	conn, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		return nil, err
	}
	return &groupWire{conn: conn}, nil
}

func (w *groupWire) close() { _ = w.conn.Close() }

// call writes the request at the version it carries and reads the response to it.
func (w *groupWire) call(request kmsg.Request, timeout time.Duration) (kmsg.Response, error) {
	w.correlation++
	frame := make([]byte, 0, 64)
	frame = binary.BigEndian.AppendUint16(frame, uint16(request.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(request.GetVersion()))
	frame = binary.BigEndian.AppendUint32(frame, uint32(w.correlation))
	client := "group-client"
	frame = binary.BigEndian.AppendUint16(frame, uint16(len(client)))
	frame = append(frame, client...)
	if request.IsFlexible() {
		frame = append(frame, 0) // no tagged fields
	}
	frame = request.AppendTo(frame)
	_ = w.conn.SetDeadline(time.Now().Add(timeout))
	if _, err := w.conn.Write(binary.BigEndian.AppendUint32(nil, uint32(len(frame)))); err != nil {
		return nil, err
	}
	if _, err := w.conn.Write(frame); err != nil {
		return nil, err
	}
	var size [4]byte
	if _, err := io.ReadFull(w.conn, size[:]); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(w.conn, body); err != nil {
		return nil, err
	}
	if len(body) < 4 || int32(binary.BigEndian.Uint32(body[:4])) != w.correlation {
		return nil, errors.New("the response is not the answer to the request")
	}
	body = body[4:]
	// the response header of ApiVersions is version 0 whatever the version of the request: it has no tagged fields to skip
	if request.IsFlexible() && request.Key() != int16(kmsg.ApiVersions) {
		if len(body) == 0 || body[0] != 0 {
			return nil, errors.New("unexpected tagged fields in a response header")
		}
		body = body[1:]
	}
	response := request.ResponseKind()
	response.SetVersion(request.GetVersion())
	if err := response.ReadFrom(body); err != nil {
		return nil, err
	}
	return response, nil
}

func findCoordinator(w *groupWire, kind int8, key string, timeout time.Duration) (*kmsg.FindCoordinatorResponse, error) {
	request := kmsg.NewPtrFindCoordinatorRequest()
	request.SetVersion(3)
	request.CoordinatorKey, request.CoordinatorType = key, kind
	response, err := w.call(request, timeout)
	if err != nil {
		return nil, err
	}
	return response.(*kmsg.FindCoordinatorResponse), nil
}

// commitOffsets is one memberless OffsetCommit (v7): each partition's own answer, in the order asked, with the offset the request carried for it.
func commitOffsets(w *groupWire, topic, group string, offsets []*remotev1.ActorCommitOffset, timeout time.Duration) ([]*remotev1.ActorPartitionOffset, error) {
	request := kmsg.NewPtrOffsetCommitRequest()
	request.SetVersion(7)
	request.Group, request.Generation, request.MemberID = group, -1, ""
	entry := kmsg.NewOffsetCommitRequestTopic()
	entry.Topic = topic
	for _, o := range offsets {
		p := kmsg.NewOffsetCommitRequestTopicPartition()
		p.Partition, p.Offset, p.LeaderEpoch = int32(o.GetPartition()), o.GetOffset(), -1
		empty := ""
		p.Metadata = &empty
		entry.Partitions = append(entry.Partitions, p)
	}
	request.Topics = []kmsg.OffsetCommitRequestTopic{entry}
	response, err := w.call(request, timeout)
	if err != nil {
		return nil, err
	}
	answered := map[int32]int16{}
	for _, t := range response.(*kmsg.OffsetCommitResponse).Topics {
		if t.Topic == topic {
			for _, p := range t.Partitions {
				answered[p.Partition] = p.ErrorCode
			}
		}
	}
	results := make([]*remotev1.ActorPartitionOffset, 0, len(offsets))
	for _, o := range offsets {
		code, ok := answered[int32(o.GetPartition())]
		if !ok {
			return nil, fmt.Errorf("the OffsetCommit response does not name partition %d", o.GetPartition())
		}
		offset := o.GetOffset()
		results = append(results, &remotev1.ActorPartitionOffset{Partition: o.GetPartition(), Offset: &offset, Error: int32(code)})
	}
	return results, nil
}

// fetchOffsets is one OffsetFetch (v7): each partition's error and committed offset (none when it has no commit), in the order asked.
func fetchOffsets(w *groupWire, topic, group string, partitions []uint32, timeout time.Duration) ([]*remotev1.ActorPartitionOffset, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.SetVersion(7)
	request.Group = group
	entry := kmsg.NewOffsetFetchRequestTopic()
	entry.Topic = topic
	for _, p := range partitions {
		entry.Partitions = append(entry.Partitions, int32(p))
	}
	request.Topics = []kmsg.OffsetFetchRequestTopic{entry}
	response, err := w.call(request, timeout)
	if err != nil {
		return nil, err
	}
	fetched := response.(*kmsg.OffsetFetchResponse)
	answered := map[int32]kmsg.OffsetFetchResponseTopicPartition{}
	for _, t := range fetched.Topics {
		if t.Topic == topic {
			for _, p := range t.Partitions {
				answered[p.Partition] = p
			}
		}
	}
	results := make([]*remotev1.ActorPartitionOffset, 0, len(partitions))
	for _, p := range partitions {
		answer, ok := answered[int32(p)]
		switch {
		case fetched.ErrorCode != 0:
			results = append(results, &remotev1.ActorPartitionOffset{Partition: p, Error: int32(fetched.ErrorCode)})
		case !ok:
			return nil, fmt.Errorf("the OffsetFetch response does not name partition %d", p)
		case answer.ErrorCode != 0:
			results = append(results, &remotev1.ActorPartitionOffset{Partition: p, Error: int32(answer.ErrorCode)})
		case answer.Offset < 0:
			results = append(results, &remotev1.ActorPartitionOffset{Partition: p, Absent: true})
		default:
			offset := answer.Offset
			results = append(results, &remotev1.ActorPartitionOffset{Partition: p, Offset: &offset})
		}
	}
	return results, nil
}

// The coordinator types of a FindCoordinator request.
const (
	coordinatorGroup       int8 = 0
	coordinatorTransaction int8 = 1
)
