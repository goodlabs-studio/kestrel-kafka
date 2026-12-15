// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The transactional offset client (S24c): a classic group member that finds its coordinator, joins and syncs over its own connection, a transaction that stages an offset for the group
// (AddOffsetsToTxn, then TxnOffsetCommit over the member's connection), and the stable offset fetch that is answered UNSTABLE_OFFSET_COMMIT while the offset is pending. The application is
// told what to ask and never what the coordinator must answer.

// groupMembership is the identity a group member of the application holds after it joined.
type groupMembership struct {
	memberID   string
	generation int32
	leader     bool
}

const memberIDRequired = 79

// groupExchange performs the exchanges that discover the coordinator, join and sync; the others are not operations of this application and are refused by name.
func (c *ConsumerClient) groupExchange(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetGroupExchange()
	actor := action.GetActor()
	group := call.Opened.Group(actor)
	timeout := millis(action.GetTimeoutMillis())
	w, err := c.wireOfActor(actor)
	if err != nil {
		return nil, err
	}
	var code int32
	switch action.GetOperation() {
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_DISCOVER:
		found, err := findCoordinator(w, coordinatorGroup, group, timeout)
		if err != nil {
			return nil, err
		}
		code = int32(found.ErrorCode)
		if code == 0 {
			next, err := dialWire(fmt.Sprintf("%s:%d", found.Host, found.Port), timeout)
			if err != nil {
				return nil, err
			}
			c.mu.Lock()
			c.wires[actor] = next
			c.mu.Unlock()
			w.close()
		}
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_JOIN_PHASE_ONE, remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_JOIN:
		code, err = c.join(w, actor, group, call.Opened.Topic, action.GetOperation() == remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_JOIN_PHASE_ONE, timeout)
		if err != nil {
			return nil, err
		}
	case remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_SYNC:
		code, err = c.sync(w, actor, group, call.Opened.Topic, timeout)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: the consumer application's group member discovers its coordinator, joins and syncs over its own connection: the group exchange %s is not performed", bs.ErrUnsupported, action.GetOperation())
	}
	return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP, ErrorCodes: []int32{code}}}}, nil
}

// join asks the coordinator to join the group. The first phase names no member, which is what makes the coordinator assign one (79); the whole join answers that once with it.
func (c *ConsumerClient) join(w *groupWire, actor, group, topic string, firstPhaseOnly bool, timeout time.Duration) (int32, error) {
	c.mu.Lock()
	member := c.memberships[actor]
	c.mu.Unlock()
	ask := func(id string) (*kmsg.JoinGroupResponse, error) {
		request := kmsg.NewPtrJoinGroupRequest()
		request.SetVersion(5)
		request.Group, request.SessionTimeoutMillis, request.RebalanceTimeoutMillis, request.MemberID, request.ProtocolType = group, 30000, 30000, id, "consumer"
		subscription := kmsg.NewConsumerMemberMetadata()
		subscription.Topics = []string{topic}
		protocol := kmsg.NewJoinGroupRequestProtocol()
		protocol.Name, protocol.Metadata = "range", subscription.AppendTo(nil)
		request.Protocols = []kmsg.JoinGroupRequestProtocol{protocol}
		response, err := w.call(request, timeout)
		if err != nil {
			return nil, err
		}
		return response.(*kmsg.JoinGroupResponse), nil
	}
	id := member.memberID
	if firstPhaseOnly {
		id = ""
	}
	first, err := ask(id)
	if err != nil {
		return 0, err
	}
	if first.ErrorCode == memberIDRequired {
		member.memberID = first.MemberID
		if firstPhaseOnly {
			c.keepMember(actor, member)
			return memberIDRequired, nil
		}
		if first, err = ask(member.memberID); err != nil {
			return 0, err
		}
	} else if firstPhaseOnly {
		return int32(first.ErrorCode), nil
	}
	if first.ErrorCode == 0 {
		member.memberID, member.generation, member.leader = first.MemberID, first.Generation, first.MemberID == first.LeaderID
	}
	c.keepMember(actor, member)
	return int32(first.ErrorCode), nil
}

func (c *ConsumerClient) keepMember(actor string, member groupMembership) {
	c.mu.Lock()
	c.memberships[actor] = member
	c.mu.Unlock()
}

// sync sends SyncGroup for the generation joined; the leader assigns partition zero to itself.
func (c *ConsumerClient) sync(w *groupWire, actor, group, topic string, timeout time.Duration) (int32, error) {
	c.mu.Lock()
	member := c.memberships[actor]
	c.mu.Unlock()
	request := kmsg.NewPtrSyncGroupRequest()
	request.SetVersion(3)
	protocolType, protocol := "consumer", "range"
	request.Group, request.Generation, request.MemberID, request.ProtocolType, request.Protocol = group, member.generation, member.memberID, &protocolType, &protocol
	if member.leader {
		assignment := kmsg.NewConsumerMemberAssignment()
		topicAssignment := kmsg.NewConsumerMemberAssignmentTopic()
		topicAssignment.Topic, topicAssignment.Partitions = topic, []int32{0}
		assignment.Topics = []kmsg.ConsumerMemberAssignmentTopic{topicAssignment}
		entry := kmsg.NewSyncGroupRequestGroupAssignment()
		entry.MemberID, entry.MemberAssignment = member.memberID, assignment.AppendTo(nil)
		request.GroupAssignment = []kmsg.SyncGroupRequestGroupAssignment{entry}
	}
	response, err := w.call(request, timeout)
	if err != nil {
		return 0, err
	}
	return int32(response.(*kmsg.SyncGroupResponse).ErrorCode), nil
}

// stageTransactionalOffset ties the group to the transaction (AddOffsetsToTxn at the transaction's own coordinator) and commits the offset (TxnOffsetCommit over the group member's
// connection to its coordinator), both with the identity the transaction was issued; it reports the two answers.
func (c *ConsumerClient) stageTransactionalOffset(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetStageTransactionalOffset()
	writer, err := c.txnWriterOf(action.GetTransactionActor())
	if err != nil {
		return nil, err
	}
	member, err := c.wireOfActor(action.GetGroupActor())
	if err != nil {
		return nil, err
	}
	group := call.Opened.Group(action.GetGroupActor())
	timeout := millis(action.GetTimeoutMillis())
	var add, commit int16
	if c.defect != StagesNothing {
		if add, err = writer.addOffsets(group, timeout); err != nil {
			return nil, err
		}
		if add == 0 {
			request := kmsg.NewPtrTxnOffsetCommitRequest()
			request.SetVersion(3)
			request.TransactionalID, request.Group, request.ProducerID, request.ProducerEpoch, request.Generation, request.MemberID = writer.transactionalID, group, writer.producerID, writer.epoch, -1, ""
			entry := kmsg.NewTxnOffsetCommitRequestTopic()
			entry.Topic = call.Opened.Topic
			partition := kmsg.NewTxnOffsetCommitRequestTopicPartition()
			partition.Partition, partition.Offset, partition.LeaderEpoch = 0, int64(action.GetOffset()), -1
			entry.Partitions = []kmsg.TxnOffsetCommitRequestTopicPartition{partition}
			request.Topics = []kmsg.TxnOffsetCommitRequestTopic{entry}
			response, err := member.call(request, timeout)
			if err != nil {
				return nil, err
			}
			answered := 0
			for _, t := range response.(*kmsg.TxnOffsetCommitResponse).Topics {
				for _, p := range t.Partitions {
					if t.Topic == call.Opened.Topic && p.Partition == 0 {
						commit = p.ErrorCode
						answered++
					}
				}
			}
			if answered != 1 {
				return nil, fmt.Errorf("the TxnOffsetCommit response does not name partition 0 exactly once")
			}
		}
	}
	producer, epoch := writer.producerID, int32(writer.epoch)
	addError, commitError := int32(add), int32(commit)
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetTransactionActor(), StagedOffsets: []*remotev1.ActorStagedOffsetObservation{{Action: call.Ref,
		GroupActor: action.GetGroupActor(), ProducerId: &producer, ProducerEpoch: &epoch, AddOffsetsError: &addError, TxnOffsetCommitError: &commitError}}}}}, nil
}

// stableOffsetFetch asks the member's coordinator for the offset it holds with the stable requirement; an unstable answer is asked again, within the budget, only when the request says so.
func (c *ConsumerClient) stableOffsetFetch(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetStableOffsetFetch()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	group := call.Opened.Group(action.GetActor())
	deadline := time.Now().Add(millis(action.GetTimeoutMillis()))
	attempts := uint32(0)
	for {
		attempts++
		request := kmsg.NewPtrOffsetFetchRequest()
		request.SetVersion(7)
		request.Group, request.RequireStable = group, true
		entry := kmsg.NewOffsetFetchRequestTopic()
		entry.Topic, entry.Partitions = call.Opened.Topic, []int32{0}
		request.Topics = []kmsg.OffsetFetchRequestTopic{entry}
		left := time.Until(deadline)
		if left < time.Millisecond {
			left = time.Millisecond
		}
		response, err := w.call(request, left)
		if err != nil {
			return nil, err
		}
		fetched := response.(*kmsg.OffsetFetchResponse)
		top, partition, offset := int32(fetched.ErrorCode), int32(0), int64(-1)
		if top == 0 {
			found := false
			for _, t := range fetched.Topics {
				for _, p := range t.Partitions {
					if t.Topic == call.Opened.Topic && p.Partition == 0 {
						partition, offset, found = int32(p.ErrorCode), p.Offset, true
					}
				}
			}
			if !found {
				return nil, fmt.Errorf("the OffsetFetch response names no partition zero")
			}
		}
		if action.GetRetryUnstable() && partition == 88 && time.Now().Before(deadline) {
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			continue
		}
		if c.defect == ReportsAPendingOffsetAsStable && partition == 88 {
			top, partition, offset = 0, 0, 6
		}
		observation := &remotev1.ActorStableOffsetObservation{Action: call.Ref, TopError: &top, PartitionError: &partition, Attempts: attempts}
		if top == 0 && partition == 0 {
			observation.Offset = &offset
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), StableOffsets: []*remotev1.ActorStableOffsetObservation{observation}}}}, nil
	}
}
