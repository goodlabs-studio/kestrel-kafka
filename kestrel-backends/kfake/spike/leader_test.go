// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Spike 4: leader changes.
//
// KESTREL need: change a partition's leader deterministically, including at the same
// moment a matching request is intercepted and while a request is outstanding.

func otherNode(current int32) int32 {
	return (current + 1) % 3
}

func TestMoveLeaderBetweenRequests(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)

	before := c.PartitionInfo(topic, 0)
	for i := 1; i <= 3; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("r%d", i))
	}

	target := otherNode(before.Leader)
	if err := c.MoveTopicPartition(topic, 0, target); err != nil {
		t.Fatalf("move: %v", err)
	}
	after := c.PartitionInfo(topic, 0)
	expect(t, "leader", after.Leader, target)
	if after.Epoch <= before.Epoch {
		t.Fatalf("leader epoch did not advance: %d -> %d", before.Epoch, after.Epoch)
	}

	for i := 4; i <= 6; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("r%d", i))
	}
	expect(t, "contents", stored(t, c, 0), sequence(6))
}

// A control function can mutate cluster state and answer the request in one step. The run
// loop is occupied by the control meanwhile, so no other request interleaves between the
// mutation and the answer. This is the "fail the request AND change the leader" case.
func TestMutateAndAnswerInsideOneControl(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)
	before := c.PartitionInfo(topic, 0)
	target := otherNode(before.Leader)

	var seen atomic.Int64
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) != 3 {
			return nil, nil, false
		}
		if err := c.MoveTopicPartition(topic, 0, target); err != nil {
			t.Errorf("move inside control: %v", err)
		}
		req := r.(*kmsg.ProduceRequest)
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		for _, tp := range req.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic, rt.TopicID = tp.Topic, tp.TopicID
			for _, p := range tp.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = kerr.NotLeaderForPartition.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})

	produceAll(t, cl, 5)

	expect(t, "leader after", c.PartitionInfo(topic, 0).Leader, target)
	expect(t, "contents", stored(t, c, 0), sequence(5))
}

// Hold a request, change the leader while it is outstanding, then let it proceed. The
// request reaches the broker that no longer leads, which must reject it, and the client
// recovers by refreshing metadata.
func TestMoveLeaderWhileARequestIsOutstanding(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)
	before := c.PartitionInfo(topic, 0)
	target := otherNode(before.Leader)

	produces := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})

	var seen atomic.Int64
	held := make(chan struct{})
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) != 3 {
			return nil, nil, false
		}
		close(held)
		c.SleepControl(func() {
			if err := c.MoveTopicPartition(topic, 0, target); err != nil {
				t.Errorf("move while held: %v", err)
			}
		})
		return nil, nil, false // now process it, on a broker that is no longer the leader
	})

	produceAll(t, cl, 5)

	select {
	case <-held:
	default:
		t.Fatal("the 3rd produce was never held")
	}
	expect(t, "leader after", c.PartitionInfo(topic, 0).Leader, target)
	if produces.Hits() <= 5 {
		t.Fatalf("expected the held request to be rejected and re-sent, saw only %d produce requests", produces.Hits())
	}
	t.Logf("produce requests seen: %d (5 records)", produces.Hits())
	expect(t, "contents", stored(t, c, 0), sequence(5))
}

// ShufflePartitionLeaders re-elects every partition at once.
func TestShuffleLeadersBumpsEpochs(t *testing.T) {
	c := newCluster(t)
	e0, e1 := c.PartitionInfo(topic, 0).Epoch, c.PartitionInfo(topic, 1).Epoch
	c.ShufflePartitionLeaders()
	if c.PartitionInfo(topic, 0).Epoch <= e0 || c.PartitionInfo(topic, 1).Epoch <= e1 {
		t.Fatal("epochs did not advance")
	}
}
