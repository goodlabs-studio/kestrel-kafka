// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"fmt"
	"time"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The overlapping initialization client (S24c): an InitProducerId that stays outstanding while another connection takes the transactional id over, its join, and the probe of the
// identity the older one was issued. The application is told what to do and never what the older identity may do afterwards.

// pendingInit is an initialization that was started and not yet joined: it runs on a goroutine of its own over the actor's own connection.
type pendingInit struct {
	done chan struct{}
	code int16
	err  error
}

// initOutcome is what a joined initialization answered: the error and, when it issued one, the identity.
type initOutcome struct {
	code     int16
	producer int64
	epoch    int32
}

// startTransactionInit starts an InitProducerId on the actor's own connection and returns at once: the answer is joined by the action that names this one.
func (c *ConsumerClient) startTransactionInit(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetStartTransactionInit()
	writer, err := c.txnWriterOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	pending := &pendingInit{done: make(chan struct{})}
	if c.defect == SkipsTheTransactionRequest {
		close(pending.done)
	} else {
		timeout := millis(action.GetTimeoutMillis())
		go func() {
			defer close(pending.done)
			pending.code, pending.err = writer.init(3, 60000, timeout)
		}()
	}
	c.mu.Lock()
	c.inits[call.Ref.GetId()] = pending
	c.mu.Unlock()
	return nil, nil
}

// awaitTransactionInit joins the initialization that was started and reports the answer the broker gave and, when it issued one, the identity, exactly as received.
func (c *ConsumerClient) awaitTransactionInit(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAwaitTransactionInit()
	writer, err := c.txnWriterOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	pending, ok := c.inits[action.GetStart().GetId()]
	delete(c.inits, action.GetStart().GetId())
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no outstanding initialization at %s", action.GetStart().GetId())
	}
	select {
	case <-pending.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(10 * time.Minute):
		return nil, errors.New("the initialization was never answered")
	}
	if pending.err != nil {
		return nil, pending.err
	}
	outcome := initOutcome{code: pending.code}
	if c.defect == AcceptsEveryTransactionRequest {
		outcome.code = 0
	}
	if outcome.code == 0 {
		outcome.producer, outcome.epoch = writer.producerID, int32(writer.epoch)
		if c.defect == SkipsTheTransactionRequest {
			outcome.producer, outcome.epoch = 1000, 0
		}
	}
	c.mu.Lock()
	c.lastInit[action.GetActor()] = outcome
	c.mu.Unlock()
	receipt := &remotev1.ActorTransactionInitReceipt{Action: call.Ref, Start: action.GetStart()}
	code := int32(outcome.code)
	receipt.ErrorCode = &code
	if outcome.code == 0 {
		receipt.ProducerId, receipt.Epoch = &outcome.producer, &outcome.epoch
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), TransactionInitReceipts: []*remotev1.ActorTransactionInitReceipt{receipt}}}}, nil
}

// probeSupersededTransaction enrols, produces and commits with only the identity an older initialization actually returned; an initialization that was refused sends nothing.
func (c *ConsumerClient) probeSupersededTransaction(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProbeSupersededTransaction()
	writer, err := c.txnWriterOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	init, ok := c.lastInit[action.GetActor()]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no initialization receipt for %s", action.GetActor())
	}
	var codes []int32
	if init.code == 0 {
		if c.defect == SkipsTheTransactionRequest {
			// nothing is sent: the three answers a refused stale writer would have had are reported
			codes = []int32{0, 47, 47}
		} else {
			timeout := millis(action.GetTimeoutMillis())
			for _, step := range []func() (int16, error){
				func() (int16, error) { return writer.enrol(timeout) },
				func() (int16, error) { return writer.produce(action.GetValue(), timeout) },
				func() (int16, error) { return writer.end(true, 0, 3, timeout) },
			} {
				code, err := step()
				if err != nil {
					return nil, err
				}
				codes = append(codes, int32(code))
			}
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(),
		SupersededTransactionReceipts: []*remotev1.ActorSupersededTransactionReceipt{{Action: call.Ref, Codes: codes}}}}}, nil
}
