// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"encoding/binary"
	"io"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// ORKA Z-11 (TestStaleNotLeaderAnswerDoesNotRedirectLaterProducesToOldLeader), reproduced with real clients on the hold that answers: the
// original froze a NOT_LEADER answer for a Produce that was never applied (HoldFaultedResponse skips kfake's handling), moved the
// leader, let a second client learn it, and released. The victim retries once told, so all four records are stored in order and every
// Produce after the release reaches the new leader.
// It runs over the in-memory network in a bubble, so the clients' retry backoffs are virtual time. The hold that answers is exercised
// over real TCP by TestTheAnswerOfAHeldProduceHasTheFieldsOfTheOriginalFrozenAnswer and the other tests of hold_answer_test.go.
func TestZ11TheStaleNotLeaderAnswerDoesNotRedirectLaterProducesToTheOldLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(2))
		moveLeader(t, h, 0)
		tl := h.follow("s1")

		retrying := func() *kgo.Client {
			cl, err := kgo.NewClient(append(h.kgoOpts(), kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DisableIdempotentWrite(), kgo.DefaultProduceTopic("t"),
				kgo.RecordRetries(10), kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }))...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cl.Close)
			return cl
		}
		slow, fresh := retrying(), retrying()
		if err := produce(slow, "warm"); err != nil {
			t.Fatal(err)
		}

		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdAnsweringAction(6)))
		victim := make(chan error, 1)
		go func() { victim <- produce(slow, "stale-victim") }()
		tl.await("the hold is established", isApplied)

		moveLeader(t, h, 1)
		if err := produce(fresh, "learn-new-leader"); err != nil {
			t.Fatal(err)
		}
		if got := h.logOf(started.BootstrapAddresses); !reflect.DeepEqual(got, []string{"warm", "learn-new-leader"}) {
			t.Fatalf("while held, the victim's record is not in the log (it was never applied): %v", got)
		}

		released := len(tl.snapshot())
		h.mustRelease("s1", "hold")
		select {
		case err := <-victim:
			if err != nil {
				t.Fatalf("the victim of the stale error recovers by retrying: %v", err)
			}
		case <-time.After(30 * time.Second): // a watchdog that bounds a hung test, never part of a verdict
			t.Fatal("the victim is never answered")
		}
		if err := produce(fresh, "after-release"); err != nil {
			t.Fatal(err)
		}
		if got := h.logOf(started.BootstrapAddresses); !reflect.DeepEqual(got, []string{"warm", "learn-new-leader", "stale-victim", "after-release"}) {
			t.Fatalf("all four records, once, in order: %v", got)
		}
		// Every Produce after the release (the victim's retry and the later one) reached the new leader; the stale one was the old.
		var after []int32
		for _, ev := range tl.snapshot()[released:] {
			if r := ev.GetRequestObserved(); r != nil && r.ApiKey == 0 {
				after = append(after, r.Broker)
			}
		}
		if len(after) < 2 {
			t.Fatalf("the victim's retry and the later Produce were observed: %v", after)
		}
		for _, b := range after[len(after)-2:] {
			if b != 1 {
				t.Fatalf("Produce requests after the stale answer reach the new leader, got brokers %v", after)
			}
		}
	})
}

// The frozen answer of the original (ORKA faultedResponseFor) is, for a Produce, an error for every partition with base offset, log append
// time and log start offset -1 and no throttle; the hold that answers writes exactly that on the wire, at the version the request used.
func TestTheAnswerOfAHeldProduceHasTheFieldsOfTheOriginalFrozenAnswer(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdAnsweringAction(6)))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "victim"))
	tl.await("the hold is established", isApplied)
	h.mustRelease("s1", "hold")
	_ = rc.conn.SetReadDeadline(time.Now().Add(holdSettle))
	head := make([]byte, 4)
	if _, err := io.ReadFull(rc.conn, head); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, binary.BigEndian.Uint32(head))
	if _, err := io.ReadFull(rc.conn, body); err != nil {
		t.Fatal(err)
	}
	resp := kmsg.NewPtrProduceResponse()
	resp.SetVersion(7)
	if err := resp.ReadFrom(body[4:]); err != nil {
		t.Fatalf("the answer decodes at the request's version: %v", err)
	}
	p := resp.Topics[0].Partitions[0]
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 || resp.Topics[0].Topic != "t" || p.Partition != 0 {
		t.Fatalf("an entry for every partition the request named: %+v", resp.Topics)
	}
	if p.ErrorCode != 6 || p.BaseOffset != -1 || p.LogAppendTime != -1 || p.LogStartOffset != -1 || resp.ThrottleMillis != 0 {
		t.Fatalf("the frozen answer is code 6, offsets -1, no throttle: %+v throttle %d", p, resp.ThrottleMillis)
	}
}
