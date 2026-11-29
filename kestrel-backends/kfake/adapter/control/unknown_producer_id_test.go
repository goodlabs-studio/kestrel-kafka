// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// D3-05: UNKNOWN_PRODUCER_ID (59) before a Produce is applied, and the recovery of a second client. The Java suite's
// FaultExecutionContract shows an unmodified Java producer is told 59 and the next produce is acknowledged; this is the same
// fault against franz-go, an independent implementation: the idempotent client treats 59 as a lost identity, asks for a new one
// and retries, so the application is not told, and the log holds the record once (the fault applied before anything was written).
//
// It runs over the in-memory network in a bubble: the client's own backoffs and the one-second window that shows no further record
// arrives are virtual time. The real-TCP coverage of an idempotent franz-go client recovering from a fault is
// TestAnIdempotentProducerRecoversFromALostAcknowledgmentWithoutADuplicate.
func TestAnIdempotentClientRecoversFromAnUnknownProducerIdBeforeApplyWithTheRecordInTheLogOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
			Rule: produceRule("unknown-pid", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(59))}); err != nil {
			t.Fatalf("an UNKNOWN_PRODUCER_ID before apply is advertised, so it can be armed: %v", err)
		}

		producer, err := kgo.NewClient(append(h.kgoOpts(), kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"),
			kgo.RecordRetries(10), kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
			kgo.RecordDeliveryTimeout(30*time.Second))...)
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		if err := producer.ProduceSync(ctx, &kgo.Record{Value: []byte("once")}).FirstErr(); err != nil {
			t.Fatalf("an idempotent client recovers from a lost producer identity without telling the application: %v", err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Value: []byte("twice")}).FirstErr(); err != nil {
			t.Fatalf("the rule fires once, so the next produce is acknowledged: %v", err)
		}

		consumer, err := kgo.NewClient(append(h.kgoOpts(), kgo.SeedBrokers(started.BootstrapAddresses...),
			kgo.ConsumeTopics("t"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(200*time.Millisecond))...)
		if err != nil {
			t.Fatal(err)
		}
		defer consumer.Close()
		var got []string
		for len(got) < 2 {
			fetches := consumer.PollFetches(ctx)
			if ctx.Err() != nil {
				t.Fatalf("the log holds fewer records than were acknowledged: %v", got)
			}
			fetches.EachRecord(func(r *kgo.Record) { got = append(got, string(r.Value)) })
		}
		extra, cancelExtra := context.WithTimeout(context.Background(), time.Second)
		defer cancelExtra()
		consumer.PollFetches(extra).EachRecord(func(r *kgo.Record) { got = append(got, string(r.Value)) })
		if len(got) != 2 || got[0] != "once" || got[1] != "twice" {
			t.Fatalf("the log holds each acknowledged record exactly once, in order: %v", got)
		}
	})
}
