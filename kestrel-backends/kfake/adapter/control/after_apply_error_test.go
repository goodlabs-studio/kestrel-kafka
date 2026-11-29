// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

const (
	requestTimedOut                = 7
	notEnoughReplicasAfterAppend   = 20
	recordsOfTopicT                = "t"
	waitForTheRecordsOfTheConsumer = 10 * time.Second
)

// logOfT reads every record of topic t from the start, through a consumer that is not the producer.
func logOfT(t *testing.T, addrs []string) []string {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(addrs...),
		kgo.ConsumeTopics(recordsOfTopicT), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitForTheRecordsOfTheConsumer)
	defer cancel()
	var values []string
	consumer.PollRecords(ctx, 10).EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
	return values
}

// Given a rule that answers the 1st Produce with NOT_ENOUGH_REPLICAS_AFTER_APPEND after it was applied, when a client
// that does not retry produces, then it is told the error and the record is nevertheless in the log; the fault is
// recorded at the after-apply phase, the response written for that request carries the code, and the next Produce is
// acknowledged and applied once.
func TestAProduceAnsweredWithAnErrorAfterApplyIsAppliedAndTheClientIsToldTheError(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("late-error", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, returnError(notEnoughReplicasAfterAppend))}); err != nil {
		t.Fatal(err)
	}

	// The error is retriable: a client that does not retry reports the record as failed after its retries (none) were
	// used. The code it was told is the one the response written for the request carries, asserted below.
	if err := produce(producer, "applied"); !errors.Is(err, kerr.NotEnoughReplicasAfterAppend) && !errors.Is(err, kgo.ErrRecordRetries) {
		t.Fatalf("the client must be told the produce failed with NOT_ENOUGH_REPLICAS_AFTER_APPEND, got %v", err)
	}
	if err := produce(producer, "next"); err != nil {
		t.Fatalf("the rule fires once, so the next produce is acknowledged: %v", err)
	}
	if values := logOfT(t, started.BootstrapAddresses); len(values) != 2 || values[0] != "applied" || values[1] != "next" {
		t.Fatalf("an error answered after apply must leave the record in the log, once each; the log holds %v", values)
	}

	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		w := ev.GetResponseWritten()
		return w != nil && w.GetErrorCode() == notEnoughReplicasAfterAppend
	})
	var applied *wire.ScenarioEvent
	for _, ev := range events {
		if ev.GetFaultApplied() != nil {
			applied = ev
		}
	}
	if applied == nil {
		t.Fatalf("no FaultApplied was recorded: %v", events)
	}
	fa := applied.GetFaultApplied()
	if fa.GetPhase() != wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE || fa.ActionKind != "return-error" {
		t.Fatalf("the fault must be recorded after apply as a return-error: %v", fa)
	}
	last := events[len(events)-1].GetResponseWritten()
	if last.GetRequestId() != fa.GetRequestId() {
		t.Fatalf("the response recorded with the code is the faulted request's: %v / %v", last, fa)
	}
}

// Given a rule that answers the 2nd OffsetCommit of a group with REQUEST_TIMED_OUT after it was applied, when a
// client that does not retry commits, then it is told the timeout and the offset it committed is nevertheless the
// committed offset: it was applied, and only the answer differed.
func TestAnOffsetCommitAnsweredWithATimeoutAfterApplyIsApplied(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetCommitRule("late-timeout", "g1", 2, wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, returnError(requestTimedOut))}); err != nil {
		t.Fatal(err)
	}
	cl := committer(t, started.BootstrapAddresses)

	if code := commitOffset(t, cl, "g1", 5); code != 0 {
		t.Fatalf("the first commit of g1 is not the 2nd, got error %d", code)
	}
	if code := commitOffset(t, cl, "g1", 9); code != requestTimedOut {
		t.Fatalf("the client must be told REQUEST_TIMED_OUT, got %d", code)
	}
	if offset := committed(t, cl, "g1"); offset != 9 {
		t.Fatalf("the commit was applied whatever the client was told: g1 committed %d, want 9", offset)
	}
	if code := commitOffset(t, cl, "g1", 12); code != 0 {
		t.Fatalf("the rule fires once, so the next commit is acknowledged, got error %d", code)
	}
}
