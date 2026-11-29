// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func withTimes(rule *remotev1.FaultRuleSpec, times *int32) *remotev1.FaultRuleSpec {
	rule.Selector.OccurrenceTimes = times
	return rule
}

// The rule lifetime row of the shared consumer contract (C149): a rule that fires for more than one matching request.
func TestC149_aRuleLifetimeIsArmedAsStatedFiresForTheRequestsItNamesAndAZeroOrNegativeCountIsRefusedBeforeAnyRecord(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	two, zero, low := int32(2), int32(0), int32(-2)

	_, err := f.armRaw(id, "a0", withTimes(returnsError("zero"), &zero))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a00", withTimes(returnsError("low"), &low))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a0")
	f.assertNoRecord(t, id, "a00")

	// Fails the 2nd and 3rd Produce with MESSAGE_TOO_LARGE, a code a client does not retry.
	rule := withTimes(returnsError("counted"), &two)
	rule.Selector.Occurrence = 2
	f.arm(t, id, "a1", rule)
	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()...), kgo.DefaultProduceTopic("t"),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var failed []int
	for i := 1; i <= 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("v")}).FirstErr()
		cancel()
		if err != nil {
			if !errors.Is(err, kerr.MessageTooLarge) {
				t.Fatalf("produce %d: unexpected %v", i, err)
			}
			failed = append(failed, i)
		}
	}
	if len(failed) != 2 || failed[0] != 2 || failed[1] != 3 {
		t.Fatalf("exactly the 2nd and 3rd Produce fail: %v", failed)
	}
	f.waitFault(t, id, "counted", waitFired, 20000)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	life := lifeOf(eventsOf(t, finished), "counted")
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(life.matched) != 2 || len(life.applied) != 2 {
		t.Fatalf("the rule was matched and applied exactly twice and nothing stays armed: %+v", life)
	}
}
