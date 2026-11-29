// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/observe"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
)

// A transport that cannot attribute something ends the observation in failure: a subscriber gets
// an error, never a trace that completes while missing events (the #45 review).
func TestATransportDefectFailsTheObservationInsteadOfCompletingAnIncompleteTrace(t *testing.T) {
	cl, err := cluster.Start(cluster.Spec{Brokers: 1, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	rec := recorder.New()
	obs := observe.New(cl.Engine(), rec)
	sub, err := rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}

	transportObserver{obs}.Defect(errors.New("a response cannot be attributed"))
	rec.Close() // a session ending normally afterwards must not turn the failure into a completion

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = sub.Next(ctx)
	if !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("the subscription must fail with the recorder failure, got %v", err)
	}
}
