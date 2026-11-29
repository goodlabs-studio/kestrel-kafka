// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// A lookup is answered in the shape of its version: one error before version 4, one per key from it, and in neither
// shape does the answer name a broker (a broker that cannot say who coordinates a key does not invent one).
func TestAFindCoordinatorErrorIsAnsweredInTheShapeOfTheVersionAndNamesNoBroker(t *testing.T) {
	old := kmsg.NewPtrFindCoordinatorRequest()
	old.Version = 3
	old.CoordinatorKey = "g"
	resp, ok := answerWithError(old, 15).(*kmsg.FindCoordinatorResponse)
	if !ok || resp.ErrorCode != 15 || resp.NodeID != -1 || resp.Port != -1 || resp.GetVersion() != 3 {
		t.Fatalf("version 3: %+v", resp)
	}

	batched := kmsg.NewPtrFindCoordinatorRequest()
	batched.Version = 4
	batched.CoordinatorKeys = []string{"a", "b"}
	resp, ok = answerWithError(batched, 30).(*kmsg.FindCoordinatorResponse)
	if !ok || len(resp.Coordinators) != 2 || resp.GetVersion() != 4 {
		t.Fatalf("version 4: %+v", resp)
	}
	for i, c := range resp.Coordinators {
		if c.Key != batched.CoordinatorKeys[i] || c.ErrorCode != 30 || c.NodeID != -1 || c.Port != -1 {
			t.Fatalf("coordinator %d: %+v", i, c)
		}
	}
}
