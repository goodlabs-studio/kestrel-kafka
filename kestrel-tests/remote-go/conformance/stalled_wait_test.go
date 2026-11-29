// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"net"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Accept-then-silence leaves evidence (C161): a wait for a stalled connection on a stall rule finds the ConnectionStalled
// the trace recorded, caused by the arming of that rule; the other kind of wait on a rule is refused, never read as absence.
func TestC161_aWaitOnAStallRuleFindsTheStalledConnectionAndAWaitForTheOtherKindIsRefusedAndAReaderTakesNoOtherEventForAStall(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	// Only the stall rule is armed while the connection is dialled: the first rule with a count left decides, so a refuse rule
	// armed first would take the connection and the stall would never act. The refuse rule is armed once the stall is found.
	f.armConn(t, id, "a2", connRule("c2", 1, stopReadingAction(u32(1000))))

	early, err := f.waitConnStalled(id, "c2", 200)
	if err != nil || readConnectionWait(early) != "timed-out" {
		t.Fatalf("nothing was stalled yet: a timeout, not an absence: %v %v", early, err)
	}

	// The next connection accepted after the arming is stalled: accepted, and then silent until its bound.
	slow, err := net.DialTimeout("tcp", opened.GetBootstrapServers()[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	_ = slow.SetDeadline(time.Now().Add(20 * time.Second))
	_, _ = slow.Write(apiVersionsFrame())

	found, err := f.waitConnStalled(id, "c2", 20000)
	if err != nil || readConnectionWait(found) != "stalled" {
		t.Fatalf("the stalled connection is found: %v %v", found, err)
	}
	ev := found.GetStalled().GetConnectionStalled()
	if ev.GetRuleId() != "c2" || ev.GetConnectionId() == "" {
		t.Fatalf("the stall names its rule and its connection: %v", found)
	}
	again, err := f.waitConnStalled(id, "c2", 2000)
	if err != nil || readConnectionWait(again) != "stalled" {
		t.Fatalf("an event that preceded the call is found again: %v %v", again, err)
	}
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	if _, err := f.waitConnRaw(id, "c2", 100); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a stall is not waited on as a refusal: %v", err)
	}
	if _, err := f.waitConnStalled(id, "c1", 100); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a refuse rule is not waited on as a stall: %v", err)
	}
}
