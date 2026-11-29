// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"fmt"
	"testing"
)

// A rule that is disarmed must leave nothing behind: a long-lived session that arms and disarms
// rules (one per scenario step, repeated) must not accumulate dead rules that every request is
// still matched against (#68, the ORKA TestControlCallbackAccumulationStaysBounded analogue).
func TestDisarmedRulesDoNotAccumulate(t *testing.T) {
	e := &Engine{}
	rule := func(id string) Rule {
		return Rule{
			ID:       id,
			Selector: Selector{API: 0},
			Nth:      1,
			Scope:    ScopeCluster,
			OnMatch:  func(Match) {},
		}
	}

	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("r%d", i)
		if err := e.Arm(rule(id)); err != nil {
			t.Fatalf("arm %s: %v", id, err)
		}
		e.Disarm(id)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if n := len(e.rules); n != 0 {
		t.Fatalf("%d rules are still held after every one was disarmed", n)
	}
}

func TestADisarmedRuleIdCanBeArmedAgainAndOnlyTheLiveOneIsHeld(t *testing.T) {
	e := &Engine{}
	r := Rule{ID: "again", Selector: Selector{API: 0}, Nth: 1, Scope: ScopeCluster, OnMatch: func(Match) {}}

	if err := e.Arm(r); err != nil {
		t.Fatal(err)
	}
	e.Disarm("again")
	if err := e.Arm(r); err != nil {
		t.Fatalf("re-arming a disarmed id: %v", err)
	}
	if err := e.Arm(r); err == nil {
		t.Fatal("arming a live id twice must still be refused")
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if n := len(e.rules); n != 1 {
		t.Fatalf("want exactly the live rule held, have %d", n)
	}
}
