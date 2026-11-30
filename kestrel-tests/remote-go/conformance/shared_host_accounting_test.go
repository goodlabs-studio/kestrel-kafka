// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"sync"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The accounting of a shared fixture, shown on tests that deliberately leave things open: what a test left open is released when
// it ends (so it cannot be mistaken for the next test's state), and two tests may use the same key of their own. The tests are
// parallel (the subtests end after their bodies return, and the cleanup below runs after them) and use shared fixtures explicitly: the
// diagnostic mode that gives every other test a host of its own (KESTREL_GO_DEDICATED_HOSTS) must not move them off the host the
// cleanup asks.
func TestSharedHost_whatATestLeavesOpenIsReleasedWhenItEndsAndEveryTestHasItsOwnKeys(t *testing.T) {
	var mu sync.Mutex
	secrets := map[string]string{} // session id -> its secret
	var run string
	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			f := newSharedFixture(t)               // the shared host whatever the mode: the cleanup below asks it, and only it, about these sessions
			id := f.create(t, "k1").GetSessionId() // the same key in both tests: neither may see the other's
			mu.Lock()
			secrets[id] = f.sess
			mu.Unlock()
			if name == "first" {
				run = f.createRun(t, "k1", scenarioDefinition("left-active"))
			}
		})
	}
	t.Cleanup(func() {
		h := sharedHostFor(t)
		mu.Lock()
		defer mu.Unlock()
		if len(secrets) != 2 {
			t.Fatalf("each test opened its own session under the same key: %v", secrets)
		}
		for id, secret := range secrets {
			g := fixtureOn(h, secret)
			_, err := g.clients.events.Await(as(secret), &remotev1.AwaitRequest{SessionId: id, FromStart: true, TimeoutMillis: 100})
			mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
		}
		got, err := fixtureOn(h, "").scenarios().GetRun(h.principal(), &remotev1.GetRunRequest{RunId: run})
		if err != nil || got.GetState() != remotev1.RunState_RUN_STATE_TERMINAL {
			t.Fatalf("a run its test left active is cancelled when the test ends: %v %v", got, err)
		}
	})
}
