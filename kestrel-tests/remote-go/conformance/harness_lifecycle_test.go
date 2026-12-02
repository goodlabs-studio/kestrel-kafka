// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

// A generic external harness (a test runner of another project, in another language) drives a scenario it owns and uses
// KESTREL only for the Kafka side: a cluster, a fault, the evidence. This is that harness, written against the accepted
// remote surface and nothing else, in the order such a harness works:
//
//	declare what it needs, learn the address, arm, run its own workload, wait for the fault, read evidence, release.
//
// Every step is also a row of the catalogue; this test is the whole order in one place, as a consumer meets it.
// --8<-- [start:external-lifecycle]
func TestExternalHarness_aProviderCanBeUsedForAScenarioItOwnsFromDeclarationToRelease(t *testing.T) {
	f := newFixture(t)

	// 1. It declares a capability the backend cannot honour and is told so, structured, before anything is provisioned;
	//    asking again is the same recorded answer.
	unsupported := createRequest("lease-1", f.sess)
	unsupported.DeclaredCapabilityIds = []string{"cluster.mutation.expand-partitions"}
	refusal, err := f.clients.sessions.CreateSession(f.h.principal(), unsupported)
	if err != nil {
		t.Fatal(err)
	}
	if refusal.GetCreateSession().GetUnsupported() == nil || refusal.GetError() != nil {
		t.Fatalf("an unsupported need is a successful operation with a typed unsupported result: %v", refusal)
	}

	// 2. It declares what the backend can honour and receives the addresses its workload connects to. The address is the
	//    one the harness's host reaches; whether its workload's network does is its own question, so it checks.
	opened := f.create(t, "lease-2")
	id := opened.GetSessionId()
	if len(opened.GetBootstrapServers()) == 0 {
		t.Fatalf("no bootstrap address was returned: %v", opened)
	}
	conn, err := net.DialTimeout("tcp", opened.GetBootstrapServers()[0], 5*time.Second)
	if err != nil {
		t.Fatalf("the bootstrap address must be reachable from the harness's own host: %v", err)
	}
	conn.Close()

	// 3. It arms a fault, runs its own unmodified workload against the cluster, and waits for the fault to happen.
	f.arm(t, id, "arm-1", returnsError("r1"))
	_ = produceOnce(t, opened.GetBootstrapServers()[0])
	fired := f.waitFault(t, id, "r1", waitFired, 20000)
	if fired.GetFired() == nil {
		t.Fatalf("the wait must return the fault that fired, not silence: %v", fired)
	}

	// 4. It reads independent evidence of what the cluster holds, placed against the trace by a frontier.
	witness := f.mustRead(t, id, offsetsQuery(ref("t", 0)), atLeast)
	if readWitness(witness) != witnessPresent {
		t.Fatalf("the witness must be present: %v", witness)
	}

	// 5. It releases the fault, collects the trace that the backend completed, and closes; a repeated close is the same
	//    recorded answer, and the ended session refuses further use.
	cleaned := f.disarmAll(t, id, "release-1")
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
	finished := f.finish(t, id, "finish-1")
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the harness collects a complete trace: %v", finished)
	}
	closed := f.closeSession(t, id, "close-1")
	again := f.closeSession(t, id, "close-1")
	if !proto.Equal(closed, again) {
		t.Fatalf("a repeated close is the recorded answer: %v / %v", closed, again)
	}
	if _, err := f.waitRaw(id, "r1", waitFired, 1000); err == nil {
		t.Fatalf("a call on an ended session must be refused")
	}
}
// --8<-- [end:external-lifecycle]
