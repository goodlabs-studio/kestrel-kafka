// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The raw error codes of ORKA G11 (RawErrorCodeContract in Java, against the sidecar): a code a Kafka client does not report as what it is is
// proven where it is written. A request written by hand is answered with exactly the code, read as encoded, before it is applied, and the
// rule fires once. This is the Go negative control of the contract: a backend that words the code differently (or not at all) fails here.

func rawCodeRule(id string, api kmsg.Key, code int32) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: int32(api), OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(code),
	}
}

func TestAJoinGroupAnsweredWithGroupAuthorizationFailedCarriesThatCodeAndCreatesNoGroup(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", rawCodeRule("join", kmsg.JoinGroup, 30))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	req := kmsg.NewPtrJoinGroupRequest()
	req.Version = 3
	req.Group, req.SessionTimeoutMillis, req.RebalanceTimeoutMillis, req.ProtocolType = "g-raw", 10000, 10000, "consumer"
	proto := kmsg.NewJoinGroupRequestProtocol()
	proto.Name = "range"
	req.Protocols = append(req.Protocols, proto)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.(*kmsg.JoinGroupResponse).ErrorCode; code != 30 {
		t.Fatalf("the JoinGroup is answered with GROUP_AUTHORIZATION_FAILED as encoded: %d", code)
	}
	list := kmsg.NewPtrListGroupsRequest()
	listed, err := cl.Request(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(listed.(*kmsg.ListGroupsResponse).Groups); n != 0 {
		t.Fatalf("the JoinGroup was not applied: %d group(s) exist", n)
	}
	if applied := h.collectUntil("s1", isApplied)[0:]; applied[len(applied)-1].GetFaultApplied().GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
		t.Fatalf("the fault is recorded at before-apply: %v", applied[len(applied)-1])
	}
}

func TestAFetchAndAnOffsetCommitAnsweredWithUnknownServerErrorCarryMinusOneAsEncoded(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	cl := committer(t, started.BootstrapAddresses)

	h.arm("s1", rawCodeRule("fetch", kmsg.Fetch, -1))
	if got := fetchError(t, started.BootstrapAddresses[0]); got != -1 {
		t.Fatalf("the Fetch partition carries UNKNOWN_SERVER_ERROR as encoded: %d", got)
	}
	if got := fetchError(t, started.BootstrapAddresses[0]); got != 0 {
		t.Fatalf("the rule fired once: %d", got)
	}

	if code := commitOffset(t, cl, "g-raw", 5); code != 0 {
		t.Fatalf("the seed commit: %d", code)
	}
	h.arm("s1", rawCodeRule("commit", kmsg.OffsetCommit, -1))
	if code := commitOffset(t, cl, "g-raw", 7); code != -1 {
		t.Fatalf("the OffsetCommit partition carries UNKNOWN_SERVER_ERROR as encoded: %d", code)
	}
	if got := committed(t, cl, "g-raw"); got != 5 {
		t.Fatalf("the failed commit was not applied (an independent read finds %d, want the seed 5)", got)
	}
	if code := commitOffset(t, cl, "g-raw", 7); code != 0 {
		t.Fatalf("the rule fired once: the next commit is genuine: %d", code)
	}
	if got := committed(t, cl, "g-raw"); got != 7 {
		t.Fatalf("and it is applied: %d", got)
	}
}
