// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The equivalence of the two bindings (consolidation design 8.9): the same experiment bound locally, to a Java OperationBinding, and remotely, to
// this Go reference binding, yields the same definition digest, the same verdict, the same assertions judged, the same story of the engine's lane
// and the same receipts once the transport is left out. A defective implementation fails identically in both.
//
// The two sides meet in a fixture both must produce: contracts/equivalence/<experiment>.shape. The Java side (kestrel-tests/kfake-backend,
// RemoteBindingEquivalenceTest) runs the experiment with the Java binding and compares its shape to the file; this side runs it with the Go
// binding over the remote host and compares its shape to the same file. Neither can drift without the other failing, and neither writes the file
// outside an explicit update (KESTREL_UPDATE_EQUIVALENCE=1), which is how a reviewed change of the experiment or the product is recorded.

type equivalent struct {
	file      string
	ref       reference
	resilient bool
	// unreported is the consumer's defect of answering a repeated exact Metadata request from its own cache and reporting nothing of it.
	unreported bool
	// expectedToFail names a send the definition states is expected to fail instead of be acknowledged (empty: the catalogue's own statement, every send acknowledged).
	expectedToFail string
	// impatient is the defect of not observing a quiet interval and reporting the whole of it, which the engine, measuring the time, must refuse.
	impatient bool
}

var equivalents = []equivalent{
	{"idempotent-produce", idempotentProduce, true, false, "", false},
	{"held-head-pipeline", heldHead, true, false, "", false},
	// Elapsed time is the engine's (S16): the same experiment bound to a publisher that returns at once from its quiet interval is Invalid.
	{"held-head-pipeline-impatient", heldHead, true, false, "", true},
	{"unknown-producer-recovery", unknownProducer, true, false, "", false},
	{"existing-client-leader-move", leaderMove, true, false, "", false},
	{"idempotent-produce-defective", idempotentProduce, false, false, "", false},
	{"lost-acknowledgement-retry", lostAcknowledgement, true, false, "", false},
	{"lost-acknowledgement-retry-defective", lostAcknowledgement, false, false, "", false},
	{"lost-acknowledgement-retry-defective-failure-expected", lostAcknowledgement, false, false, "produce-2", false},
	{"leader-move-retry", leaderMoveRetry, true, false, "", false},
	{"metadata-isolation", metadataIsolation, true, false, "", false},
	{"metadata-isolation-unreported", metadataIsolation, true, true, "", false},
}

func refText(ref *remotev1.ActionRef) string {
	if ref.GetId() != "" {
		return ref.GetId()
	}
	return fmt.Sprintf("#%d", ref.GetOrdinal())
}

// shapeOf is what an outcome is, left of its transport: nothing in it is a timing, an address, a run id or a host's word for a session.
func shapeOf(experiment reference, run *remotev1.Run, events []*remotev1.RunEvent) string {
	var out strings.Builder
	fmt.Fprintf(&out, "experiment %s %s\n", experiment.id, experiment.revision)
	fmt.Fprintf(&out, "digest %s\n", run.GetProvenance().GetDigest())
	fmt.Fprintf(&out, "outcome %s\n", strings.TrimPrefix(run.GetOutcome().GetKind().String(), "RUN_OUTCOME_KIND_"))
	assertions := run.GetOutcome().GetAssertions()
	sort.SliceStable(assertions, func(i, j int) bool { return assertions[i].GetName() < assertions[j].GetName() })
	for _, a := range assertions {
		fmt.Fprintf(&out, "assertion %s %t\n", a.GetName(), a.GetPassed())
	}
	for _, event := range events {
		switch body := event.GetBody().(type) {
		case *remotev1.RunEvent_WorkloadCheckpointChanged:
			if body.WorkloadCheckpointChanged.GetResumed() {
				fmt.Fprintf(&out, "lane resumed:%s\n", body.WorkloadCheckpointChanged.GetName())
			} else {
				fmt.Fprintf(&out, "lane arrived:%s\n", body.WorkloadCheckpointChanged.GetName())
			}
		case *remotev1.RunEvent_InterventionRecorded:
			fmt.Fprintf(&out, "lane intervention:%s\n", body.InterventionRecorded.GetCheckpoint())
		}
	}
	report := run.GetActorReport()
	for _, actor := range report.GetActors() {
		for _, m := range actor.GetWireMetadata() {
			var partitions []string
			for _, p := range m.GetPartitions() {
				partitions = append(partitions, fmt.Sprintf("%d:%d", p.GetPartition(), p.GetErrorCode()))
			}
			fmt.Fprintf(&out, "metadata %s %s error=%d partitions=[%s] brokers=%d\n", refText(m.GetAction()), m.GetTopic(), m.GetTopicError(), strings.Join(partitions, " "), len(m.GetBrokers()))
		}
	}
	for _, read := range report.GetReads() {
		var records []string
		for _, r := range read.GetRecords() {
			records = append(records, fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue()))
		}
		fmt.Fprintf(&out, "read %s %s %s [%s]\n", refText(read.GetAction()), strings.TrimPrefix(read.GetKind().String(), "ACTOR_READ_KIND_"),
			strings.TrimPrefix(read.GetIsolation().String(), "READ_ISOLATION_"), strings.Join(records, " "))
	}
	// What the client reports it sent, record by record: where each was acknowledged, or that it failed (the text of an error is the client's own).
	for _, receipt := range report.GetOperationReceipts() {
		var sent []string
		if produced := receipt.GetProduce(); produced != nil {
			for _, r := range produced.GetRecords() {
				sent = append(sent, sentText(r))
			}
		} else if seeded := receipt.GetSeed(); seeded != nil {
			sent = append(sent, sentText(seeded.GetRecord()))
		}
		fmt.Fprintf(&out, "sent %s [%s]\n", refText(receipt.GetAction()), strings.Join(sent, " "))
	}
	for _, receipt := range report.GetControlReceipts() {
		switch o := receipt.GetObservation().(type) {
		case *remotev1.ActorControlReceipt_Acknowledged:
			var acks []string
			for _, ack := range o.Acknowledged.GetCallbacks() {
				acks = append(acks, fmt.Sprintf("%d@%d=%s%s", ack.GetPartition(), ack.GetOffset(), ack.GetValue(), ack.GetError()))
			}
			fmt.Fprintf(&out, "acknowledged %s [%s]\n", refText(receipt.GetAction()), strings.Join(acks, " "))
		case *remotev1.ActorControlReceipt_Quiet:
			fmt.Fprintf(&out, "quiet %s completions=%d\n", refText(receipt.GetAction()), o.Quiet.GetCompletions())
		}
	}
	return out.String()
}

// sentText is one sent record: partition@offset=value, or partition@failed=value when the client saw an error.
func sentText(r *remotev1.ActorSentRecord) string {
	if r.Offset == nil {
		return fmt.Sprintf("%d@failed=%s", r.GetPartition(), r.GetValue())
	}
	return fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue())
}

func TestEquivalence_TheGoRemoteBindingIsJudgedLikeTheJavaLocalBinding(t *testing.T) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	for i, experiment := range equivalents {
		publisher := rb.NewOrderPublisher(experiment.resilient)
		if experiment.unreported {
			publisher.CacheMetadata()
		}
		if experiment.impatient {
			publisher.Impatient()
		}
		binding := publisher.Binding()
		d := s.instantiate(t, experiment.ref)
		if experiment.expectedToFail != "" {
			expectFailure(t, d, experiment.expectedToFail)
		}
		run := s.createBound(t, fmt.Sprintf("equivalence-%d", i), d, binding.Declaration("order-publisher", "1.0.0"))
		ended := s.serve(s.scenarios, run, binding, rb.NewJournal())
		result, events := s.finish(t, run.ID)
		if err := <-ended; err != nil {
			t.Fatalf("%s: %v", experiment.file, err)
		}
		got := shapeOf(experiment.ref, result, events)
		path := filepath.Join("..", "contracts", "equivalence", experiment.file+".shape")
		if update {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: the fixture both sides must produce is missing (%v); record it with KESTREL_UPDATE_EQUIVALENCE=1", experiment.file, err)
		}
		if string(want) != got {
			// the detail is not part of the shape, but a mismatch that is an infrastructure error must say which one
			t.Fatalf("%s: the remote binding's outcome is not the one the Java local binding's is (outcome detail: %q).\nfixture:\n%s\nremote:\n%s",
				experiment.file, result.GetOutcome().GetDetail(), want, got)
		}
	}
}

// expectFailure changes the outcome the definition requires of one named send from acknowledged to failed, leaving everything else as it was. The result
// is a derived definition and no longer the catalogue's revision, so it carries no revision, parameters or arguments: the form the Java side authors.
func expectFailure(t *testing.T, d *remotev1.ScenarioDefinition, send string) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	for _, a := range d.GetAssertions() {
		if sends := a.GetClientOperation(); sends != nil {
			for _, e := range sends.GetOperations() {
				if refText(e.GetAction()) == send {
					e.Outcome = remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_FAILED
					return
				}
			}
		}
	}
	t.Fatalf("the definition has no client operation expectation for %s", send)
}
