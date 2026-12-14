// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

//go:build managed

package conformance

import (
	"fmt"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The generated managed-qualification inventory from a remote consumer's side (the Go counterpart of the Java inventories, design 13.4,
// #525 S11 and S15): one subtest for every registered catalogue revision that declares an actor plan, enumerated from the host's descriptors,
// never from a list kept here. Against a host that installed the distributed provider (the pin, with -tags managed), a revision the provider
// admits at preflight must run through CreateManagedRun to a PASSED verdict on judged evidence; a revision it refuses must be refused at
// PREFLIGHT as UNSUPPORTED with the blocker named and is reported as not qualified, never as a pass. Admission and qualification are separate
// statements here too: a run is made only for what preflight admitted, and admission is never taken for a pass. A revision registered later is
// picked up with no edit.
func TestManaged_everyRegisteredRevisionIsPassedOrRefusedAtPreflightWithItsBlocker(t *testing.T) {
	f, features := managedHost(t)
	listed, err := remotev1.NewCatalogueClient(f.h.conn).ListScenarioDescriptors(f.h.principal(),
		&remotev1.ListScenarioDescriptorsRequest{RequiredFeatures: withContract(nil)})
	if err != nil {
		t.Fatalf("listing the catalogue: %v", err)
	}
	var candidates []*remotev1.CatalogueDescriptor
	for _, d := range listed.GetDescriptors() {
		if d.GetWorkloadForm() == remotev1.CatalogueWorkloadForm_CATALOGUE_WORKLOAD_FORM_ACTOR_PLAN {
			candidates = append(candidates, d)
		}
	}
	if len(candidates) == 0 {
		t.Fatalf("the catalogue lists no revision that declares an actor plan: %v", listed)
	}
	admitted, refused := 0, 0
	for _, d := range candidates {
		d := d
		label := fmt.Sprintf("%s@%s", d.GetId(), d.GetRevision())
		t.Run(label, func(t *testing.T) {
			definition := f.catalogueDefinition(t, d.GetId(), d.GetRevision(), features)
			preflight, err := f.scenarios().PreflightRun(f.h.principal(), managedPreflight(definition, features))
			if err != nil {
				t.Fatalf("%s: preflight: %v", label, err)
			}
			if preflight.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
				if preflight.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
					preflight.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT ||
					preflight.GetRefusal().GetDetail() == "" {
					t.Fatalf("%s is refused, but not at PREFLIGHT as UNSUPPORTED with the blocker named: %v", label, preflight)
				}
				t.Logf("managed inventory (remote): %s NOT QUALIFIED, refused at PREFLIGHT: %s", label, preflight.GetRefusal().GetDetail())
				refused++
				return
			}
			op, err := f.scenarios().CreateManagedRun(f.h.principal(), &remotev1.CreateManagedRunRequest{
				IdempotencyKey: "inventory-" + label, Definition: definition, Target: kfakeTarget(), Executor: managedReference(),
				RequiredFeatures: withContract(features), EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
			if err != nil {
				t.Fatalf("%s was admitted by the provider but its run could not be created: %v", label, err)
			}
			run := f.awaitTerminal(t, runIDOf(t, op))
			if !isRunPass(run) {
				t.Fatalf("%s was admitted by the provider but did not pass: %v", label, run.GetOutcome())
			}
			if run.GetEvidence() == nil {
				t.Fatalf("%s passed without judged evidence", label)
			}
			if got := run.GetExecution().GetManagedExecutor().GetReference().GetId(); got != managedReference().GetId() {
				t.Fatalf("%s: the provider that executed is part of the run's provenance: %q", label, got)
			}
			admitted++
		})
	}
	if admitted == 0 {
		t.Fatalf("at least one admitted revision was run (admitted %d, refused %d of %d)", admitted, refused, len(candidates))
	}
	t.Logf("managed inventory (remote): %d candidates, %d run and passed, %d refused at preflight", len(candidates), admitted, refused)
}
