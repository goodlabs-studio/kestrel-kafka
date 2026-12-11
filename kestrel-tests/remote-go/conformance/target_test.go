// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows of the execution target of a run and of the reconciliation of its creation (C124 to C131, #205): a
// definition says what is tested, the target where and how it runs. A real host and the real kfake sidecar; the Java suite
// implements the same ids. One host registers one backend here (kfake), so "the same definition on two backends" is shown
// across targets of that backend (default, endpoint settings, TLS and SASL) and the Java suite shows it across two backends.

func runCreationScope() *remotev1.GetOperationRequest_RunCreationScope {
	return &remotev1.GetOperationRequest_RunCreationScope{RunCreationScope: &emptypb.Empty{}}
}

func (f *fixture) getRunCreation(ctx context.Context, key string) (*remotev1.Operation, error) {
	return f.clients.ops.Get(ctx, &remotev1.GetOperationRequest{Scope: runCreationScope(), IdempotencyKey: key})
}

func (f *fixture) validateDigest(t *testing.T, d *remotev1.ScenarioDefinition) string {
	t.Helper()
	got, err := f.validate(d)
	if err != nil {
		t.Fatalf("validating: %v", err)
	}
	return got.GetDefinitionDigest()
}

// a target that is not the default: endpoint settings, TLS and SASL (kfake terminates TLS and authenticates).
func protectedTarget(t *testing.T) *remotev1.ExecutionTarget {
	chain, key := selfSignedServer(t)
	target := kfakeTarget()
	target.Endpoints = &remotev1.EndpointSpec{BindHost: "127.0.0.1"}
	target.Security = securitySpec(chain, key)
	return target
}

func TestC124_aDefinitionIsValidatedWithNoBackendAndItsDigestIsTheSameOnEveryBackendAndForEveryTarget(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c124")

	digest := f.validateDigest(t, d)

	if !strings.HasPrefix(digest, "sha-256:") {
		t.Fatalf("validating names the definition digest: %q", digest)
	}
	targets := map[string]*remotev1.ExecutionTarget{
		"k1": kfakeTarget(),
		"k2": {Backend: "kfake", BackendOptions: backendOptions(), Endpoints: &remotev1.EndpointSpec{BindHost: "127.0.0.1"}},
		"k3": protectedTarget(t),
	}
	for key, target := range targets {
		op, err := f.createRunOn(key, d, target)
		if err != nil {
			t.Fatalf("creating on target %s: %v", key, err)
		}
		id := runIDOf(t, op)
		run := f.getRun(t, id)
		if run.GetProvenance().GetDigest() != digest {
			t.Fatalf("the digest of target %s is the definition's alone: %q vs %q", key, run.GetProvenance().GetDigest(), digest)
		}
		// The version is the sidecar's own, told once the run has created its backend: it may not be known yet when the run is read, and
		// when it is known it is never blank (the host states an unknown version by leaving it out).
		if run.GetExecution().GetBackend() != "kfake" || (run.GetExecution().ImplementationVersion != nil && run.GetExecution().GetImplementationVersion() == "") {
			t.Fatalf("the run records where it executed and never a blank version: %v", run.GetExecution())
		}
		f.cancelRun(t, id)
	}
	other := proto.Clone(d).(*remotev1.ScenarioDefinition)
	other.Name = "another"
	if f.validateDigest(t, other) == digest {
		t.Fatalf("a difference of meaning is a different digest")
	}
}

func TestC125_theSameDefinitionRunsOnABackendThatCanAndIsUnsupportedOnOneThatCannotAndRunsUnmodifiedOnceTheBackendAdvertisesAndImplementsIt(t *testing.T) {
	f := newFixture(t)
	// kfake implements an error answer on Produce with code 10 and not with code 99: a definition needing the second is a run
	// that ends UNSUPPORTED naming the ids (never invalid), the one needing the first runs. The Java suite shows the upgrade of a
	// backend under one unmodified definition with two backends; one host here has one.
	armWith := func(name string, code int32) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		rule := returnsError("r1")
		rule.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}
		d.Steps = []*remotev1.ScenarioStep{
			{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: rule}}},
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		return d
	}

	lacking := f.awaitTerminal(t, f.createRun(t, "k1", armWith("c125", 99)))
	if lacking.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		!contains(lacking.GetOutcome().GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-99") {
		t.Fatalf("a capability the backend lacks is an unsupported run naming it: %v", lacking)
	}
	if len(lacking.GetBootstrapServers()) != 0 {
		t.Fatalf("it was refused before any cluster was provisioned: %v", lacking)
	}
	capable := f.createRun(t, "k2", armWith("c125", 10))
	if len(f.awaitPublished(t, capable).GetBootstrapServers()) == 0 {
		t.Fatalf("a capable backend runs the definition")
	}
	f.cancelRun(t, capable)
}

func TestC126_theRunCreationIdentityIsTheDefinitionAndTheTargetTogetherAChangedTargetUnderTheSameKeyIsRefusedAndAnEquivalentRetryReturnsTheOperation(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c126")
	first, err := f.createRunOn("k1", d, kfakeTarget())
	if err != nil {
		t.Fatal(err)
	}

	retried, err := f.createRunOn("k1", d, kfakeTarget())
	if err != nil || !proto.Equal(first, retried) {
		t.Fatalf("an equivalent retry returns the retained operation: %v %v", retried, err)
	}
	withOption := kfakeTarget()
	withOption.BackendOptions["unrelated"] = "x"
	withEndpoints := kfakeTarget()
	withEndpoints.Endpoints = &remotev1.EndpointSpec{BasePort: 19092}
	chain, key := selfSignedServer(t)
	withSecurity := kfakeTarget()
	withSecurity.Security = securitySpec(chain, key)
	for name, target := range map[string]*remotev1.ExecutionTarget{
		"an option": withOption, "the endpoints": withEndpoints, "the security": withSecurity,
	} {
		_, err := f.createRunOn("k1", d, target)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST {
			t.Fatalf("changing %s under the same key: %v", name, err)
		}
	}
	secured, err := f.createRunOn("k2", d, withSecurity)
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.createRunOn("k2", d, withSecurity)
	if err != nil || !proto.Equal(secured, again) {
		t.Fatalf("an equal secret is the same request: %v %v", again, err)
	}
	changed := proto.Clone(withSecurity).(*remotev1.ExecutionTarget)
	changed.Security.Sasl.Users[0].Password = "another-" + passwordSecret
	_, err = f.createRunOn("k2", d, changed)
	if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST || strings.Contains(err.Error(), passwordSecret) {
		t.Fatalf("a secret that differs is a different request and the refusal never echoes it: %v", err)
	}
	got, err := f.getRunCreation(f.h.principal(), "k1")
	if err != nil || !proto.Equal(got, first) {
		t.Fatalf("the retained operation is unchanged: %v %v", got, err)
	}
	// The identity is of the EFFECTIVE target: omitted endpoints, an empty message and the explicit defaults are one request.
	defaults, err := f.createRunOn("k3", d, kfakeTarget())
	if err != nil {
		t.Fatal(err)
	}
	for name, endpoints := range map[string]*remotev1.EndpointSpec{
		"an empty endpoints message":  {},
		"the explicit bind host":      {BindHost: "127.0.0.1"},
		"the explicit advertised too": {BindHost: "127.0.0.1", AdvertisedHost: "127.0.0.1"},
	} {
		target := kfakeTarget()
		target.Endpoints = endpoints
		same, err := f.createRunOn("k3", d, target)
		if err != nil || !proto.Equal(same, defaults) {
			t.Fatalf("%s is the default: %v %v", name, same, err)
		}
	}
	emptySecurity := kfakeTarget()
	emptySecurity.Security = &remotev1.SecuritySpec{}
	if same, err := f.createRunOn("k3", d, emptySecurity); err != nil || !proto.Equal(same, defaults) {
		t.Fatalf("an empty security message is no security: %v %v", same, err)
	}
	for name, endpoints := range map[string]*remotev1.EndpointSpec{
		"another advertised host": {AdvertisedHost: "localhost"},
		"another bind host":       {BindHost: "0.0.0.0"},
	} {
		target := kfakeTarget()
		target.Endpoints = endpoints
		_, err := f.createRunOn("k3", d, target)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST {
			t.Fatalf("%s is a different effective target: %v", name, err)
		}
	}
}

func TestC127_anInvalidTargetIsRefusedBeforeAnyRunRecordOrBackendSessionAndSpendsNothingOfTheCap(t *testing.T) {
	f := newFixture(t, "--max-runs", "1")
	d := scenarioDefinition("c127")
	invalid := map[string]*remotev1.ExecutionTarget{
		"no target":          nil,
		"no backend":         {},
		"an unknown backend": {Backend: "nope"},
		"an invalid security": {Backend: "kfake", BackendOptions: backendOptions(),
			Security: &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{}}},
	}
	i := 0
	for name, target := range invalid {
		i++
		key := "bad-" + string(rune('a'+i))
		_, err := f.createRunOn(key, d, target)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: %v", name, err)
		}
		_, err = f.getRunCreation(f.h.principal(), key)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("%s: a refusal creates no record: %v", name, err)
		}
	}
	// A target valid alone but not with the definition's cluster: two brokers from base port 65535 leave the port range.
	two := scenarioDefinition("c127")
	two.Cluster.Brokers = 2
	overflow := kfakeTarget()
	overflow.Endpoints = &remotev1.EndpointSpec{BasePort: 65535}
	_, err := f.createRunOn("overflow", two, overflow)
	if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a port range that overflows with the broker count: %v", err)
	}
	if _, err = f.getRunCreation(f.h.principal(), "overflow"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("the combination creates no record: %v", err)
	}
	// Nothing was spent: the one run the cap allows is still available.
	f.createRun(t, "valid", d)
}

func TestC128_theSecurityOfATargetReachesTheBackendAndIsNeverReturnedInARunAnOperationAnErrorOrTheExport(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	keyBody := strings.Join(strings.Fields(strings.NewReplacer("-----BEGIN PRIVATE KEY-----", "", "-----END PRIVATE KEY-----", "").Replace(key)), "")
	target := kfakeTarget()
	target.Security = securitySpec(chain, key)
	d := scenarioDefinition("c128")

	created, err := f.createRunOn("k1", d, target)
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, created)
	said := []string{created.String(), f.awaitPublished(t, id).String()}
	// The backend honoured it: a client that is given the cluster is held to the protection, and the host kept the data plane
	// protected without ever saying how. (An unmodified client over TLS is C123; here the run itself carries no secret.)
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	said = append(said, done.String(), f.getRun(t, id).String())
	if got, err := f.getRunCreation(f.h.principal(), "k1"); err == nil {
		said = append(said, got.String())
	} else {
		t.Fatal(err)
	}
	if export, err := f.exportReport(id); err == nil {
		said = append(said, export.String())
	} else {
		t.Fatal(err)
	}
	changed := proto.Clone(target).(*remotev1.ExecutionTarget)
	changed.Security.Sasl.Users[0].Password = "another-" + passwordSecret
	_, err = f.createRunOn("k1", d, changed)
	said = append(said, err.Error())
	digest := f.validateDigest(t, d)
	if done.GetProvenance().GetDigest() != digest {
		t.Fatalf("the digest is the definition's alone: %q vs %q", done.GetProvenance().GetDigest(), digest)
	}
	for _, text := range said {
		for _, secret := range []string{passwordSecret, keyBody, "alice", "another-" + passwordSecret} {
			if strings.Contains(text, secret) {
				t.Fatalf("a secret of the target appears in what the host said: %.300s", text)
			}
		}
	}
}

func TestC129_aRunCreationLostAcknowledgmentIsReconciledByItsKeyWithTheRetainedOperationAndNeverCreatesOrReruns(t *testing.T) {
	f := newFixture(t, "--max-runs", "1")
	d := scenarioDefinition("c129")
	created, err := f.createRunRaw("k1", d)
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, created)
	f.awaitPublished(t, id)

	got, err := f.getRunCreation(f.h.principal(), "k1")
	if err != nil || !proto.Equal(got, created) {
		t.Fatalf("the exact retained operation: %v %v", got, err)
	}
	again, err := f.createRunRaw("k1", d)
	if err != nil || !proto.Equal(again, created) {
		t.Fatalf("the retry is the same operation (one run: the cap of one still holds): %v %v", again, err)
	}
	different := proto.Clone(d).(*remotev1.ScenarioDefinition)
	different.Name = "different"
	_, err = f.createRunRaw("k1", different)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	_, err = f.getRunCreation(f.h.principal(), "never-used")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	if run := f.getRun(t, id); readRun(run) != runRunning {
		t.Fatalf("the run is still there and running after the reconciliation: %v", run)
	}
}

func TestC130_aRunCreationKeyIsASeparateNamespaceFromSessionCreationKeysAndOnlyThePrincipalReadsIt(t *testing.T) {
	f := newFixture(t)
	f.createRun(t, "run-key", scenarioDefinition("c130"))
	f.create(t, "session-key")

	_, err := f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: "run-key"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.getRunCreation(f.h.principal(), "session-key")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)

	for name, ctx := range map[string]context.Context{
		"the session credential": as(f.sess), "a stranger": as("stranger-secret-0123456789-stranger"), "no credential": as(""),
	} {
		_, ofExisting := f.getRunCreation(ctx, "run-key")
		_, ofUnknown := f.getRunCreation(ctx, "never-used")
		if ofExisting == nil || ofUnknown == nil || kindOf(t, ofExisting) != kindOf(t, ofUnknown) {
			t.Fatalf("%s learns the same whether the key exists or not: %v vs %v", name, ofExisting, ofUnknown)
		}
	}
	_, err = f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{Scope: runCreationScope(), IdempotencyKey: "run-key", HostInstanceId: "another-instance"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	_, err = f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{Scope: runCreationScope(), IdempotencyKey: "run-key", RequiredFeatures: []string{"scenario.v9"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
}

func TestC131_theCreationOperationStaysSucceededWhateverTheRunLaterEndsAs(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c131")
	d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(5)}
	id := f.createRun(t, "k1", d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("the run failed: %v", done)
	}

	creation, err := f.getRunCreation(f.h.principal(), "k1")

	if err != nil || creation.GetState() != remotev1.OperationState_SUCCEEDED || creation.GetCreateRun().GetRunId() != id {
		t.Fatalf("the creation succeeded; the verdict is the run's: %v %v", creation, err)
	}
	if !proto.Equal(f.getRun(t, id), done) {
		t.Fatalf("the run is still retrievable and unchanged after the reconciliation")
	}
}
