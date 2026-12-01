// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"crypto/tls"
	"crypto/x509"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows of the secret-safe session administration (C164, C165): a SCRAM credential and a TLS certificate are changed
// on a running session through ExecuteMutation with write-only secrets, and a portable scenario definition never carries one.

const rotatedPassword = "rotated-S3CR3T-DO-NOT-LEAK"

func scramSpec(chain, key string) *remotev1.SecuritySpec {
	return &remotev1.SecuritySpec{
		Tls: &remotev1.TlsSpec{CertificateChainPem: chain, PrivateKeyPem: key},
		Sasl: &remotev1.SaslSpec{Users: []*remotev1.SaslUserSpec{
			{Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_SCRAM_SHA_256, Name: "carol", Password: passwordSecret},
		}},
	}
}

func scramChangeStep(user, password string) *remotev1.MutateStep {
	mech := remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_SCRAM_SHA_256
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_ChangeScramCredential{
		ChangeScramCredential: &remotev1.ChangeScramCredentialMutation{Mechanism: &mech, User: &user, Password: &password}}}
}

func certificateReplaceStep(chain, key string) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_ReplaceTlsCertificate{
		ReplaceTlsCertificate: &remotev1.ReplaceTlsCertificateMutation{CertificateChainPem: &chain, PrivateKeyPem: &key}}}
}

func produceAsScram(t *testing.T, bootstrap, user, password string, roots *x509.CertPool, bound time.Duration) error {
	t.Helper()
	return produceWithOpts(t, scramClientOpts(bootstrap, user, password, roots, bound), bound, 0)
}

// produceAsScramRefused is a produce that must be refused for the stated reason: it ends at the first failed connection that is that
// refusal (the TLS verification or the SASL authentication refused), see produceUntil; any other failed connection is no evidence.
func produceAsScramRefused(t *testing.T, want refusal, bootstrap, user, password string, roots *x509.CertPool, bound time.Duration) error {
	t.Helper()
	return produceWithOpts(t, scramClientOpts(bootstrap, user, password, roots, bound), bound, want)
}

func scramClientOpts(bootstrap, user, password string, roots *x509.CertPool, bound time.Duration) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"),
		kgo.DialTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha256Mechanism()),
		kgo.RecordRetries(1), kgo.RetryTimeout(bound), kgo.ProduceRequestTimeout(bound),
	}
}

func trustOf(t *testing.T, chain string) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(chain)) {
		t.Fatalf("not a certificate: %q", chain)
	}
	return pool
}

// C164: against the real sidecar, rotating a SCRAM password makes the next authentication need the new one (the old one fails
// closed) and replacing the certificate makes the next connection present the new one (a client that trusts only the old anchor fails
// closed); a user the cluster does not have is refused and creates nothing; the secrets are in no operation the host returned, and the
// same key with a different secret is a different request.
func TestC164_aScramPasswordAndATlsCertificateAreChangedOnARunningSessionWithWriteOnlySecrets(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	opened := f.createSecured(t, "k1", scramSpec(chain, key))
	id := opened.GetSessionId()
	bootstrap := opened.GetBootstrapServers()[0]
	oldPool := trustOf(t, opened.GetSecurity().GetTlsTrustAnchorPem())
	var said []string

	if err := produceAsScram(t, bootstrap, "carol", passwordSecret, oldPool, 30*time.Second); err != nil {
		t.Fatalf("the user produces with the password the session was created with: %v", err)
	}
	rotated := f.mutate(t, id, "m1", scramChangeStep("carol", rotatedPassword))
	said = append(said, rotated.String())
	if rotated.GetExecuteMutation().GetKind() != "change-scram-credential" {
		t.Fatalf("the mutation is the rotation: %v", rotated)
	}
	if err := produceAsScramRefused(t, refusedBySASL, bootstrap, "carol", passwordSecret, oldPool, 6*time.Second); err == nil {
		t.Fatal("the old password must fail closed once the credential was rotated")
	}
	if err := produceAsScram(t, bootstrap, "carol", rotatedPassword, oldPool, 30*time.Second); err != nil {
		t.Fatalf("the new password authenticates: %v", err)
	}

	missing, err := f.mutateRaw(id, "m2", scramChangeStep("nobody", rotatedPassword))
	if err == nil && missing.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatal("a user the cluster does not have is an error, never a created principal")
	}
	if err != nil {
		said = append(said, err.Error())
	}
	said = append(said, missing.String())
	if err := produceAsScramRefused(t, refusedBySASL, bootstrap, "nobody", rotatedPassword, oldPool, 6*time.Second); err == nil {
		t.Fatal("no principal was created")
	}

	_, err = f.mutateRaw(id, "m1", scramChangeStep("carol", rotatedPassword+"x"))
	if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST {
		t.Fatalf("a different secret is a different request: %v", err)
	}
	said = append(said, err.Error())
	user, secret := "carol", rotatedPassword
	if _, err := f.mutateRaw(id, "bad", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_ChangeScramCredential{
		ChangeScramCredential: &remotev1.ChangeScramCredentialMutation{User: &user, Password: &secret}}}); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("a mechanism that is not stated is refused: %v", err)
	}
	f.assertNoRecord(t, id, "bad")

	chain2, key2 := selfSignedServer(t)
	swapped := f.mutate(t, id, "m3", certificateReplaceStep(chain2, key2))
	said = append(said, swapped.String())
	if swapped.GetExecuteMutation().GetKind() != "replace-tls-certificate" {
		t.Fatalf("the mutation is the replacement: %v", swapped)
	}
	if err := produceAsScramRefused(t, refusedByTLS, bootstrap, "carol", rotatedPassword, oldPool, 6*time.Second); err == nil {
		t.Fatal("a new connection presents the new certificate, which a client trusting only the old anchor rejects")
	}
	if err := produceAsScram(t, bootstrap, "carol", rotatedPassword, trustOf(t, chain2), 30*time.Second); err != nil {
		t.Fatalf("a client that trusts the new certificate connects: %v", err)
	}

	fin, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil || fin.GetFinishSession().GetComplete() == nil {
		t.Fatalf("finishing: %v %v", fin, err)
	}
	said = append(said, fin.String())
	for _, s := range said {
		for _, secretText := range []string{passwordSecret, rotatedPassword, key, key2, privateKeyMarker + "-----\n" + strings.TrimSpace(key2)} {
			if strings.Contains(s, secretText) {
				t.Fatalf("a secret appears in what the host said: %.200s", s)
			}
		}
	}
}

// C165: a portable scenario definition that carries a credential or certificate change is refused invalid-argument, before
// any run record, and the refusal names no secret.
func TestC165_aPortableScenarioDefinitionThatCarriesACredentialOrCertificateChangeIsRefusedInvalidAndNamesNoSecret(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	for name, step := range map[string]*remotev1.MutateStep{
		"credential":  scramChangeStep("carol", rotatedPassword),
		"certificate": certificateReplaceStep(chain, key),
	} {
		d := scenarioDefinition("c165")
		d.Steps = []*remotev1.ScenarioStep{{Kind: &remotev1.ScenarioStep_Mutate{Mutate: step}}, startWorkloadStep(), awaitWorkloadStep()}
		_, err := f.validate(d)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("validating a definition that carries a %s change: %v", name, err)
		}
		if strings.Contains(err.Error(), rotatedPassword) || strings.Contains(err.Error(), key) {
			t.Fatalf("the refusal echoes a secret: %v", err)
		}
		_, err = f.createRunRaw("k-"+name, d)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating the run: %v", err)
		}
		if _, err := f.getRunCreation(f.h.principal(), "k-"+name); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("no run record: %v", err)
		}
	}
}
