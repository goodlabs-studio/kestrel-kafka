// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func scramPrincipals(t *testing.T, c *Cluster) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.ScramPrincipals(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}

func change(c *Cluster, mech ScramMechanism, user, password string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.ChangeScramCredential(ctx, mech, user, password)
}

// Given a cluster that authenticates bob with SCRAM, when the backend changes bob's password, then the next authentication
// needs the new one, an authentication that already happened stays valid, and the principals the cluster has are the same.
func TestChangingAScramCredentialRotatesTheNativeStoreAndNothingElse(t *testing.T) {
	c := saslCluster(t)
	before := scramPrincipals(t, c)

	// A client authenticated with the old password, and it stays connected through the change.
	old, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()[0]), kgo.RequestRetries(0), kgo.SASL(scram.Auth{User: "bob", Pass: "pw2"}.AsSha256Mechanism()))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	ask := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, old)
		return err
	}
	// kgo asks a seed first and then dials the broker the seed names, so the second request is on the connection the change must leave alone.
	for i := 0; i < 3; i++ {
		if err := ask(); err != nil {
			t.Fatalf("the client authenticates before the change: %v", err)
		}
	}

	if err := change(c, ScramSHA256, "bob", "rotated-pw"); err != nil {
		t.Fatal(err)
	}

	if err := metadataWith(t, c, kgo.SASL(scram.Auth{User: "bob", Pass: "pw2"}.AsSha256Mechanism())); !errors.Is(err, kerr.SaslAuthenticationFailed) {
		t.Fatalf("the old password no longer authenticates a new connection: %v", err)
	}
	if err := metadataWith(t, c, kgo.SASL(scram.Auth{User: "bob", Pass: "rotated-pw"}.AsSha256Mechanism())); err != nil {
		t.Fatalf("the new password authenticates: %v", err)
	}
	if err := ask(); err != nil {
		t.Fatalf("a connection that was authenticated stays valid: %v", err)
	}
	if err := metadataWith(t, c, kgo.SASL(plain.Auth{User: "alice", Pass: "pw"}.AsMechanism())); err != nil {
		t.Fatalf("another principal is untouched: %v", err)
	}
	if after := scramPrincipals(t, c); !slices.Equal(before, after) {
		t.Fatalf("the principals are the same: before %v, after %v", before, after)
	}
}

// A change is a rotation: it never creates a principal, for a user the cluster does not have or for a mechanism the user does not have.
func TestAScramChangeNeverAddsAPrincipal(t *testing.T) {
	c := saslCluster(t)
	before := scramPrincipals(t, c)
	if err := change(c, ScramSHA256, "mallory", "pw"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown user is not found: %v", err)
	}
	if err := change(c, ScramSHA512, "bob", "pw"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a mechanism the user does not have is not found: %v", err)
	}
	if err := change(c, ScramMechanism(0), "bob", "pw"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("PLAIN or no mechanism is refused: %v", err)
	}
	if after := scramPrincipals(t, c); !slices.Equal(before, after) {
		t.Fatalf("no principal was added: before %v, after %v", before, after)
	}
	if err := metadataWith(t, c, kgo.SASL(scram.Auth{User: "bob", Pass: "pw2"}.AsSha256Mechanism())); err != nil {
		t.Fatalf("a refused change left bob's credential as it was: %v", err)
	}
}

// The authority is the backend's, not a client's: a client that sends the same request over a socket is not trusted, however
// it presents itself, and the credential is not changed.
func TestAClientCannotImpersonateTheBackendsOwnAdministration(t *testing.T) {
	c := saslCluster(t)
	req := kmsg.NewPtrAlterUserSCRAMCredentialsRequest()
	up := kmsg.NewAlterUserSCRAMCredentialsRequestUpsertion()
	up.Name, up.Mechanism, up.Iterations, up.Salt, up.SaltedPassword = "bob", 1, 4096, make([]byte, 16), make([]byte, 32)
	req.Upsertions = append(req.Upsertions, up)
	for name, opts := range map[string][]kgo.Opt{
		"without credentials":          nil,
		"naming itself as the backend": {kgo.ClientID("kestrel-backend")},
	} {
		cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.Addrs()[0]), kgo.RequestRetries(0)}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := req.RequestWith(ctx, cl)
		cancel()
		cl.Close()
		if err == nil && len(resp.Results) == 1 && resp.Results[0].ErrorCode == 0 {
			t.Fatalf("%s: a client changed a credential", name)
		}
	}
	if err := metadataWith(t, c, kgo.SASL(scram.Auth{User: "bob", Pass: "pw2"}.AsSha256Mechanism())); err != nil {
		t.Fatalf("bob's credential is as it was: %v", err)
	}
}

// The same trust lets the backend read a cluster that authenticates its clients: the witness is available, and an id that was
// never used is an answer of its own.
func TestTheTransactionWitnessIsAvailableOnAClusterThatAuthenticates(t *testing.T) {
	c := saslCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.TransactionState(ctx, "never-used")
	if err != nil {
		t.Fatalf("the witness is available on a cluster with SASL: %v", err)
	}
	if got.Exists {
		t.Fatalf("an id nobody used does not exist: %+v", got)
	}
}
