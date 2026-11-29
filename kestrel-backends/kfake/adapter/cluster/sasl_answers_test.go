// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// What a client sees when it cannot authenticate (S7b, D6-10). kfake closes the connection without a word on wrong
// credentials and accepts any mechanism at the handshake, so a client cannot tell either from a network failure;
// the transport answers as a broker does: SASL_AUTHENTICATION_FAILED, UNSUPPORTED_SASL_MECHANISM.

func metadataWith(t *testing.T, c *Cluster, opts ...kgo.Opt) error {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.Addrs()[0]), kgo.RequestRetries(0)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
	return err
}

func saslCluster(t *testing.T) *Cluster {
	t.Helper()
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, SASL: &SASL{Users: []SASLUser{
		{Mechanism: "PLAIN", Name: "alice", Password: "pw"},
		{Mechanism: "SCRAM-SHA-256", Name: "bob", Password: "pw2"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestAClientWithTheRightCredentialsIsServedForEachMechanism(t *testing.T) {
	c := saslCluster(t)
	for name, mech := range map[string]sasl.Mechanism{
		"plain": plain.Auth{User: "alice", Pass: "pw"}.AsMechanism(),
		"scram": scram.Auth{User: "bob", Pass: "pw2"}.AsSha256Mechanism(),
	} {
		if err := metadataWith(t, c, kgo.SASL(mech)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestWrongCredentialsAreAnsweredSaslAuthenticationFailedForEveryMechanism(t *testing.T) {
	c := saslCluster(t)
	for name, mech := range map[string]sasl.Mechanism{
		"plain wrong password": plain.Auth{User: "alice", Pass: "bad"}.AsMechanism(),
		"plain unknown user":   plain.Auth{User: "mallory", Pass: "pw"}.AsMechanism(),
		"scram wrong password": scram.Auth{User: "bob", Pass: "bad"}.AsSha256Mechanism(),
		"scram unknown user":   scram.Auth{User: "mallory", Pass: "pw2"}.AsSha256Mechanism(),
	} {
		if err := metadataWith(t, c, kgo.SASL(mech)); !errors.Is(err, kerr.SaslAuthenticationFailed) {
			t.Fatalf("%s: want SASL_AUTHENTICATION_FAILED, got %v", name, err)
		}
	}
}

func TestAMechanismNoUserHasIsAnsweredUnsupported(t *testing.T) {
	c := saslCluster(t)
	err := metadataWith(t, c, kgo.SASL(scram.Auth{User: "bob", Pass: "pw2"}.AsSha512Mechanism()))
	if !errors.Is(err, kerr.UnsupportedSaslMechanism) {
		t.Fatalf("want UNSUPPORTED_SASL_MECHANISM, got %v", err)
	}
}

func TestAClientThatDoesNotAuthenticateIsNeverServed(t *testing.T) {
	c := saslCluster(t)
	if err := metadataWith(t, c); err == nil {
		t.Fatal("a client with no SASL was served by a SASL cluster")
	}
}
