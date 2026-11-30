// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A refused connection proves a security property only if it is refused for that reason. These controls run the helper the security
// tests end on against brokers that are not the system under test, so no host is needed: an unrelated failure must never be taken for
// a TLS or SASL rejection, and a rejection of the other kind must not satisfy the wrong test.

func TestRefusalKindOf_onlyARejectionIsEvidenceOfOne(t *testing.T) {
	t.Parallel()
	verify := &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
	for name, c := range map[string]struct {
		err  error
		want refusal
		ok   bool
	}{
		"certificate verification failed":    {verify, refusedByTLS, true},
		"unknown authority":                  {x509.UnknownAuthorityError{}, refusedByTLS, true},
		"invalid certificate":                {x509.CertificateInvalidError{Reason: x509.Expired}, refusedByTLS, true},
		"name mismatch":                      {x509.HostnameError{Host: "x"}, refusedByTLS, true},
		"wrapped verification failure":       {&net.OpError{Op: "remote error", Err: verify}, refusedByTLS, true},
		"sasl authentication failed":         {kerr.SaslAuthenticationFailed, refusedBySASL, true},
		"wrapped sasl authentication failed": {errors.Join(errors.New("sasl"), kerr.SaslAuthenticationFailed), refusedBySASL, true},
		"a refused dial":                     {&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, 0, false},
		"a reset":                            {&net.OpError{Op: "read", Err: syscall.ECONNRESET}, 0, false},
		"an end of stream":                   {io.EOF, 0, false},
		"a timeout":                          {context.DeadlineExceeded, 0, false},
		"another broker error":               {kerr.UnsupportedSaslMechanism, 0, false},
		"an unrelated error":                 {errors.New("boom"), 0, false},
	} {
		got, ok := refusalKindOf(c.err)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("%s: refusalKindOf = (%v, %v), want (%v, %v)", name, got, ok, c.want, c.ok)
		}
	}
}

// A broker nobody listens on refuses every dial. That is not a TLS or SASL rejection and must not end the attempt as one, whichever
// rejection the test wants: the attempt returns what it saw, and the helper that the tests use fails them on it.
func TestProduceUntil_aRefusedDialIsNotEvidenceOfARejection(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	for _, want := range []refusal{refusedByTLS, refusedBySASL} {
		bound := 1500 * time.Millisecond
		got, err := produceUntil([]kgo.Opt{kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("t"),
			kgo.RecordRetries(1), kgo.RetryTimeout(bound), kgo.ProduceRequestTimeout(bound)}, bound, want)
		if err != nil {
			t.Fatal(err)
		}
		if got.served || got.refusal != nil {
			t.Fatalf("want %s: a broker that cannot be reached was taken for a rejection: %+v", want, got)
		}
		if got.produced == nil || len(got.seen) == 0 {
			t.Fatalf("want %s: the attempt should report the failure it ended with and the connections it saw fail: %+v", want, got)
		}
		for _, seen := range got.seen {
			if _, ok := refusalKindOf(seen); ok {
				t.Fatalf("want %s: a refused dial was classified as a rejection: %v", want, seen)
			}
		}
	}
}

// A server whose certificate the client does not trust is rejected by the client's verification, and that is evidence of a TLS
// rejection, ending the attempt at once; the same failure does not satisfy a test that is about a SASL rejection.
func TestProduceUntil_aCertificateTheClientDoesNotTrustIsATlsRejectionAndOnlyThat(t *testing.T) {
	t.Parallel()
	chain, key := selfSignedServer(t)
	pair, err := tls.X509KeyPair([]byte(chain), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); _ = c.(*tls.Conn).Handshake() }()
		}
	}()
	bound := 3 * time.Second
	opts := []kgo.Opt{kgo.SeedBrokers(l.Addr().String()), kgo.DefaultProduceTopic("t"),
		kgo.DialTLSConfig(&tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}),
		kgo.RecordRetries(1), kgo.RetryTimeout(bound), kgo.ProduceRequestTimeout(bound)}

	got, err := produceUntil(opts, bound, refusedByTLS)
	if err != nil {
		t.Fatal(err)
	}
	if got.refusal == nil {
		t.Fatalf("a certificate the client does not trust is a TLS rejection, and was not recognised: %+v", got)
	}
	if kind, ok := refusalKindOf(got.refusal); !ok || kind != refusedByTLS {
		t.Fatalf("the evidence is %v, not a TLS verification failure", got.refusal)
	}

	wrong, err := produceUntil(opts, bound, refusedBySASL)
	if err != nil {
		t.Fatal(err)
	}
	if wrong.refusal != nil {
		t.Fatalf("a TLS rejection satisfied a test that is about a SASL rejection: %+v", wrong)
	}
}

// Evidence of a rejection on one connection does not hide a record that was acknowledged on another: when the refusal was seen and the
// produce ended with success, the attempt was served, and a test that wanted a refusal fails on it.
func TestSettle_anAcknowledgedRecordIsNeverHiddenByRefusalEvidence(t *testing.T) {
	t.Parallel()
	rejection := &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
	seen := []error{rejection}

	served := settle(rejection, nil, seen)
	if !served.served || served.refusal != nil {
		t.Fatalf("a record was acknowledged although a rejection was seen on another connection: the attempt was served, not refused: %+v", served)
	}
	if len(served.seen) != 1 {
		t.Fatalf("what the attempt saw is kept for the report: %+v", served)
	}

	refused := settle(rejection, context.Canceled, seen)
	if refused.served || refused.refusal == nil {
		t.Fatalf("a cancelled produce after a rejection is the refusal the test wanted: %+v", refused)
	}

	neither := settle(nil, context.DeadlineExceeded, []error{io.EOF})
	if neither.served || neither.refusal != nil || neither.produced == nil {
		t.Fatalf("a timeout with no rejection seen is evidence of nothing: %+v", neither)
	}
}
