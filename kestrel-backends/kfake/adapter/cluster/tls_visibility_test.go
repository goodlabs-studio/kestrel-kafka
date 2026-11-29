// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// The TLS feasibility proof (S7a, #66/#67, D6-07/D6-08). The question: can the transport still observe and
// attribute request and response frames when the data plane speaks TLS? kfake applies its own TLS option
// *after* the listener it is given (tls.NewListener(ListenFn(...))), so a ListenFn wrapper sees ciphertext.
// The way out is not to use kfake's option: the transport terminates TLS itself, on the accepted socket and
// below the frame view, so what kfake reads and what the transport collects are plaintext frames.
// The first test is the refutation of the naive route, the second the proof of the route that works.
//
// Consequences and limits. The handshake runs on the first read, inside kfake's reader of that connection:
// a failed handshake is a failed read, the connection closes with reason PEER and no request is recorded
// for it. A reset is set on the socket under the TLS layer (rawConn), not on the TLS connection. The
// sidecar's own probes dial its listener with verification off: the peer is the listener this process
// opened and the probe carries no client traffic. The caller supplies the certificate chain and key
// (TlsSettings); KESTREL mints nothing. Mutual TLS, protocol-version and cipher refusals and a fault rule
// for the handshake are not provided (D6-08 stays Partial). The real-sidecar TlsContract shows the same
// attribution with an unmodified Kafka client.

// selfSigned returns a server config for the hosts and the certificate pool a client trusts.
func selfSigned(t *testing.T, hosts ...string) (*tls.Config, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kestrel-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}, pool
}

// tlsSeen records the requests the engine identified and the responses the transport attributed.
type tlsSeen struct {
	recordingObserver
	rmu      sync.Mutex
	requests []string
}

func (s *tlsSeen) requestIDs() []string {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	return append([]string(nil), s.requests...)
}

func produceOnce(t *testing.T, addr string, pool *x509.CertPool) error {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DialTLSConfig(&tls.Config{RootCAs: pool, ServerName: "127.0.0.1"}),
		kgo.DisableIdempotentWrite(), kgo.RecordDeliveryTimeout(5*time.Second), kgo.ProduceRequestTimeout(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Value: []byte("v")}).FirstErr()
}

func TestKfakesOwnTLSOptionHidesTheFramesFromTheTransport(t *testing.T) {
	cfg, pool := selfSigned(t, "127.0.0.1")
	tr := newTransport()
	seen := &tlsSeen{}
	tr.Observe(seen)
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "t"), kfake.TLS(cfg),
		kfake.ListenFn(tr.listenFn("127.0.0.1", "127.0.0.1")))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tr.install(c)
	eng := requestmatch.Install(c)
	eng.Subscribe(func(r requestmatch.Request) {
		seen.rmu.Lock()
		seen.requests = append(seen.requests, r.ID)
		seen.rmu.Unlock()
		tr.bind(r.ID)
	})

	// The client succeeds: kfake serves it through its own TLS.
	if err := produceOnce(t, c.ListenAddrs()[0], pool); err != nil {
		t.Fatalf("the produce through kfake's TLS must work, or this test proves nothing: %v", err)
	}
	if len(seen.requestIDs()) == 0 {
		t.Fatal("the engine saw no request: the proof is void")
	}
	// What the transport saw was ciphertext: no frame could be attributed, so no response was recorded for any
	// request, and each request the engine handled was reported as one nothing could be attributed to.
	if got := seen.written(); len(got) != 0 {
		t.Fatalf("the transport attributed %v under kfake's TLS: the premise of the refutation is wrong", got)
	}
	if len(seen.all()) == 0 {
		t.Fatal("requests were handled that no frame could be attributed to, and no defect said so: attribution would fail open")
	}
}

func TestTLSTerminatedByTheTransportKeepsFramesObservableAndAttributed(t *testing.T) {
	cfg, pool := selfSigned(t, "127.0.0.1")
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}, TLS: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	seen := &tlsSeen{}
	c.Transport().Observe(seen)
	c.Engine().Subscribe(func(r requestmatch.Request) {
		seen.rmu.Lock()
		seen.requests = append(seen.requests, r.ID)
		seen.rmu.Unlock()
	})
	if err := produceOnce(t, c.Addrs()[0], pool); err != nil {
		t.Fatalf("produce over TLS: %v", err)
	}
	if len(seen.requestIDs()) == 0 {
		t.Fatal("no request was seen")
	}
	if d := seen.all(); len(d) != 0 {
		t.Fatalf("attribution failed under TLS: %v", d)
	}
	written := map[string]bool{}
	for _, id := range seen.written() {
		written[id] = true
	}
	// The Produce, at least, is attributed with its response.
	if len(written) == 0 {
		t.Fatal("no response was attributed to a request under TLS")
	}
}
