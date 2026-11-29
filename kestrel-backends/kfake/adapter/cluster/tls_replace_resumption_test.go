// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"
)

// A client that resumed a TLS session would never be shown the certificate the broker now holds (TLS 1.3 resumption sends none), so
// a certificate that was replaced would reach only the clients that had never connected. Replacing the certificate ends the sessions
// of the one it replaces: the next connection of a client that holds one handshakes in full and is offered the new certificate.
func TestAReplacedCertificateIsOfferedToAClientThatHoldsASessionOfTheOldOne(t *testing.T) {
	oldCfg, _ := selfSigned(t, "127.0.0.1")
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}, TLS: oldCfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	newCfg, _ := selfSigned(t, "127.0.0.1")
	trusted := x509.NewCertPool()
	for _, cfg := range []*tls.Config{oldCfg, newCfg} {
		leaf, err := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		trusted.AddCert(leaf)
	}

	client := &tls.Config{RootCAs: trusted, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13, ClientSessionCache: tls.NewLRUClientSessionCache(4)}
	dial := func() (leaf []byte, resumed bool) {
		t.Helper()
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", c.Addrs()[0], client)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		// A TLS 1.3 session ticket arrives after the handshake, with the first read of the connection.
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, _ = conn.Read(make([]byte, 1))
		state := conn.ConnectionState()
		return state.PeerCertificates[0].Raw, state.DidResume
	}

	first, _ := dial()
	if _, resumed := dial(); !resumed {
		t.Fatal("premise: a second connection of the same client resumes the session, so the cache is working")
	}

	if err := c.Transport().ReplaceCertificate(newCfg.Certificates[0]); err != nil {
		t.Fatal(err)
	}
	after, resumed := dial()
	if resumed {
		t.Fatal("the connection after the replacement resumed a session of the old certificate")
	}
	if bytes.Equal(after, first) {
		t.Fatal("the connection after the replacement was offered the old certificate")
	}
	if !bytes.Equal(after, newCfg.Certificates[0].Certificate[0]) {
		t.Fatal("the connection after the replacement was not offered the new certificate")
	}
}
