// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Owner decision of 2026-11-25 (real Kafka semantics): a SaslHandshake for a mechanism the broker does not offer is answered
// UNSUPPORTED_SASL_MECHANISM (33) with the mechanisms it does offer, and the connection is then closed. A second handshake on the
// same connection is not answered, and renegotiation on one connection is not offered.
func TestAnUnsupportedMechanismIsAnsweredThirtyThreeAndTheConnectionIsClosed(t *testing.T) {
	c := saslCluster(t)
	conn, err := net.DialTimeout("tcp", c.Addrs()[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	handshake := func(corr int32, mechanism string) error {
		req := kmsg.NewPtrSASLHandshakeRequest()
		req.SetVersion(1)
		req.Mechanism = mechanism
		body := req.AppendTo(nil)
		frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
		frame = binary.BigEndian.AppendUint16(frame, 1)
		frame = binary.BigEndian.AppendUint32(frame, uint32(corr))
		frame = binary.BigEndian.AppendUint16(frame, 0xffff) // a null client id
		frame = append(frame, body...)
		_, werr := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...))
		return werr
	}
	if err := handshake(1, "SCRAM-SHA-512"); err != nil { // no user of the cluster has it
		t.Fatal(err)
	}
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		t.Fatalf("the unsupported mechanism is answered: %v", err)
	}
	answer := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(conn, answer); err != nil {
		t.Fatal(err)
	}
	resp := kmsg.NewPtrSASLHandshakeResponse()
	resp.SetVersion(1)
	if err := resp.ReadFrom(answer[4:]); err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 33 || len(resp.SupportedMechanisms) == 0 {
		t.Fatalf("UNSUPPORTED_SASL_MECHANISM and the mechanisms it offers: %+v", resp)
	}
	// The connection is closed: nothing more can be read, and a second handshake is not answered.
	_ = handshake(2, "PLAIN")
	if _, err := io.ReadFull(conn, size[:]); err == nil {
		t.Fatal("a broker closes the connection after UNSUPPORTED_SASL_MECHANISM, and answers nothing more on it")
	}
}
