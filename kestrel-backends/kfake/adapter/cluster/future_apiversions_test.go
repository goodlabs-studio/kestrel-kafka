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
)

// A canary for a known gap between kfake and a broker (ORKA ask 6, the future-version ApiVersions stimulus). A broker answers an
// ApiVersions request of a version it does not know with UNSUPPORTED_VERSION (35) and, in the version 0 layout, the versions it
// supports (KIP-511), and keeps the connection open so the client can ask again with one it knows. kfake closes the connection
// without an answer. The transport could answer in its place only by taking the frame out of the bytes kfake reads, which changes
// the read path every attribution depends on, so the capability is NOT built and a scenario needing it is Unsupported.
//
// The test pins the present behaviour so that a kfake that starts answering is noticed: when it fails because an answer arrived,
// the gap is closed upstream and the traceability row for ask 6 can be moved.
func TestKfakeClosesTheConnectionOnAnApiVersionsRequestOfAFutureVersionInsteadOfAnswering(t *testing.T) {
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	frame := binary.BigEndian.AppendUint16(nil, 18) // ApiVersions
	frame = binary.BigEndian.AppendUint16(frame, 99)
	frame = binary.BigEndian.AppendUint32(frame, 4242)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff) // a null client id
	conn, err := net.DialTimeout("tcp", c.Addrs()[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	if _, err := io.ReadFull(conn, size); err == nil {
		t.Fatalf("kfake now answers an ApiVersions request of a future version: the gap is closed upstream, and ask 6 can move")
	}
}
