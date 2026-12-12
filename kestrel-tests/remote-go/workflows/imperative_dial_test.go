// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"errors"
	"net"
	"os"
	"syscall"
	"testing"
)

// dialRefusedConnection opens a TCP connection to an address on which a refusal rule is armed. The host refuses by resetting the
// accepted connection, so the connecting side legitimately observes either an established connection that is then reset or a
// connect that already reports the reset: the RST can arrive before connect returns. Both are the refusal; any other failure is
// not, and is returned. The refusal itself is asserted on the host's recorded event, never on which side of connect saw it.
func dialRefusedConnection(dial func() (net.Conn, error)) error {
	connection, err := dial()
	if err == nil {
		return connection.Close()
	}
	if errors.Is(err, syscall.ECONNRESET) {
		return nil
	}
	return err
}

func TestDialRefusedConnection_ConnectReportingTheResetIsTheRefusalNotAFailure(t *testing.T) {
	reset := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNRESET)}
	if err := dialRefusedConnection(func() (net.Conn, error) { return nil, reset }); err != nil {
		t.Fatalf("a reset reported by connect is how a refusal can be observed: %v", err)
	}
}

func TestDialRefusedConnection_AnyOtherConnectFailureIsStillAFailure(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	if err := dialRefusedConnection(func() (net.Conn, error) { return nil, refused }); err == nil {
		t.Fatal("a listener that is not there is not a refusal by the host")
	}
}

func TestDialRefusedConnection_AnEstablishedConnectionIsClosed(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	if err := dialRefusedConnection(func() (net.Conn, error) { return client, nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write([]byte{0}); err == nil {
		t.Fatal("the connection must have been closed")
	}
}
