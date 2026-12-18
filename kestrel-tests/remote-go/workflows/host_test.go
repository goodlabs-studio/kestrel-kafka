// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package workflows holds the consumer workflows of the remote API (design/consumer-api-consolidation.md section 14): each one a
// stranger's use of the generated bindings alone, against a host launched as a child process, with none of the conformance
// suite's fixtures. It needs KESTREL_JAVA and KESTREL_HOST_CLASSPATH, and fails without them: a run without a real host proves
// nothing. KESTREL_SIDECAR_EXECUTABLE is optional.
package workflows

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// startHost launches the host as a child process, hands it the verifier of a secret only this test knows, waits for its
// ready line and returns the loopback address and the secret. When the test ends it closes the host's input, which is
// how the host is told to stop, and requires it to exit cleanly.
func startHost(t *testing.T, args ...string) (address, secret, instance string) {
	t.Helper()
	java, classpath := os.Getenv("KESTREL_JAVA"), os.Getenv("KESTREL_HOST_CLASSPATH")
	if java == "" || classpath == "" {
		t.Fatal("KESTREL_JAVA and KESTREL_HOST_CLASSPATH must name a Java launcher and the host's classpath")
	}
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	secret = hex.EncodeToString(raw)

	cmd := exec.Command(java, append([]string{"-cp", classpath, "studio.goodlabs.kafka.kestrel.host.HostMain"}, args...)...)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the host: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case err := <-exited:
			if err != nil {
				t.Errorf("the host must exit with status 0 once its input is closed: %v", err)
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			t.Error("the host did not exit within 30s of its input being closed")
		}
	})

	// The first line the host reads is the verifier of the credential; it never sees the secret itself.
	sum := sha256.Sum256([]byte(secret))
	if _, err := fmt.Fprintf(stdin, "sha-256:%s\n", hex.EncodeToString(sum[:])); err != nil {
		t.Fatalf("giving the host its credential verifier: %v", err)
	}

	ready := make(chan string, 1)
	go func() {
		reader := bufio.NewReader(stdout)
		for {
			line, err := reader.ReadString('\n')
			if strings.HasPrefix(line, "kestrel-host-ready ") {
				ready <- line
				_, _ = io.Copy(io.Discard, reader)
				return
			}
			if err != nil {
				close(ready)
				return
			}
		}
	}()
	select {
	case line, ok := <-ready:
		if !ok {
			t.Fatal("the host exited before it was ready")
		}
		for _, field := range strings.Fields(line) {
			if strings.HasPrefix(field, "address=") {
				address = strings.TrimPrefix(field, "address=")
			}
			if strings.HasPrefix(field, "instance=") {
				instance = strings.TrimPrefix(field, "instance=")
			}
		}
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the host was not ready within 60s")
	}
	return address, secret, instance
}
