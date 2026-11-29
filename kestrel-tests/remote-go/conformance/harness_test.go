// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The harness is a consumer's: it starts the KESTREL host as a child process (ADR-0017 section 2, child mode), hands it
// the principal's credential verifier on standard input, reads the address it prints, and dials it with plain generated
// bindings. It knows nothing of KESTREL's Java. Three environment variables say how to launch the host:
//
//	KESTREL_JAVA                a java launcher (Java 17 or newer)
//	KESTREL_HOST_CLASSPATH      the host and what it needs, path-separated
//	KESTREL_SIDECAR_EXECUTABLE  optional: an explicit sidecar executable; without it the host extracts the packaged one
//	KESTREL_HOST_PATH           optional: the PATH the host runs with (the pinned run takes every directory holding go off it)
//	KESTREL_HOST_TMPDIR         optional: the host's temporary directory (the pinned run hands it one nobody used, so the
//	                            packaged sidecar can only be extracted from the artifact)
//
// Without them a test that needs a host fails: it never skips, so a green run means the host was exercised.

const readyPrefix = "kestrel-host-ready "

type host struct {
	t        *testing.T
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	address  string
	instance string
	done     chan error

	principalSecret string
	conn            *grpc.ClientConn
	// backendKilled says a test ended the sidecar under the host, so the host cannot release what it no longer reaches and may
	// exit with a failure status; it must still exit.
	backendKilled bool
	// output is everything the host wrote to its standard output and its standard error, kept so a test can show that a secret
	// it handed over never appears in either.
	output *syncBuffer
	// killed says a test killed the host process hard; there is then no clean exit to require, only that the process is gone.
	killed bool
}

// kill ends the host process without any chance to release anything: no signal handler, no owner input ending, no
// shutdown hook. It returns once the process is gone.
func (h *host) kill() {
	h.t.Helper()
	h.killed = true
	if err := h.cmd.Process.Kill(); err != nil {
		h.t.Fatalf("killing the host: %v", err)
	}
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(30 * time.Second):
		h.t.Fatalf("the killed host did not end within 30s")
	}
}

func requireEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is not set: this suite runs against a real KESTREL host, and a run without one proves nothing (see harness_test.go)", name)
	}
	return v
}

func secret() string {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func verifierOf(secret string) *remotev1.CredentialVerifier {
	sum := sha256.Sum256([]byte(secret))
	return &remotev1.CredentialVerifier{Algorithm: "sha-256", Digest: sum[:]}
}

// startHost launches a host and registers its shutdown: when the test ends the owner's input is closed, and the host
// must exit cleanly within a bound, leaving nothing behind.
func startHost(t *testing.T, args ...string) *host {
	t.Helper()
	return startHostAs(t, secret(), args...)
}

// --8<-- [start:remote-host-lifecycle]
// startHostAs starts a host whose principal's credential is the given secret: a host started after another one died can be
// the same principal's, which is what a restarted deployment is.
func startHostAs(t *testing.T, principalSecret string, args ...string) *host {
	t.Helper()
	java := requireEnv(t, "KESTREL_JAVA")
	classpath := requireEnv(t, "KESTREL_HOST_CLASSPATH")
	h := &host{t: t, principalSecret: principalSecret, done: make(chan error, 1)}
	jvmArgs := []string{}
	if tmp := os.Getenv("KESTREL_HOST_TMPDIR"); tmp != "" {
		jvmArgs = append(jvmArgs, "-Djava.io.tmpdir="+tmp)
	}
	cmdArgs := append(append(jvmArgs, "-cp", classpath, "studio.goodlabs.kafka.kestrel.host.HostMain"), args...)
	h.cmd = exec.Command(java, cmdArgs...)
	if path, ok := os.LookupEnv("KESTREL_HOST_PATH"); ok {
		h.cmd.Env = append(os.Environ(), "PATH="+path)
	}
	h.output = &syncBuffer{}
	h.cmd.Stderr = io.MultiWriter(os.Stderr, h.output)
	stdout, err := h.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	h.stdin, err = h.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.cmd.Start(); err != nil {
		t.Fatalf("starting the host: %v", err)
	}
	go func() { h.done <- h.cmd.Wait() }()
	sum := sha256.Sum256([]byte(h.principalSecret))
	if _, err := fmt.Fprintf(h.stdin, "sha-256:%s\n", hex.EncodeToString(sum[:])); err != nil {
		t.Fatalf("giving the host its principal's verifier: %v", err)
	}
	lines := make(chan string, 1)
	go func() {
		r := bufio.NewReader(stdout)
		for {
			line, err := r.ReadString('\n')
			if strings.HasPrefix(line, readyPrefix) {
				lines <- strings.TrimSpace(line)
				break
			}
			if err != nil {
				close(lines)
				return
			}
		}
		_, _ = io.Copy(h.output, r)
	}()
	select {
	case line, ok := <-lines:
		if !ok {
			t.Fatal("the host exited before it was ready")
		}
		for _, field := range strings.Fields(strings.TrimPrefix(line, readyPrefix)) {
			switch {
			case strings.HasPrefix(field, "address="):
				h.address = strings.TrimPrefix(field, "address=")
			case strings.HasPrefix(field, "instance="):
				h.instance = strings.TrimPrefix(field, "instance=")
			}
		}
	case <-time.After(60 * time.Second):
		_ = h.cmd.Process.Kill()
		t.Fatal("the host did not become ready within 60s")
	}
	h.conn, err = grpc.NewClient(h.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.stop() })
	return h
}

// stop ends the owner's input and requires the host to exit with status 0, which it does only after it released every
// cluster and closed its registry (the sidecar with it).
func (h *host) stop() {
	h.t.Helper()
	if h.conn != nil {
		_ = h.conn.Close()
		h.conn = nil
	}
	if h.stdin != nil {
		_ = h.stdin.Close()
		h.stdin = nil
	}
	select {
	case err := <-h.done:
		h.done <- err
		if h.killed {
			// Nothing to require of a host that was killed but that it is gone.
		} else if err != nil && h.backendKilled {
			h.t.Logf("the host exited with %v after its backend was ended under it, as expected", err)
		} else if err != nil {
			h.t.Errorf("the host did not exit cleanly after its owner's input ended: %v", err)
		}
	case <-time.After(30 * time.Second):
		_ = h.cmd.Process.Kill()
		h.t.Errorf("the host did not exit within 30s of its owner's input ending")
	}
}
// --8<-- [end:remote-host-lifecycle]

// as returns a context carrying the bearer secret, the standard authorization metadata.
func as(secret string) context.Context {
	if secret == "" {
		return context.Background()
	}
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+secret)
}

func (h *host) principal() context.Context { return as(h.principalSecret) }

// backendOptions: an explicit sidecar executable when the environment names one, the packaged one otherwise.
func backendOptions() map[string]string {
	if exe := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); exe != "" {
		return map[string]string{"executable": exe}
	}
	return map[string]string{}
}

func createRequest(key, sessionSecret string) *remotev1.CreateSessionRequest {
	return &remotev1.CreateSessionRequest{
		IdempotencyKey: key,
		Backend:        "kfake",
		BackendOptions: backendOptions(),
		Specification: &remotev1.ClusterSpec{
			Brokers:      1,
			Topics:       []*remotev1.TopicSpec{{Name: "t", Partitions: 1}},
			KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7},
		},
		SessionCredentialVerifier: verifierOf(sessionSecret),
	}
}

// errorKind is the typed kind of a refused call, and ok=false when the failure carries none.
func errorKind(err error) (remotev1.ErrorKind, bool) {
	var st *status.Status
	if s, ok := status.FromError(err); ok {
		st = s
	}
	if st == nil {
		return 0, false
	}
	for _, d := range st.Details() {
		if detail, ok := d.(*remotev1.ErrorDetail); ok {
			return detail.GetKind(), true
		}
	}
	return 0, false
}

func errorDetail(err error) *remotev1.ErrorDetail {
	if s, ok := status.FromError(err); ok {
		for _, d := range s.Details() {
			if detail, ok := d.(*remotev1.ErrorDetail); ok {
				return detail
			}
		}
	}
	return nil
}

func mustBeRefusedWith(t *testing.T, err error, want remotev1.ErrorKind) {
	t.Helper()
	if err == nil {
		t.Fatalf("the call was not refused; want %v", want)
	}
	got, ok := errorKind(err)
	if !ok {
		t.Fatalf("the refusal carries no typed detail: %v", err)
	}
	if got != want {
		t.Fatalf("refused with %v, want %v (%v)", got, want, err)
	}
}

// freePort returns a port that was free when asked, for a cluster whose endpoints are explicit.
func freePort(t *testing.T) uint32 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint32(l.Addr().(*net.TCPAddr).Port)
}

var errNoEvent = errors.New("no message within the wait")

// syncBuffer is a bytes.Buffer that two goroutines (the output copiers) may write while a test reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
