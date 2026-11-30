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
	"crypto/tls"
	"crypto/x509"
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

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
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

// reporter is where a host's own failures go: the test that owns a dedicated host, or the package for the shared one (which
// belongs to no single test, so it must never hold a *testing.T of an unrelated test).
type reporter interface {
	Helper()
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

type host struct {
	t        reporter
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
	v, err := requireEnvValue(name)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func requireEnvValue(name string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return "", fmt.Errorf("%s is not set: this suite runs against a real KESTREL host, and a run without one proves nothing (see harness_test.go)", name)
	}
	return v, nil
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
	secretsByVerifier.Store(string(sum[:]), secret) // so a harness that sees only the verifier knows whose credential it is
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
	h, err := launchHost(t, principalSecret, args...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.stop() })
	return h
}

// launchHost starts the child process and returns once it printed its ready line. Failures are returned, never reported
// against a test, so a host that belongs to no test (the shared one) can use it; rep receives the host's later reports.
func launchHost(rep reporter, principalSecret string, args ...string) (*host, error) {
	java, err := requireEnvValue("KESTREL_JAVA")
	if err != nil {
		return nil, err
	}
	classpath, err := requireEnvValue("KESTREL_HOST_CLASSPATH")
	if err != nil {
		return nil, err
	}
	launched := time.Now()
	h := &host{t: rep, principalSecret: principalSecret, done: make(chan error, 1)}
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
		return nil, err
	}
	h.stdin, err = h.cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	if err := h.cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting the host: %w", err)
	}
	go func() { h.done <- h.cmd.Wait() }()
	sum := sha256.Sum256([]byte(h.principalSecret))
	if _, err := fmt.Fprintf(h.stdin, "sha-256:%s\n", hex.EncodeToString(sum[:])); err != nil {
		_ = h.cmd.Process.Kill()
		return nil, fmt.Errorf("giving the host its principal's verifier: %w", err)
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
			return nil, errors.New("the host exited before it was ready")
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
		return nil, errors.New("the host did not become ready within 60s")
	}
	rep.Logf("kestrel-timing host-ready %d ms", time.Since(launched).Milliseconds())
	h.conn, err = grpc.NewClient(h.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = h.cmd.Process.Kill()
		return nil, err
	}
	return h, nil
}

// stop ends the owner's input and requires the host to exit with status 0, which it does only after it released every
// cluster and closed its registry (the sidecar with it).
func (h *host) stop() {
	h.t.Helper()
	stopping := time.Now()
	defer func() { h.t.Logf("kestrel-timing host-exit %d ms", time.Since(stopping).Milliseconds()) }()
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

// refusal names what a security test proves with a refused connection. A failed connection is evidence of one only if the failure is
// that refusal: a client that could not reach the broker, was reset, or timed out has been refused nothing.
type refusal int

const (
	// refusedByTLS: the client rejected the server's certificate (an unknown authority, an invalid certificate, a name that does not match).
	refusedByTLS refusal = iota + 1
	// refusedBySASL: the broker rejected the credentials (SASL authentication failed).
	refusedBySASL
)

func (r refusal) String() string {
	switch r {
	case refusedByTLS:
		return "a TLS certificate verification failure"
	case refusedBySASL:
		return "a SASL authentication failure"
	}
	return "no refusal"
}

// refusalKindOf says which refusal err is evidence of, if any. A refused dial, a reset, an end of stream, a timeout and every other
// transport error are evidence of nothing about security.
func refusalKindOf(err error) (refusal, bool) {
	var verify *tls.CertificateVerificationError
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	var host x509.HostnameError
	switch {
	case errors.As(err, &verify), errors.As(err, &unknown), errors.As(err, &invalid), errors.As(err, &host):
		return refusedByTLS, true
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return refusedBySASL, true
	}
	return 0, false
}

// connectEvidence is a client hook that records every failed connection (a refused dial, a TLS handshake that failed, a SASL
// authentication that was refused: franz-go calls it after it dialled AND initialised the connection) and signals only the first
// failure that is the refusal the test is about. The rest are kept, to say what the attempt saw instead.
type connectEvidence struct {
	want refusal
	once sync.Once
	ch   chan error
	mu   sync.Mutex
	seen []error
}

func newConnectEvidence(want refusal) *connectEvidence {
	return &connectEvidence{want: want, ch: make(chan error, 1)}
}

func (c *connectEvidence) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.seen = append(c.seen, err)
	c.mu.Unlock()
	if kind, ok := refusalKindOf(err); ok && kind == c.want {
		c.once.Do(func() { c.ch <- err })
	}
}

func (c *connectEvidence) failures() []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]error(nil), c.seen...)
}

// attempt is what ended one produce of an unmodified client.
type attempt struct {
	served   bool    // the record was acknowledged
	produced error   // what the produce itself ended with, when it was not served
	refusal  error   // the first failed connection that is the wanted refusal, nil if there was none
	seen     []error // every failed connection, for the report of an attempt that saw none that counts
}

// produceUntil produces one record with an unmodified client built from opts. With want 0 it waits for the record to be
// acknowledged or the produce to fail. With a wanted refusal it ends at the first failed connection that IS that refusal, the
// event the test is about, without waiting out the client's retry bound for each of them; any other failed connection is recorded and
// the client goes on retrying within its bound, as it would have, so an unrelated failure cannot end the attempt. bound stays the
// watchdog: an attempt that is neither served nor refused as wanted returns what it saw, which is evidence of nothing.
func produceUntil(opts []kgo.Opt, bound time.Duration, want refusal) (attempt, error) {
	var evidence *connectEvidence
	if want != 0 {
		evidence = newConnectEvidence(want)
		opts = append(opts, kgo.WithHooks(evidence))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return attempt{}, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr() }()
	if evidence == nil {
		produced := <-result
		return attempt{served: produced == nil, produced: produced}, nil
	}
	select {
	case produced := <-result:
		// The produce ended first; the wanted refusal may still have been seen before it did.
		var refused error
		select {
		case refused = <-evidence.ch:
		default:
		}
		return settle(refused, produced, evidence.failures()), nil
	case refused := <-evidence.ch:
		// Both may be ready: the refusal was seen, and so may the acknowledgement of a record on another connection. What the produce
		// ended with is read after it was cancelled, and decides: the select must not pick the evidence over a record that was acked.
		cancel()
		return settle(refused, <-result, evidence.failures()), nil
	}
}

// settle is what an attempt came to, given the wanted refusal if one was seen and what the produce ended with. A record that was
// acknowledged is a client that was served, whatever refusals it saw on the way: a security test that wanted a refusal must fail on
// it, and evidence of a rejection on one connection cannot hide a success on another.
func settle(refused, produced error, seen []error) attempt {
	if produced == nil {
		return attempt{served: true, seen: seen}
	}
	return attempt{produced: produced, refusal: refused, seen: seen}
}

// produceWithOpts is produceUntil for a test. It returns nil when the record was acknowledged (the caller fails on that when it wanted
// a refusal), the produce's error when no refusal was wanted, and, for a wanted refusal, the connection failure that is it. An
// attempt that ended in some other failure (a refused dial, a reset, a timeout) fails the test: it shows nothing was rejected for the
// reason the test is about.
func produceWithOpts(t *testing.T, opts []kgo.Opt, bound time.Duration, want refusal) error {
	t.Helper()
	got, err := produceUntil(opts, bound, want)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case got.served:
		return nil
	case want == 0:
		return got.produced
	case got.refusal != nil:
		return got.refusal
	}
	t.Fatalf("the attempt was not served, but it saw no %s: it ended with %v after the failed connections %v. Neither is evidence that it was rejected for the reason under test.",
		want, got.produced, got.seen)
	return nil
}
