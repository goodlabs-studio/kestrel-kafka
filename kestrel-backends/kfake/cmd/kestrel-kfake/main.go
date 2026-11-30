// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Command kestrel-kfake runs the kfake-based KESTREL backend as a sidecar process: it serves the
// control protocol (ADR-0010) and hosts one kfake cluster per session.
//
// A launcher that owns the process starts it with --exit-on-stdin-eof and keeps the write end of the
// process's standard input open for as long as it owns it: when the owner is gone, however it went,
// the operating system closes that pipe, the sidecar reads end of file and shuts down on its own, in
// bounded time (ADR-0014, D).
//
// The control plane has no authentication and no TLS, so it listens on a loopback address only and
// refuses anything else. It prints "listening <address>" on standard output once it is ready, so a
// launcher can read the port it was given when it asked for port 0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "0.1.0-dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kestrel-kfake:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	return runWith(args, os.Stdin)
}

// runWith is run with the standard input it watches given, so a test can close it.
func runWith(args []string, stdin io.Reader) error {
	if len(args) == 1 && args[0] == "--version" {
		// The release version stamped at build time; the distribution checks run it to prove the executable
		// is the version of the Java artifacts it ships with.
		fmt.Println("kestrel-kfake", version)
		return nil
	}
	fs := flag.NewFlagSet("kestrel-kfake", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:0", "loopback address of the control plane")
	debug := fs.String("debug-listen", "", "loopback address of the read-only test-support endpoint (off by default)")
	retention := fs.Int("retention", 0, "events retained per session (0 for the default)")
	maxRemembered := fs.Int("max-remembered-sessions", 0, "closed session ids remembered before new ones are refused (0 for the default)")
	exitOnEOF := fs.Bool("exit-on-stdin-eof", false, "shut down when standard input reaches end of file (set by a launcher that owns the process)")
	grace := fs.Duration("shutdown-grace", 5*time.Second, "how long shutdown waits for sessions to close before exiting anyway")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := requireLoopback(*listen); err != nil {
		return err
	}
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := control.NewServer(control.Options{Version: version, Retention: *retention, MaxRemembered: *maxRemembered})
	g := srv.GRPCServer()

	var dbg *http.Server
	if *debug != "" {
		if err := requireLoopback(*debug); err != nil {
			return err
		}
		dl, err := net.Listen("tcp", *debug)
		if err != nil {
			return err
		}
		dbg = &http.Server{Handler: srv.DebugHandler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = dbg.Serve(dl) }()
		fmt.Printf("debug %s\n", dl.Addr())
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- g.Serve(lis) }()
	fmt.Printf("listening %s\n", lis.Addr())

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	var ownerGone <-chan struct{} // nil blocks for ever: without the flag, standard input means nothing
	if *exitOnEOF {
		ownerGone = watchForEOF(stdin)
	}
	select {
	case <-stop:
	case <-ownerGone:
	case err := <-serveErr:
		within(*grace, srv.Registry().CloseAll)
		return err
	}
	// Streams are cancelled and sessions released, but never for longer than the grace: a close
	// that cannot finish must not keep a process alive that nobody owns any more.
	if !within(*grace, func() {
		g.Stop()
		srv.Registry().CloseAll()
	}) {
		fmt.Fprintln(os.Stderr, "kestrel-kfake: sessions did not close within", *grace, "so the process exits anyway")
		return nil
	}
	if dbg != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = dbg.Shutdown(ctx)
	}
	return nil
}

// requireLoopback refuses an address that is not on the loopback interface.
func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid address %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return errors.New("the control plane has no authentication or TLS, so " + addr + " is refused: use a loopback address")
}

// watchForEOF returns a channel that is closed once r reaches end of file or fails. Whatever is
// written to r is ignored: only the end of the stream says the owner is gone.
func watchForEOF(r io.Reader) <-chan struct{} {
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		_, _ = io.Copy(io.Discard, r)
	}()
	return gone
}

// within runs fn and reports whether it returned within d. fn keeps running if it did not.
func within(d time.Duration, fn func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}
