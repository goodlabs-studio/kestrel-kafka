// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
	"testing"

	"google.golang.org/grpc"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The consumer's own discipline, tested without a host: a scripted host stream, a product that counts what it was asked, and no clock.

type fakeStream struct {
	grpc.ClientStream
	mu    sync.Mutex
	sent  []*remotev1.BindingClientMessage
	inbox chan *remotev1.BindingHostMessage
}

func newFakeStream(messages ...*remotev1.BindingHostMessage) *fakeStream {
	f := &fakeStream{inbox: make(chan *remotev1.BindingHostMessage, 16)}
	for _, m := range messages {
		f.inbox <- m
	}
	return f
}

func (f *fakeStream) Send(m *remotev1.BindingClientMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, m)
	return nil
}
func (f *fakeStream) Recv() (*remotev1.BindingHostMessage, error) {
	m, ok := <-f.inbox
	if !ok {
		return nil, io.EOF
	}
	return m, nil
}
func (f *fakeStream) CloseSend() error { close(f.inbox); return nil }
func (f *fakeStream) kinds() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.sent {
		switch {
		case m.GetAttach() != nil:
			out = append(out, "attach")
		case m.GetResume() != nil:
			out = append(out, "resume:"+m.GetResume().GetState().String())
		case m.GetReceipt() != nil:
			out = append(out, "receipt")
		case m.GetFailure() != nil:
			out = append(out, "failure")
		case m.GetClosed() != nil:
			out = append(out, "closed")
		default:
			out = append(out, "other")
		}
	}
	return out
}

type fakeClient struct {
	remotev1.ScenariosClient
	stream *fakeStream
}

func (c *fakeClient) OpenBindingSession(context.Context, ...grpc.CallOption) (remotev1.Scenarios_OpenBindingSessionClient, error) {
	return c.stream, nil
}

type countingProduct struct {
	mu       sync.Mutex
	releases int
	failWith error
}

func (p *countingProduct) Open(context.Context, Opened) error { return nil }
func (p *countingProduct) Release(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.releases++
	return p.failWith
}
func (p *countingProduct) count() int { p.mu.Lock(); defer p.mu.Unlock(); return p.releases }

func attached(resume bool) *remotev1.BindingHostMessage {
	return &remotev1.BindingHostMessage{Epoch: 2, Body: &remotev1.BindingHostMessage_Attached{Attached: &remotev1.BindingAttached{
		Run: &remotev1.Run{State: remotev1.RunState_RUN_STATE_RUNNING}, ResumeExpected: resume}}}
}

func finish() *remotev1.BindingHostMessage {
	return &remotev1.BindingHostMessage{Epoch: 2, Body: &remotev1.BindingHostMessage_Finish{Finish: &remotev1.BindingFinish{}}}
}

func cancel() *remotev1.BindingHostMessage {
	return &remotev1.BindingHostMessage{Epoch: 2, Body: &remotev1.BindingHostMessage_Cancel{Cancel: &remotev1.BindingCancel{}}}
}

func seeded(product Product) (*Binding, *Journal) {
	journal := NewJournal()
	journal.attach() // this process held the session before the stream was lost
	journal.receive("run/x", 1)
	journal.start("run/x")
	return &Binding{Product: product}, journal
}

func receiptOf(id string) *remotev1.BindingReceipt {
	return &remotev1.BindingReceipt{InvocationId: id, Body: &remotev1.BindingReceipt_Done{Done: &remotev1.BindingDone{}}}
}

func indexOf(items []string, want string) int {
	for i, item := range items {
		if item == want {
			return i
		}
	}
	return -1
}

// A receipt completed while the new stream is still shaking hands is journaled at once and written only after the host has heard where the
// consumer stands: before then the host refuses it.
func TestAReceiptCompletedDuringTheHandshakeIsJournaledAndNeverWrittenBeforeTheResume(t *testing.T) {
	for _, stage := range []string{"before-resume", "after-resume"} {
		product := &countingProduct{}
		binding, journal := seeded(product)
		stream := newFakeStream(attached(true), finish())
		s := &session{binding: binding, scenarios: &fakeClient{stream: stream}, journal: journal}
		s.operations, s.stopOperations = context.WithCancel(context.Background())
		s.handshake = func(at string) {
			if at == stage {
				s.report("run/x", receiptOf("run/x"), nil, nil) // the operation that was running finishes right now
			}
		}
		if _, done, err := s.stream(context.Background(), 2); !done || err != nil {
			t.Fatalf("%s: served to its end: %v %v", stage, done, err)
		}
		kinds := stream.kinds()
		resume, receipt := -1, indexOf(kinds, "receipt")
		for i, k := range kinds {
			if len(k) > 6 && k[:6] == "resume" {
				resume = i
			}
		}
		if resume < 0 || receipt >= 0 && receipt < resume {
			t.Fatalf("%s: nothing application-level is written before the resume: %v", stage, kinds)
		}
		if stage == "after-resume" && receipt < 0 {
			t.Fatalf("%s: a receipt completed after the resume was built must still reach the host once the stream is ready: %v", stage, kinds)
		}
		if journal.state("run/x") != stateCompleted {
			t.Fatalf("%s: what the operation observed is journaled whatever the stream does", stage)
		}
	}
}

// Closed says the clients are released: with a release that failed, the failure is said instead and the error is returned.
func TestACleanupThatFailsIsReportedAndClosedIsNeverSent(t *testing.T) {
	product := &countingProduct{failWith: errors.New("the producer would not close")}
	binding, journal := seeded(product)
	stream := newFakeStream(attached(true), cancel())
	s := &session{binding: binding, scenarios: &fakeClient{stream: stream}, journal: journal}
	s.operations, s.stopOperations = context.WithCancel(context.Background())
	_, done, err := s.stream(context.Background(), 2)
	if !done || err == nil {
		t.Fatalf("a release that failed is an error of serving: %v %v", done, err)
	}
	kinds := stream.kinds()
	if indexOf(kinds, "closed") >= 0 || indexOf(kinds, "failure") < 0 {
		t.Fatalf("the failure is reported and Closed is not: %v", kinds)
	}
}

// Every way serving ends releases once: the caller's own cancellation, and a fence, with resources open.
func TestServingEndsReleasingOnCancellationAndOnFencing(t *testing.T) {
	// the caller cancels while the stream is quiet
	product := &countingProduct{}
	binding, journal := seeded(product)
	stream := newFakeStream(attached(true))
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- binding.Serve(ctx, &fakeClient{stream: stream}, Run{ID: "run"}, journal) }()
	for len(stream.kinds()) < 2 { // attached and resumed: the session is up
		select {
		case err := <-served:
			t.Fatalf("serving ended before the test cancelled it: %v", err)
		default:
			runtime.Gosched()
		}
	}
	stop()
	close(stream.inbox)
	if err := <-served; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled by the caller: %v", err)
	}
	if product.count() != 1 {
		t.Fatalf("the caller's cancellation left the product's clients open or released them twice: %d", product.count())
	}

	// a fence stops the session; what it held is released
	fenced := &countingProduct{}
	binding, journal = seeded(fenced)
	fence := &remotev1.BindingHostMessage{Body: &remotev1.BindingHostMessage_Fence{Fence: &remotev1.BindingFence{CurrentEpoch: 9}}}
	err := binding.Serve(context.Background(), &fakeClient{stream: newFakeStream(attached(false), fence)}, Run{ID: "run"}, journal)
	if !errors.Is(err, ErrFenced) || fenced.count() != 1 {
		t.Fatalf("a fenced session stops and releases: %v, releases %d", err, fenced.count())
	}

	// a release that failed on the way out is reported by Serve, not swallowed
	broken := &countingProduct{failWith: errors.New("close failed")}
	binding, journal = seeded(broken)
	err = binding.Serve(context.Background(), &fakeClient{stream: newFakeStream(attached(false), fence)}, Run{ID: "run"}, journal)
	if !errors.Is(err, ErrFenced) || err.Error() == ErrFenced.Error() {
		t.Fatalf("the failed release is reported beside the reason serving ended: %v", err)
	}
}

// The controller endpoint the host hands in the open request reaches the product that opens the clients (BindingOpen.controller_bootstrap_servers), beside the bootstrap addresses and never
// instead of them; a declaration states whether the consumer uses it.
type recordingProduct struct {
	countingProduct
	opened chan Opened
}

func (p *recordingProduct) Open(_ context.Context, o Opened) error { p.opened <- o; return nil }

func TestTheControllerEndpointOfTheOpenRequestIsHandedToTheProductAndTheDeclarationStatesWhetherItIsUsed(t *testing.T) {
	product := &recordingProduct{opened: make(chan Opened, 1)}
	binding := &Binding{Product: product, ControllerEndpoint: true}
	open := &remotev1.BindingHostMessage{Epoch: 2, Body: &remotev1.BindingHostMessage_Open{Open: &remotev1.BindingOpen{OpenId: "run/open", Delivery: 1,
		BootstrapServers: []string{"broker:9092"}, ControllerBootstrapServers: []string{"controller:9093"}}}}
	stream := newFakeStream(attached(false), open, finish())
	if err := binding.Serve(context.Background(), &fakeClient{stream: stream}, Run{ID: "run"}, NewJournal()); err != nil {
		t.Fatalf("serving: %v", err)
	}
	opened := <-product.opened
	if len(opened.ControllerServers) != 1 || opened.ControllerServers[0] != "controller:9093" || len(opened.BootstrapServers) != 1 || opened.BootstrapServers[0] != "broker:9092" {
		t.Fatalf("the product is handed the controller endpoint beside the bootstrap addresses: %+v", opened)
	}
	if !binding.Declaration("controller-client", "1.0.0").GetControllerEndpoint() || (&Binding{Product: product}).Declaration("c", "1").GetControllerEndpoint() {
		t.Fatalf("the declaration states whether the consumer uses the controller endpoint")
	}
}
