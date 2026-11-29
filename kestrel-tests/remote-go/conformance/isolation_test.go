// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// G4 item 8, row C73: two consumers of one host are isolated. The scenario below is written once against the
// small isoConsumer interface and runs against (a) two independent clients of a real host, over real connections, with the
// real kfake sidecar and an unmodified Kafka client, and (b) in-process doubles, one correct and several that deliberately
// share one kind of state across sessions: the same assertions must stay silent on the first two and speak on every flaw,
// or they would prove nothing (TestTheIsolationScenarioBitesADoubleThatSharesStateAcrossSessions).
//
// Two roles, one rule id and the same idempotency keys in both sessions:
//
//	holder   arms r1 as a request hold on the first Produce of t-0 (key a1), is held, releases it (key x1), disarms (key d1), finishes (key f)
//	errorer  arms r1 as an error answer on the first Produce of t-0 (key a1), is answered with it, tries to release r1 (key x1),
//	         disarms (key d1), finishes (key f)
//
// What each ends up with is different at every point, so state that leaks from one into the other shows.

// isoConsumer is one consumer of a host, as the scenario drives it. Every method reports failure as an error, so the
// scenario can run on goroutines and collect violations instead of failing a test from another goroutine.
type isoConsumer interface {
	Open(createKey string) error
	Arm(key string) error
	Produce() error
	AwaitFired() error
	Status() (state string, hits, applied uint32, err error)
	Armed() ([]string, error)
	LogEnd() (int64, error)
	// Release returns the typed kind of a refusal ("" when it succeeded).
	Release(key string) (refusal string, err error)
	// Resolved asks whether the hold resolved within the wait.
	Resolved(wait time.Duration) (bool, error)
	Disarm(key string) error
	// Answered says whether the workload's Produce has been answered, and with what.
	Answered() (answered bool, produceErr error)
	AwaitAnswered() (produceErr error, err error)
	LiveRuleEvents() ([]string, error)
	Finish(key string) ([]string, error)
}

type isoSnapshot struct {
	armed          []string
	state          string
	hits, applied  uint32
	logEnd         int64
	liveRuleEvents []string
}

type violations struct {
	mu   sync.Mutex
	list []string
}

func (v *violations) addf(format string, args ...any) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.list = append(v.list, fmt.Sprintf(format, args...))
}

func (v *violations) err(who, step string, err error) bool {
	if err != nil {
		v.addf("%s: %s failed: %v", who, step, err)
		return true
	}
	return false
}

// inParallel runs both consumers' step at once and waits for both: a barrier, so no step of the next phase starts before
// both finished this one. No sleep decides anything.
func inParallel(holder, errorer isoConsumer, step func(who string, c isoConsumer)) {
	var wg sync.WaitGroup
	wg.Add(2)
	start := make(chan struct{})
	go func() { defer wg.Done(); <-start; step("holder", holder) }()
	go func() { defer wg.Done(); <-start; step("errorer", errorer) }()
	close(start) // the latch: both begin together
	wg.Wait()
}

func snapshotOf(v *violations, who string, c isoConsumer) isoSnapshot {
	var s isoSnapshot
	var err error
	if s.state, s.hits, s.applied, err = c.Status(); v.err(who, "reading the rule", err) {
		return s
	}
	if s.armed, err = c.Armed(); v.err(who, "listing the armed rules", err) {
		return s
	}
	if s.logEnd, err = c.LogEnd(); v.err(who, "reading the witness", err) {
		return s
	}
	s.liveRuleEvents, err = c.LiveRuleEvents()
	v.err(who, "reading the live events", err)
	return s
}

func hasKind(events []string, prefix string) bool {
	for _, e := range events {
		if strings.HasPrefix(e, prefix) {
			return true
		}
	}
	return false
}

// isolationViolations runs the scenario and returns every way the two consumers were not isolated (empty: isolated).
func isolationViolations(holder, errorer isoConsumer) []string {
	v := &violations{}

	// Phase 1: both open a cluster (their own creation keys: a creation key is the principal's) and arm r1 under the same key a1.
	inParallel(holder, errorer, func(who string, c isoConsumer) {
		if v.err(who, "opening", c.Open("open-"+who)) {
			return
		}
		v.err(who, "arming r1 under key a1", c.Arm("a1"))
	})
	// Phase 2: both workloads produce; both rules fire.
	inParallel(holder, errorer, func(who string, c isoConsumer) {
		if v.err(who, "starting the produce", c.Produce()) {
			return
		}
		v.err(who, "waiting for r1 to fire", c.AwaitFired())
	})
	if len(v.list) > 0 {
		return v.list
	}

	produceErr, err := errorer.AwaitAnswered()
	if v.err("errorer", "waiting for its answer", err) {
		return v.list
	}
	if produceErr == nil {
		v.addf("errorer: its Produce must be answered with its error")
	}
	if answered, _ := holder.Answered(); answered {
		v.addf("holder: its held Produce was answered")
	}

	// Phase 3: each sees exactly its own rule, hits, applications, witness and live events.
	hold := snapshotOf(v, "holder", holder)
	fail := snapshotOf(v, "errorer", errorer)
	for who, s := range map[string]isoSnapshot{"holder": hold, "errorer": fail} {
		if !reflect.DeepEqual(s.armed, []string{"r1"}) {
			v.addf("%s: armed rules %v, want [r1]", who, s.armed)
		}
		if s.hits != 1 || s.applied != 1 {
			v.addf("%s: r1 has %d hits and %d applications, want 1 and 1 (another session's traffic leaked in or out)", who, s.hits, s.applied)
		}
		if s.logEnd != 0 {
			v.addf("%s: the witness reads end offset %d, nothing was applied in this session yet", who, s.logEnd)
		}
	}
	if len(hold.liveRuleEvents) != 3 || hold.liveRuleEvents[0] != "rule-armed:r1" || hold.liveRuleEvents[1] != "rule-matched:r1" ||
		hold.liveRuleEvents[2] != "fault-applied:r1:hold-request" {
		v.addf("holder: live events %v, want its own arm, match and hold only", hold.liveRuleEvents)
	}
	if len(fail.liveRuleEvents) != 3 || fail.liveRuleEvents[0] != "rule-armed:r1" || fail.liveRuleEvents[1] != "rule-matched:r1" ||
		!strings.HasPrefix(fail.liveRuleEvents[2], "fault-applied:r1:") || strings.Contains(fail.liveRuleEvents[2], "hold") {
		v.addf("errorer: live events %v, want its own arm, match and error answer only", fail.liveRuleEvents)
	}

	// Phase 3b: the errorer releases r1 under the holder's key x1. Its r1 holds nothing and is no hold rule: refused, and the
	// holder's hold, which has the same rule id, must be untouched.
	refusal, err := errorer.Release("x1")
	if !v.err("errorer", "releasing", err) && refusal != "invalid-argument" {
		v.addf("errorer: releasing a rule that is no hold was %q, want invalid-argument", refusal)
	}
	if resolved, err := holder.Resolved(300 * time.Millisecond); !v.err("holder", "waiting for its resolution", err) && resolved {
		v.addf("holder: its hold was resolved by the other session's release")
	}
	if answered, _ := holder.Answered(); answered {
		v.addf("holder: its held Produce was answered by the other session's release")
	}

	// Phase 4: the errorer disarms its r1 (key d1); the holder's r1 stays armed and unchanged.
	if !v.err("errorer", "disarming", errorer.Disarm("d1")) {
		if armed, err := errorer.Armed(); !v.err("errorer", "listing", err) && len(armed) != 0 {
			v.addf("errorer: armed rules %v after its disarm", armed)
		}
		if state, _, _, err := errorer.Status(); !v.err("errorer", "reading its disarmed rule", err) && state != "DISARMED" {
			v.addf("errorer: its disarmed rule reads %s", state)
		}
	}
	if after := snapshotOf(v, "holder", holder); !reflect.DeepEqual(after, hold) {
		v.addf("holder: changed when the other session disarmed its r1: %+v -> %+v", hold, after)
	}

	// Phase 5: the holder releases its hold under the key x1, the key the errorer used for its refused release.
	if refusal, err := holder.Release("x1"); !v.err("holder", "releasing", err) && refusal != "" {
		v.addf("holder: its release under the key x1 was refused %q (the same key in another session must not conflict)", refusal)
	}
	if produceErr, err := holder.AwaitAnswered(); !v.err("holder", "waiting for its answer", err) && produceErr != nil {
		v.addf("holder: its released Produce failed: %v", produceErr)
	}
	if resolved, err := holder.Resolved(20 * time.Second); !v.err("holder", "waiting for its resolution", err) && !resolved {
		v.addf("holder: its release did not resolve the hold")
	}
	if end, err := holder.LogEnd(); !v.err("holder", "reading the witness", err) && end != 1 {
		v.addf("holder: the witness reads end offset %d after its release, want 1 (its own record, once)", end)
	}
	// The errorer's witness and counts did not move with the holder's record.
	if end, err := errorer.LogEnd(); !v.err("errorer", "reading the witness", err) && end != 0 {
		v.addf("errorer: the witness reads end offset %d after the other session's record was applied, want 0", end)
	}
	if state, hits, applied, err := errorer.Status(); !v.err("errorer", "reading its rule", err) && (state != "DISARMED" || hits != 1 || applied != 1) {
		v.addf("errorer: its rule reads %s with %d hits and %d applications, want DISARMED, 1 and 1", state, hits, applied)
	}

	// Phase 6: the errorer finishes (its cluster is closed) while the holder disarms (the same key d1) and keeps working.
	var errorerEvents []string
	inParallel(holder, errorer, func(who string, c isoConsumer) {
		if who == "errorer" {
			events, err := c.Finish("f")
			v.err(who, "finishing", err)
			errorerEvents = events
			return
		}
		if armed, err := c.Armed(); !v.err(who, "listing", err) && !reflect.DeepEqual(armed, []string{"r1"}) {
			v.addf("holder: armed rules %v while the other session finishes, want [r1]", armed)
		}
		v.err(who, "disarming under the key d1", c.Disarm("d1"))
	})

	// Phase 7: the holder, whose neighbour is gone, still finishes (under the same key f); each finished trace is its own.
	holderEvents, err := holder.Finish("f")
	v.err("holder", "finishing", err)
	if hasKind(holderEvents, "fault-applied:r1:return-error") || strings.Contains(strings.Join(errorerEvents, ","), "request-hold-resolved") ||
		strings.Contains(strings.Join(errorerEvents, ","), "hold-request") {
		v.addf("a finished trace holds the other session's events: holder %v, errorer %v", holderEvents, errorerEvents)
	}
	want := []string{"rule-armed:r1", "rule-matched:r1", "fault-applied:r1:hold-request", "request-hold-resolved:r1:HOLD_STATE_RELEASED"}
	if !reflect.DeepEqual(holderEvents, want) {
		v.addf("holder: finished trace %v, want %v", holderEvents, want)
	}
	if len(errorerEvents) != 3 || errorerEvents[0] != "rule-armed:r1" || errorerEvents[1] != "rule-matched:r1" ||
		!strings.HasPrefix(errorerEvents[2], "fault-applied:r1:") {
		v.addf("errorer: finished trace %v, want its own arm, match and error answer only", errorerEvents)
	}
	return v.list
}

// ---- the real consumers ------------------------------------------------------------------------------------------------

type remoteConsumer struct {
	role string // "holder" or "errorer"
	f    *fixture
	id   string
	bs   string

	done chan error // the workload's produce

	mu    sync.Mutex
	live  []string
	fired chan struct{} // closed when the live stream saw r1's fault applied
	once  sync.Once
}

// ruleEvent describes an event of a rule, and ok=false for the others (requests, responses, connections).
func ruleEvent(e *remotev1.ObservedEvent) (string, bool) {
	switch {
	case e.GetRuleArmed() != nil:
		return "rule-armed:" + e.GetRuleArmed().GetRuleId(), true
	case e.GetRuleMatched() != nil:
		return "rule-matched:" + e.GetRuleMatched().GetRuleId(), true
	case e.GetFaultApplied() != nil:
		return "fault-applied:" + e.GetFaultApplied().GetRuleId() + ":" + e.GetFaultApplied().GetActionKind(), true
	case e.GetRequestHoldResolved() != nil:
		return "request-hold-resolved:" + e.GetRequestHoldResolved().GetRuleId() + ":" + e.GetRequestHoldResolved().GetState().String(), true
	case e.GetResponseWithheld() != nil, e.GetResponseReleased() != nil:
		return e.GetType(), true
	}
	return "", false
}

// newRemoteConsumer is a consumer of the host with a connection and a session secret of its own.
func newRemoteConsumer(t *testing.T, h *host, role string) *remoteConsumer {
	t.Helper()
	conn, err := grpc.NewClient(h.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	own := &host{t: t, address: h.address, instance: h.instance, principalSecret: h.principalSecret, conn: conn}
	f := &fixture{h: own, sess: secret()}
	f.clients.sessions = remotev1.NewSessionsClient(conn)
	f.clients.ops = remotev1.NewOperationsClient(conn)
	f.clients.events = remotev1.NewEventsClient(conn)
	f.clients.host = remotev1.NewHostClient(conn)
	f.clients.state = remotev1.NewStateClient(conn)
	return &remoteConsumer{role: role, f: f, fired: make(chan struct{}), done: make(chan error, 1)}
}

func (c *remoteConsumer) Open(key string) error {
	op, err := c.f.clients.sessions.CreateSession(c.f.h.principal(), createRequest(key, c.f.sess))
	if err != nil {
		return err
	}
	opened := op.GetCreateSession().GetOpened()
	if op.GetState() != remotev1.OperationState_SUCCEEDED || opened == nil {
		return fmt.Errorf("the cluster did not open: %v", op)
	}
	c.id, c.bs = opened.GetSessionId(), opened.GetBootstrapServers()[0]
	ctx, cancel := context.WithCancel(as(c.f.sess))
	stream, err := c.f.clients.events.Subscribe(ctx, &remotev1.SubscribeRequest{SessionId: c.id, FromStart: true})
	if err != nil {
		cancel()
		return err
	}
	go func() {
		defer cancel()
		for {
			m, err := stream.Recv()
			if err != nil {
				return
			}
			if s, ok := ruleEvent(m.GetEvent()); ok {
				c.mu.Lock()
				c.live = append(c.live, s)
				c.mu.Unlock()
				if m.GetEvent().GetFaultApplied() != nil {
					c.once.Do(func() { close(c.fired) })
				}
			}
		}
	}()
	return nil
}

func (c *remoteConsumer) Arm(key string) error {
	rule := holdsRequest("r1")
	if c.role == "errorer" {
		rule = returnsError("r1")
	}
	op, err := c.f.armRaw(c.id, key, rule)
	if err != nil {
		return err
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetArmFault().GetRuleId() != "r1" {
		return fmt.Errorf("the arm did not succeed: %v", op)
	}
	return nil
}

func (c *remoteConsumer) Produce() error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.bs), kgo.DefaultProduceTopic("t"))
	if err != nil {
		return err
	}
	go func() {
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		c.done <- cl.ProduceSync(ctx, &kgo.Record{Value: []byte(c.role)}).FirstErr()
	}()
	return nil
}

func (c *remoteConsumer) AwaitFired() error {
	w, err := c.f.waitRaw(c.id, "r1", waitFired, 20000)
	if err != nil {
		return err
	}
	if w.GetFired() == nil {
		return fmt.Errorf("r1 did not fire: %v", w)
	}
	return nil
}

func (c *remoteConsumer) Status() (string, uint32, uint32, error) {
	s, err := c.f.faultsClient().GetFault(as(c.f.sess), &remotev1.GetFaultRequest{SessionId: c.id, RuleId: "r1"})
	if err != nil {
		return "", 0, 0, err
	}
	return strings.TrimPrefix(s.GetState().String(), "FAULT_STATE_"), s.GetHits(), s.GetApplied(), nil
}

func (c *remoteConsumer) Armed() ([]string, error) {
	l, err := c.f.faultsClient().ListFaults(as(c.f.sess), &remotev1.ListFaultsRequest{SessionId: c.id})
	if err != nil {
		return nil, err
	}
	return l.GetArmedRuleIds(), nil
}

func (c *remoteConsumer) LogEnd() (int64, error) {
	w, err := c.f.readState(c.id, offsetsQuery(ref("t", 0)), atLeast)
	if err != nil {
		return 0, err
	}
	entries := w.GetPresent().GetPartitionOffsets().GetOffsets()
	if len(entries) != 1 {
		return 0, fmt.Errorf("the witness names one partition: %v", entries)
	}
	return entries[0].GetHighWatermark(), nil
}

func (c *remoteConsumer) Release(key string) (string, error) {
	_, err := c.f.releaseRaw(c.id, key, "r1")
	if err == nil {
		return "", nil
	}
	if kind, ok := errorKind(err); ok {
		return strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(kind.String(), "ERROR_KIND_"), "_", "-")), nil
	}
	return "", err
}

func (c *remoteConsumer) Resolved(wait time.Duration) (bool, error) {
	w, err := c.f.waitRaw(c.id, "r1", waitResolved, uint32(wait/time.Millisecond))
	if err != nil {
		return false, err
	}
	return w.GetFired() != nil, nil
}

func (c *remoteConsumer) Disarm(key string) error {
	op, err := c.f.disarmRaw(c.id, key, "r1")
	if err != nil {
		return err
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED {
		return fmt.Errorf("the disarm did not succeed: %v", op)
	}
	return nil
}

func (c *remoteConsumer) Answered() (bool, error) {
	select {
	case err := <-c.done:
		c.done <- err
		return true, err
	default:
		return false, nil
	}
}

func (c *remoteConsumer) AwaitAnswered() (error, error) {
	select {
	case err := <-c.done:
		c.done <- err
		return err, nil
	case <-time.After(60 * time.Second):
		return nil, fmt.Errorf("the workload's Produce was not answered within 60s")
	}
}

func (c *remoteConsumer) LiveRuleEvents() ([]string, error) {
	select {
	case <-c.fired:
	case <-time.After(20 * time.Second):
		return nil, fmt.Errorf("the live stream did not show r1 applied within 20s")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.live...), nil
}

func (c *remoteConsumer) Finish(key string) ([]string, error) {
	op, err := c.f.clients.sessions.FinishSession(as(c.f.sess), &remotev1.FinishSessionRequest{SessionId: c.id, IdempotencyKey: key})
	if err != nil {
		return nil, err
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetFinishSession().GetComplete() == nil {
		return nil, fmt.Errorf("the finish did not return a complete trace: %v", op)
	}
	var events []string
	for _, e := range op.GetFinishSession().GetComplete().GetEvents() {
		if s, ok := ruleEvent(e); ok {
			events = append(events, s)
		}
	}
	return events, nil
}

func TestC73_twoIndependentConsumersOfOneHostWithTheSameRuleIdsAndKeysNeverSeeEachOthersRulesHoldsCountsEventsWitnessesOrResults(t *testing.T) {
	h := startHost(t)
	holder := newRemoteConsumer(t, h, "holder")
	errorer := newRemoteConsumer(t, h, "errorer")

	if got := isolationViolations(holder, errorer); len(got) > 0 {
		t.Fatalf("the consumers were not isolated:\n  %s", strings.Join(got, "\n  "))
	}
}

// ---- the doubles the scenario must tell apart ---------------------------------------------------------------------------

// flaws says which kind of state a double shares across its sessions (none: a correct double).
type flaws struct{ rules, keys, events, witness, lifecycle bool }

type memWorld struct {
	mu sync.Mutex
	fl flaws
	g  *memSession // the state a flawed double shares
}

type memSession struct {
	rule       string // "", "hold" or "error"
	armed      bool
	disarmed   bool
	hits, appl uint32
	held       bool
	resolved   bool
	keys       map[string]string
	events     []string
	logEnd     int64
	closed     bool
	answer     chan error
}

type memConsumer struct {
	w     *memWorld
	role  string
	local *memSession
}

func newMemWorld(fl flaws) *memWorld { return &memWorld{fl: fl, g: newMemSession()} }

func newMemSession() *memSession {
	return &memSession{keys: map[string]string{}, answer: make(chan error, 1)}
}

func (w *memWorld) consumer(role string) *memConsumer {
	return &memConsumer{w: w, role: role, local: newMemSession()}
}

// views: which session's state a kind of operation touches.
func (c *memConsumer) rules() *memSession {
	if c.w.fl.rules {
		return c.w.g
	}
	return c.local
}
func (c *memConsumer) keys() *memSession {
	if c.w.fl.keys {
		return c.w.g
	}
	return c.local
}
func (c *memConsumer) log() *memSession {
	if c.w.fl.events {
		return c.w.g
	}
	return c.local
}
func (c *memConsumer) data() *memSession {
	if c.w.fl.witness {
		return c.w.g
	}
	return c.local
}
func (c *memConsumer) life() *memSession {
	if c.w.fl.lifecycle {
		return c.w.g
	}
	return c.local
}

func (c *memConsumer) ended() error {
	if c.life().closed {
		return fmt.Errorf("session-ended")
	}
	return nil
}

func (c *memConsumer) Open(string) error { return nil }

func (c *memConsumer) Arm(key string) error {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return err
	}
	request := "arm r1 " + c.role
	if prior, ok := c.keys().keys[key]; ok && prior != request {
		return fmt.Errorf("key-reused-with-different-request")
	}
	c.keys().keys[key] = request
	r := c.rules()
	if r.armed {
		return fmt.Errorf("already-exists")
	}
	r.armed, r.disarmed, r.rule = true, false, map[string]string{"holder": "hold", "errorer": "error"}[c.role]
	c.log().events = append(c.log().events, "rule-armed:r1")
	return nil
}

func (c *memConsumer) Produce() error {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	r := c.rules()
	if !r.armed {
		c.data().logEnd++
		c.local.answer <- nil
		return nil
	}
	r.hits++
	r.appl++
	c.log().events = append(c.log().events, "rule-matched:r1")
	switch r.rule {
	case "hold":
		r.held = true
		c.log().events = append(c.log().events, "fault-applied:r1:hold-request")
	default:
		c.log().events = append(c.log().events, "fault-applied:r1:return-error")
		c.local.answer <- fmt.Errorf("MESSAGE_TOO_LARGE")
	}
	return nil
}

func (c *memConsumer) AwaitFired() error { return nil }

func (c *memConsumer) Status() (string, uint32, uint32, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return "", 0, 0, err
	}
	r := c.rules()
	state := "ARMED"
	if r.disarmed {
		state = "DISARMED"
	}
	return state, r.hits, r.appl, nil
}

func (c *memConsumer) Armed() ([]string, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return nil, err
	}
	if c.rules().armed {
		return []string{"r1"}, nil
	}
	return nil, nil
}

func (c *memConsumer) LogEnd() (int64, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return 0, err
	}
	return c.data().logEnd, nil
}

func (c *memConsumer) Release(key string) (string, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return "", err
	}
	request := "release r1"
	if prior, ok := c.keys().keys[key]; ok && prior != request {
		return "key-reused-with-different-request", nil
	}
	c.keys().keys[key] = request
	r := c.rules()
	if r.rule != "hold" {
		return "invalid-argument", nil
	}
	if r.held {
		r.held, r.resolved = false, true
		c.log().events = append(c.log().events, "request-hold-resolved:r1:HOLD_STATE_RELEASED")
		c.data().logEnd++
		c.local.answer <- nil
	}
	return "", nil
}

func (c *memConsumer) Resolved(time.Duration) (bool, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	return c.rules().resolved, c.ended()
}

func (c *memConsumer) Disarm(key string) error {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return err
	}
	request := "disarm r1"
	if prior, ok := c.keys().keys[key]; ok && prior != request {
		return fmt.Errorf("key-reused-with-different-request")
	}
	c.keys().keys[key] = request
	r := c.rules()
	r.armed, r.disarmed = false, true
	return nil
}

func (c *memConsumer) Answered() (bool, error) {
	select {
	case err := <-c.local.answer:
		c.local.answer <- err
		return true, err
	default:
		return false, nil
	}
}

func (c *memConsumer) AwaitAnswered() (error, error) {
	select {
	case err := <-c.local.answer:
		c.local.answer <- err
		return err, nil
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("never answered")
	}
}

func (c *memConsumer) LiveRuleEvents() ([]string, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	var out []string
	for _, e := range c.log().events {
		out = append(out, e)
		if strings.HasPrefix(e, "fault-applied:") {
			break
		}
	}
	return out, c.ended()
}

func (c *memConsumer) Finish(key string) ([]string, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if err := c.ended(); err != nil {
		return nil, err
	}
	c.life().closed = true
	return append([]string(nil), c.log().events...), nil
}

func TestTheIsolationScenarioBitesADoubleThatSharesStateAcrossSessions(t *testing.T) {
	// The assertion is only worth anything if it speaks when state is shared: a correct in-process double passes it, and a
	// double that shares exactly one kind of state across its sessions (the ledger of rules and counts, the keys, the event
	// log, the witnessed data, the lifecycle) is caught each time.
	correct := newMemWorld(flaws{})
	if got := isolationViolations(correct.consumer("holder"), correct.consumer("errorer")); len(got) > 0 {
		t.Fatalf("a correct double was reported as not isolated: %v", got)
	}
	for name, fl := range map[string]flaws{
		"rules and hit counts shared": {rules: true},
		"idempotency keys shared":     {keys: true},
		"events shared":               {events: true},
		"witnessed data shared":       {witness: true},
		"lifecycle shared":            {lifecycle: true},
	} {
		world := newMemWorld(fl)
		if got := isolationViolations(world.consumer("holder"), world.consumer("errorer")); len(got) == 0 {
			t.Errorf("%s: the scenario did not notice that sessions share state", name)
		}
	}
}
