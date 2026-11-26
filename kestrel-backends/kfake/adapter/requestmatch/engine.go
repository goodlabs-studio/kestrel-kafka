package requestmatch

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Engine observes every request a cluster handles, gives it an identity, and counts
// occurrences for armed rules.
//
// Counting happens in kfake's request loop, which runs control functions one at a time. That
// single point is what makes counts deterministic under concurrent connections: the order
// the loop processes requests is the order they are counted, and a request is counted once
// however many entities it addresses.
type Engine struct {
	c *kfake.Cluster

	mu    sync.Mutex
	seq   uint64
	rules []*armed
	subs  []func(Request)

	sizer func() (int, bool) // the size of the frame being handled, set once before traffic
	// attribution says whether the request being handled could not be tied to a connection, set once
	// before traffic.
	attribution func() bool
	// connector says which connection the request being handled arrived on, when exactly one held it,
	// set once before traffic.
	connector func() (string, bool)
	// internal says whether the request being handled is one of the backend's own, set once before traffic.
	internal func() bool

	names sync.Map // topic id ([16]byte) -> name, learned from the requests that carried both
}

// SetRequestSizer sets how the size of the request frame being handled is learned. The transport
// owns frames, so the engine only asks, from inside the request loop. Call it before traffic.
func (e *Engine) SetRequestSizer(f func() (int, bool)) {
	e.mu.Lock()
	e.sizer = f
	e.mu.Unlock()
}

// SetAttributionProbe sets how the engine learns that the request being handled was tolerated as
// ambiguous by the transport. Call it before traffic.
func (e *Engine) SetAttributionProbe(f func() bool) {
	e.mu.Lock()
	e.attribution = f
	e.mu.Unlock()
}

// SetInternalProbe sets how the engine learns that the request being handled is one of the backend's own, which only
// the transport can know. Such a request is neither counted nor matched nor reported. Call it before traffic.
func (e *Engine) SetInternalProbe(f func() bool) {
	e.mu.Lock()
	e.internal = f
	e.mu.Unlock()
}

// SetConnectionProbe sets how the engine learns the connection the request being handled arrived on,
// which only the transport can know. ok is false when none is bound. Call it before traffic.
func (e *Engine) SetConnectionProbe(f func() (string, bool)) {
	e.mu.Lock()
	e.connector = f
	e.mu.Unlock()
}

// TopicName names a topic by an id a request carried, if one did and the cluster resolved it. It
// does not call into the cluster, so it is safe from any goroutine, and it answers only what the
// request loop already learned.
func (e *Engine) TopicName(id [16]byte) (string, bool) {
	v, ok := e.names.Load(id)
	if !ok {
		return "", false
	}
	return v.(string), true
}

type armed struct {
	rule     Rule
	counts   map[string]int
	disarmed bool
}

// Install attaches an engine to a cluster. Call it right after creating the cluster, before
// adding any other control and before any traffic.
//
// It registers a control per API key rather than the catch-all, because kfake runs
// key-specific controls first and skips the catch-all whenever one of them answers or holds a
// request. A control registered later could then hide a request from the engine. Registered
// first, the engine sees a request before any other control can act on it. The controls only
// observe: they never handle a request, so processing is unchanged.
func Install(c *kfake.Cluster) *Engine {
	e := &Engine{c: c}
	for key := int16(0); key <= maxAPIKey; key++ {
		if observable(key) {
			c.ControlKey(key, e.observe)
		}
	}
	return e
}

// maxAPIKey bounds the API keys the engine registers a control for.
const maxAPIKey = 255

// observable reports whether the engine observes requests of this API. Install registers a
// control for exactly the keys this accepts, and Arm refuses any other key, so the two cannot
// disagree: a rule is never armed for a request the engine will not see.
func observable(api int16) bool {
	return api >= 0 && api <= maxAPIKey && kmsg.RequestForKey(api) != nil
}

const (
	// MaxRuleIDBytes bounds a rule id. Ids appear in the event stream as structural fields that
	// are never truncated, so their size is bounded here, where they are created, and Arm
	// refuses a longer one.
	MaxRuleIDBytes = 256
	// MaxTopicBytes is Kafka's limit on a topic name. A rule cannot select a longer one, and a
	// request naming one is not addressing a topic that can exist, so it is not counted per
	// partition: the scope key it would produce would be unbounded.
	MaxTopicBytes = 249
)

// ErrUnmatchable is returned by Arm for a selector that could never match.
var ErrUnmatchable = errors.New("selector cannot match requests of this API")

// ErrInvalidRule is wrapped by every error Arm returns for a rule that is not valid as it is given (an
// id missing or too long, an occurrence that is not 1-based, a selector that cannot be satisfied). Nothing
// was armed.
var ErrInvalidRule = errors.New("invalid rule")

// ErrDuplicateRule is wrapped by the error Arm returns for a rule id that is already armed. Nothing changed,
// and the first rule stays armed.
var ErrDuplicateRule = errors.New("rule is already armed")

func invalidRule(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidRule, fmt.Sprintf(format, args...))
}

// Arm installs a rule. It returns only after the rule is active, so a request that arrives
// after Arm returns is counted. Requests that arrived earlier are not.
func (e *Engine) Arm(r Rule) error {
	switch {
	case r.ID == "":
		return invalidRule("rule needs an id")
	case len(r.ID) > MaxRuleIDBytes:
		return invalidRule("rule id is %d bytes, over the %d byte limit", len(r.ID), MaxRuleIDBytes)
	case len(r.Selector.Topic) > MaxTopicBytes:
		return invalidRule("topic is %d bytes, over Kafka's %d byte limit", len(r.Selector.Topic), MaxTopicBytes)
	case r.Nth < 1:
		return invalidRule("occurrence is 1-based: %d", r.Nth)
	case r.OnMatch == nil:
		return invalidRule("rule needs an OnMatch")
	case r.Scope < ScopeCluster || r.Scope > ScopeTopicPartition:
		return invalidRule("unknown scope %d", r.Scope)
	case r.Selector.Partition != nil && r.Selector.Topic == "":
		return invalidRule("a partition can only be selected together with a topic")
	case !observable(r.Selector.API):
		return fmt.Errorf("%w: API %d is not a Kafka request the engine observes", ErrUnmatchable, r.Selector.API)
	}
	if r.Selector.Group != "" && !hasGroup(r.Selector.API) {
		return fmt.Errorf("%w: API %d carries no consumer group, so it cannot be matched by group", ErrUnmatchable, r.Selector.API)
	}
	// Refuse, rather than silently never match, a selector that needs entities for an API
	// whose entities are not known: a rule that cannot fire must not look armed.
	// A Metadata request names topics but no partitions: a topic can be selected (the request names it), a partition cannot, and a
	// request is never counted per entity.
	needsEntities := (r.Selector.Topic != "" && !namesTopics(r.Selector.API)) || r.Selector.Partition != nil || r.Scope == ScopeTopicPartition
	if needsEntities && !hasEntities(r.Selector.API) {
		return fmt.Errorf("%w: API %d has no known topic-partitions, so it cannot be matched by topic or counted per partition", ErrUnmatchable, r.Selector.API)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, a := range e.rules {
		if a.rule.ID == r.ID && !a.disarmed {
			return fmt.Errorf("rule %q: %w", r.ID, ErrDuplicateRule)
		}
	}
	if r.OnArmed != nil {
		// Under the lock on purpose: no request can be counted against the rule until its
		// arming has been recorded (see Rule.OnArmed).
		if err := r.OnArmed(); err != nil {
			return fmt.Errorf("arming rule %q: %w", r.ID, err)
		}
	}
	e.rules = append(e.rules, &armed{rule: r, counts: make(map[string]int)})
	return nil
}

// IsArmed reports whether a rule with this id is armed.
func (e *Engine) IsArmed(id string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, a := range e.rules {
		if a.rule.ID == id && !a.disarmed {
			return true
		}
	}
	return false
}

// Disarm stops a rule from counting or matching. Requests it already matched are unaffected. It reports
// whether the engine held the rule: false means no rule with this id was armed (never armed, or already
// disarmed), which a caller that cares says out loud instead of treating as a success.
func (e *Engine) Disarm(id string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	held := false
	// The rule is dropped, not just marked: a session that arms and disarms for its whole life must
	// not keep every rule it ever held (and its counts), nor match each request against them.
	kept := e.rules[:0]
	for _, a := range e.rules {
		if a.rule.ID == id {
			a.disarmed = true
			held = true
			continue
		}
		kept = append(kept, a)
	}
	for i := len(kept); i < len(e.rules); i++ {
		e.rules[i] = nil
	}
	e.rules = kept
	return held
}

// Subscribe registers fn to be called, in the request loop, for every observed request,
// before rules are matched against it. This is how the observation model shares the
// engine's request identity instead of defining its own. fn must be quick and must not wait
// for another request.
func (e *Engine) Subscribe(fn func(Request)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.subs = append(e.subs, fn)
}

// observe is the control function. It never handles a request.
func (e *Engine) observe(r kmsg.Request) (kmsg.Response, error, bool) { //nolint:revive,staticcheck // kfake control signature
	e.c.KeepControl()

	// A request of the backend's own is not the system under test's: it is not counted, matched or recorded.
	e.mu.Lock()
	internal := e.internal
	e.mu.Unlock()
	if internal != nil && internal() {
		return nil, nil, false
	}

	// Resolving entities calls into the cluster, so it happens outside the engine's lock.
	entities, _ := entitiesOf(e.c, r, func(id [16]byte, name string) { e.names.Store(id, name) })
	topics := topicsNamedBy(e.c, r)
	producer := identityOf(e.c, r)
	fetchSession := fetchSessionOf(r)
	group := groupMemberOf(r)
	details := detailsOf(e.c, r)
	groupID, _ := groupIDOf(r)
	groupIDs := groupIDsOf(r)
	node := e.c.CurrentNode()
	var bytes *int
	e.mu.Lock()
	sizer := e.sizer
	probe := e.attribution
	connector := e.connector
	e.mu.Unlock()
	unattributed := probe != nil && probe()
	var connection *string
	if connector != nil && !unattributed {
		if id, ok := connector(); ok {
			connection = &id
		}
	}
	if sizer != nil {
		if n, ok := sizer(); ok {
			bytes = &n
		}
	}

	e.mu.Lock()
	e.seq++
	req := Request{
		ID:           fmt.Sprintf("req-%d", e.seq),
		API:          r.Key(),
		Version:      r.GetVersion(),
		Node:         node,
		Entities:     entities,
		Topics:       topics,
		Producer:     producer,
		FetchSession: fetchSession,
		Group:        group,
		Details:      details,
		GroupID:      groupID,
		GroupIDs:     groupIDs,
		Bytes:        bytes,
		Connection:   connection,

		ResponseAttributionUnknown: unattributed,
	}
	subs := append([]func(Request){}, e.subs...)
	var matches []fire
	for _, a := range e.rules {
		if a.disarmed || a.rule.Selector.API != req.API {
			continue
		}
		for _, key := range a.keysFor(req) {
			a.counts[key]++
			if a.firesAt(a.counts[key]) {
				matches = append(matches, fire{a.rule.OnMatch, Match{
					RuleID: a.rule.ID, Request: req, ScopeKey: key, Count: a.counts[key],
				}})
			}
		}
	}
	e.mu.Unlock()

	// Callbacks run without the lock so they may arm or disarm rules.
	// Each callback gets its own copy of the request. Entities is a slice, so a plain struct
	// copy would share its backing array, and a subscriber that changed it could make a later
	// match report a different request than the one the rule matched.
	for _, fn := range subs {
		fn(req.clone())
	}
	for _, f := range matches {
		f.m.Request = f.m.Request.clone()
		f.fn(f.m)
	}
	return nil, nil, false
}

// firesAt says whether the rule fires for the count-th matching request of one key.
func (a *armed) firesAt(count int) bool {
	if count < a.rule.Nth {
		return false
	}
	switch {
	case a.rule.Times < 0:
		return true
	case a.rule.Times <= 1:
		return count == a.rule.Nth
	}
	return count < a.rule.Nth+a.rule.Times
}

type fire struct {
	fn func(Match)
	m  Match
}

// keysFor returns the scope keys whose count this request increments: at most one for
// cluster and broker scope however many entities the request addresses, and one per matching
// topic-partition for topic-partition scope.
func (a *armed) keysFor(req Request) []string {
	sel := a.rule.Selector
	if sel.Group != "" && req.GroupID != sel.Group && !slices.Contains(req.GroupIDs, sel.Group) {
		return nil
	}
	if sel.Broker != nil && req.Node != *sel.Broker {
		return nil
	}
	if sel.Topic != "" && namesTopics(req.API) {
		// The request must name the topic: a Metadata request for every topic names none, and a rule that selects a topic is not
		// matched by it (what is selected is the request, and it asked for no topic in particular).
		named := false
		for _, t := range req.Topics {
			if t == sel.Topic {
				named = true
				break
			}
		}
		if !named {
			return nil
		}
	}
	matching := req.Entities[:0:0]
	for _, en := range req.Entities {
		if sel.Topic != "" && en.Topic != sel.Topic {
			continue
		}
		if sel.Partition != nil && en.Partition != *sel.Partition {
			continue
		}
		matching = append(matching, en)
	}
	// A selector constrained by topic or partition needs at least one matching entity. An
	// unconstrained selector matches the request by API alone.
	constrained := (sel.Topic != "" && !namesTopics(req.API)) || sel.Partition != nil
	if constrained && len(matching) == 0 {
		return nil
	}

	switch a.rule.Scope {
	case ScopeCluster:
		return []string{"cluster"}
	case ScopeBroker:
		return []string{fmt.Sprintf("broker-%d", req.Node)}
	default: // ScopeTopicPartition; Arm guarantees the API has entities
		seen := make(map[Entity]bool, len(matching))
		keys := make([]string, 0, len(matching))
		for _, en := range matching {
			if seen[en] || len(en.Topic) > MaxTopicBytes {
				continue
			}
			seen[en] = true
			keys = append(keys, fmt.Sprintf("%s-%d", en.label(), en.Partition))
		}
		return keys
	}
}
