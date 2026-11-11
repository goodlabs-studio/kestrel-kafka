// Package requestmatch gives the kfake backend one definition of "a Kafka request": a
// request identity, the entities (topic-partitions) it addresses, and occurrence counting
// over it. Rule matching and the observation model both build on it, so neither invents its
// own idea of what a request is.
//
// Everything here runs inside the backend, in kfake's request loop. Rules are armed ahead of
// time and matched locally; nothing calls out of the process on the request path.
package requestmatch

// Scope is the population over which matching requests are counted. It mirrors the domain's
// OccurrenceScope; the mapping from the domain type lives in the adapter, so this package
// does not depend on it.
type Scope int

const (
	// ScopeCluster counts matching requests across the whole cluster.
	ScopeCluster Scope = iota
	// ScopeBroker counts matching requests separately per receiving broker.
	ScopeBroker
	// ScopeTopicPartition counts separately per topic-partition a request addresses. A
	// request addressing two partitions counts once for each, independently.
	ScopeTopicPartition
)

func (s Scope) String() string {
	switch s {
	case ScopeCluster:
		return "cluster"
	case ScopeBroker:
		return "broker"
	case ScopeTopicPartition:
		return "topic-partition"
	}
	return "unknown"
}

// Selector chooses which requests a rule counts: an API, optionally narrowed to a topic and
// a partition. The topic is a name: the backend resolves the topic IDs that recent Kafka
// request versions use, so a rule never sees them.
type Selector struct {
	API       int16  // Kafka API key
	Topic     string // "" matches any topic
	Partition *int32 // nil matches any partition; requires Topic
}

// Entity is one topic-partition a request addresses.
type Entity struct {
	Topic     string // resolved name, or "id:<hex>" if the topic ID is unknown
	Partition int32
}

// Request is one Kafka request as the backend saw it.
type Request struct {
	// ID identifies the request. IDs are assigned in the order requests reach the backend's
	// request loop, so the order is the same as the order requests are processed in.
	ID       string
	API      int16
	Version  int16
	Node     int32    // the broker that received it
	Entities []Entity // the topic-partitions it addresses; empty for APIs without a known shape
}

// clone returns a copy that shares no memory with r.
func (r Request) clone() Request {
	r.Entities = append([]Entity(nil), r.Entities...)
	return r
}

// Rule counts requests that match Selector within Scope and calls OnMatch exactly once per
// scope key when the count reaches Nth.
type Rule struct {
	ID       string
	Selector Selector
	Nth      int // 1-based
	Scope    Scope
	// OnMatch is called synchronously, in kfake's request loop, before the request is
	// processed. That is what lets an action be atomic with the request. It must be quick
	// and must not wait for another request.
	OnMatch func(Match)
}

// Match reports that a rule's count reached Nth.
type Match struct {
	RuleID string
	// Request is the request whose arrival made the count reach Nth.
	Request Request
	// ScopeKey names the counted population: "cluster", "broker-<node>", or
	// "<topic>-<partition>". A rule fires once per key.
	ScopeKey string
	// Count is the count at the match, always the rule's Nth.
	Count int
}
