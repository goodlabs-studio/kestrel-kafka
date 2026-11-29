// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
	// Group, if set, selects only requests that carry this consumer group id (OffsetCommit and the other
	// group requests). It is an exact match on the id, never a prefix.
	Group string
	// Broker, if set, selects only requests that the broker with this id received (a leader's Fetch and a follower's are two requests of
	// two brokers). Any API: it is a property of the connection a request arrived on, not of its content.
	Broker *int32
	// IncludePending also selects a request that was already pending when the rule was armed (a long-poll Fetch parked at the broker),
	// at the moment the broker completes it: before the request is answered, the rule counts it as one occurrence, as it would a request
	// that had just arrived. Without it a rule acts only on requests that arrive after it is armed (ADR-0005). Only an API the broker
	// can park (Fetch) has it.
	IncludePending bool
}

// Entity is one topic-partition a request addresses.
type Entity struct {
	// Topic is the resolved topic name. It is empty when the request named a topic ID the
	// cluster does not know; UnresolvedTopicID is then set instead. Exactly one is set, so a
	// consumer can tell a topic called "orders" from a topic whose ID is unknown.
	Topic             string
	UnresolvedTopicID string // the topic ID in hex, only when Topic is empty
	Partition         int32
}

// label names the entity's topic for a scope key: the name, or "id:<hex>" if unresolved.
func (e Entity) label() string {
	if e.Topic == "" {
		return "id:" + e.UnresolvedTopicID
	}
	return e.Topic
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
	// Topics are the topics a request of a topic-naming API (Metadata) asks about, by name; none for a request for every topic and
	// for any other API. A rule that selects a topic matches only a request that names it.
	Topics []string
	// Producer is the producer identity the request carried, nil for a kind that carries none or
	// whose identity cannot be read. Read from the wire, never inferred.
	Producer *ProducerIdentity
	// FetchSession and Group are the fetch session and consumer group identity the request
	// carried, nil for a request kind or version that carries none. Read from the wire.
	FetchSession *FetchSession
	Group        *GroupMember
	// Details are the typed details its API and version carry (ADR-0006, amendment of #56), nil for a request that has none.
	// Read from the wire, never defaulted.
	Details *Details
	// GroupID is the consumer group the request addresses, empty for a request that carries none. Unlike
	// Group it is present in every version of the request kind (OffsetCommit version 0 has no member).
	GroupID string
	// GroupIDs are all the consumer groups the request names, in wire order: one for a request of one group, several for a batched
	// OffsetFetch (version 8 and later) or a FindCoordinator that asks for several groups at once. A rule that selects a group matches
	// a request when the group is GroupID or is among GroupIDs (ADR-0015 amendment, "group scope of a batched request").
	GroupIDs []string
	// ProduceAcks is the acknowledgment mode the Produce request carried (-1 all in-sync replicas, 0 none, 1 leader),
	// nil for every other request. Decoded from the received request, never inferred from a client setting.
	ProduceAcks *int16
	// Bytes is the size of the request frame without its 4-byte length prefix, nil when the
	// transport could not attribute a frame to the request. It is read from the wire, not computed.
	Bytes *int
	// Connection is the opaque id of the connection the request arrived on, nil unless exactly one
	// connection held it (never for a request marked ResponseAttributionUnknown).
	Connection *string
	// ResponseAttributionUnknown is true when the transport could not tie any response or close on
	// the wire to this request (a backend that cannot identify a request may set it; the kfake backend never does since patch 3). Its
	// response is then neither recorded nor known to be missing.
	ResponseAttributionUnknown bool
}

// clone returns a copy that shares no memory with r.
func (r Request) clone() Request {
	r.Entities = append([]Entity(nil), r.Entities...)
	r.Topics = append([]string(nil), r.Topics...)
	r.GroupIDs = append([]string(nil), r.GroupIDs...)
	r.Producer = r.Producer.clone()
	r.Group = r.Group.clone()
	r.Details = r.Details.clone()
	if r.Connection != nil {
		c := *r.Connection
		r.Connection = &c
	}
	if r.ProduceAcks != nil {
		a := *r.ProduceAcks
		r.ProduceAcks = &a
	}
	if r.FetchSession != nil {
		s := *r.FetchSession
		r.FetchSession = &s
	}
	return r
}

// Rule counts requests that match Selector within Scope and calls OnMatch exactly once per
// scope key when the count reaches Nth.
type Rule struct {
	ID       string
	Selector Selector
	Nth      int // 1-based
	// Times is how many matching requests the rule fires for, from the Nth on: 0 and 1 are once, N > 1 the next N, and a negative
	// value every matching request until the rule is disarmed.
	Times int
	Scope Scope
	// OnMatch is called synchronously, in kfake's request loop, before the request is
	// processed. That is what lets an action be atomic with the request. It must be quick
	// and must not wait for another request.
	OnMatch func(Match)
	// OnArmed, if set, is called once while the rule is being installed, and before any request
	// can be counted against it: Arm holds the engine's lock, which request matching also
	// takes. That is what lets the observation model record RuleArmed before the rule's first
	// match, so a rule's events can never precede its RuleArmed. Returning an error aborts the
	// arming: the rule is not installed. It must be quick and must not call back into the engine.
	OnArmed func() error
}

// Match reports that a rule's count reached Nth.
type Match struct {
	RuleID string
	// Request is the request whose arrival made the count reach Nth.
	Request Request
	// ScopeKey names the counted population: "cluster", "broker-<node>", or
	// "<topic>-<partition>". A rule fires once per key.
	ScopeKey string
	// Count is the count at the match: the rule's Nth for its first firing, and later ones for a rule that repeats.
	Count int
}
