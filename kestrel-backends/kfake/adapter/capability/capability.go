// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package capability is the one place the kfake backend decides what it advertises, and what a
// fault rule needs. It mirrors the Java side's capability vocabulary (ADR-0004, ADR-0006): ids
// are exact strings, qualified by phase, Kafka API, action and error, built from numeric Kafka
// ids, and a backend advertises an id only when a contract test proves it.
//
// It imports neither kfake nor the generated protocol, so the vocabulary can be tested alone.
package capability

import (
	"fmt"
	"sort"
	"strings"
)

const (
	FaultArming     = "fault.arming"
	ClusterMutation = "cluster.mutation"
	MoveLeader      = "cluster.mutation.move-leader"

	// Topic administration (#84). Expanding the partitions of a topic is deliberately not here: kfake has no
	// way to do it that stays out of the request path (see ExpandPartitions).
	CreateTopic      = "cluster.mutation.create-topic"
	DeleteTopic      = "cluster.mutation.delete-topic"
	ExpandPartitions = "cluster.mutation.expand-partitions"
	TopicConfig      = "cluster.topic.config"
	// TopicMaxMessageBytes says max.message.bytes of a topic is enforced for an acknowledged Produce (the broker refuses an
	// oversized batch with MESSAGE_TOO_LARGE), not merely stored.
	TopicMaxMessageBytes = "cluster.topic.config.max-message-bytes"

	// Broker lifecycle (#85). Only what kfake models: a broker joins or leaves for good. A broker that is
	// restarted with its state has no capability here because kfake cannot do it (an unavailable broker is SetBrokerAvailability).
	AddBroker = "cluster.mutation.add-broker"

	// AddBrokerNewEndpoint is an add whose broker listens on a port chosen afresh instead of the one its id maps to: a broker re-homed.
	AddBrokerNewEndpoint = "cluster.mutation.add-broker.new-endpoint"

	// SetBrokerAvailability makes a member broker unavailable (its admitted connections are closed in order, new ones
	// are refused) or restores it; SetBrokerAvailabilityCrashed is the abrupt form that resets them. The wrapper over the
	// listener does it, so membership, endpoint, logs and Metadata are untouched; a restart that keeps state is not this.
	SetBrokerAvailability        = "cluster.mutation.set-broker-availability"
	SetBrokerAvailabilityCrashed = "cluster.mutation.set-broker-availability.crashed"

	// CloseBrokerConnections closes, in order, the connections a member broker had admitted and leaves it available and a member:
	// the wrapper over the listener does it, so a connection dialled right after is served and nothing else changes.
	CloseBrokerConnections = "cluster.mutation.close-broker-connections"

	// SetApiVersionCeiling lowers the maximum version of an API that a broker (or every broker) advertises, and restores it.
	// It lowers only, closes nothing and enforces nothing (ADR-0015 amendment, "advertised ceilings").
	SetApiVersionCeiling = "cluster.mutation.set-api-version-ceiling"
	SetAdvertisedHost    = "cluster.mutation.set-advertised-host"

	// ChangeScramCredential replaces the password of a principal the cluster already has, for new authentications only. It is
	// done with a request of the backend's own on a connection that needs no credentials (ADR-0018 amendment, patch 1 of
	// third_party/kfake/PATCHES.md), so the cluster's principals are not changed and nothing a client could use is added.
	ChangeScramCredential = "cluster.mutation.change-scram-credential"

	// SetController chooses which broker is the controller, natively (patch 2 of third_party/kfake/PATCHES.md): what Metadata and
	// DescribeCluster report and the broker that serves the controller-only requests change together. It is selection and nothing
	// else: no election is simulated, and a removed controller is still refused.
	SetController = "cluster.mutation.set-controller"

	// AdvanceLogStart moves the log start of a partition (DeleteRecords, D5b-08). RehashCoordinators recomputes the
	// coordinator of every group and transactional id at once (D1-07): the global redistribution, never substituted for a
	// targeted move. The targeted moves are their own capabilities (KESTREL patch 4 of kfake, ADR-0018 section 6): one group's
	// or one transactional id's coordinator changes and no other key's does.
	AdvanceLogStart            = "cluster.mutation.advance-log-start"
	RehashCoordinators         = "cluster.mutation.rehash-coordinators"
	MoveGroupCoordinator       = "cluster.mutation.move-group-coordinator"
	MoveTransactionCoordinator = "cluster.mutation.move-transaction-coordinator"

	// SetFollowers names the brokers that can serve Fetch for a partition besides its leader; CompactLogs compacts every
	// compact topic once and applies retention, now.
	SetFollowers    = "cluster.mutation.set-followers"
	CompactLogs     = "cluster.mutation.compact-logs"
	RemoveBroker    = "cluster.mutation.remove-broker"
	TopicAutoCreate = "cluster.topic.auto-create"

	Observation = "observation.events"

	// State witnesses (#62): typed reads of what kfake holds, each with the frontier it relates to. The log is
	// deliberately not here: kfake exposes no record contents, and reading them with a client would put the read
	// itself in the trace and in the rules' counts. The atomic guarantee is not here either: it has no contract.
	StateInspection       = "state.inspection"
	StateCommittedOffsets = "state.read.committed-offsets"
	StatePartitionOffsets = "state.read.partition-offsets"
	StateLog              = "state.read.log"

	// StateLastStableOffset says the last stable offset the partition-offsets witness reports reflects the open
	// transactions of the partition (D5b-03), and TransactionIsolation that a read_committed and a read_uncommitted
	// reader see the partition end the witness relates to them (D3-13, D5b-10). Both are proven by the transaction
	// visibility contract with an unmodified transactional producer and consumers.
	StateLastStableOffset = "state.field.partition-offsets.last-stable-offset"
	TransactionIsolation  = "transaction.visibility.isolation"

	// StateGroupState is the state of a consumer group: its state, generation or epoch, members and their assignment.
	StateGroupState = "state.read.group-state"

	// StateTopology is the brokers, the named topics (identity, partitions, leaders) and the named group coordinators (D1-11).
	// StateLeaderEpoch is the leader epoch of each partition in it (D5b-12): how many times kfake moved the partition.
	StateTopology               = "state.read.topology"
	StateTransactionCoordinator = "state.field.topology.transaction-coordinator"
	StateShareCoordinator       = "state.field.topology.share-coordinator"
	StateLeaderEpoch            = "state.field.topology.leader-epoch"

	// StateGroupProtocol says which protocol a group uses, classic or consumer, as kfake holds it for the group (D4-16, KESTREL
	// patch 7): never inferred from requests. A group kfake does not have has none, reported as unknown.
	StateGroupProtocol    = "state.field.group-state.protocol"
	StateAtLeastFrontier  = "state.guarantee.at-least-frontier"
	StateAtomicAtFrontier = "state.guarantee.atomic-at-frontier"

	// StateConnectionStats is the connection accounting of a broker (accepted, rejected, open), read from the transport.
	StateConnectionStats = "state.read.connection-stats"

	// SetControllerForwarding makes a broker that is not the controller execute a controller request (CreateTopics, DeleteTopics,
	// CreatePartitions, AlterUserScramCredentials) by delegating it to the controller and answering with the controller's answer, as
	// a real broker forwards it; off, it answers NOT_CONTROLLER as kfake does. A backend-local delegation (ADR-0015 amendment 8).
	SetControllerForwarding = "cluster.mutation.set-controller-forwarding"

	// AcquireResponseSnapshot keeps the cluster's answer to a Metadata or FindCoordinator request right now, by a request of the
	// backend's own, so that it can be replayed later (ADR-0015 amendment 7). The acquisition is recorded as an event of its own.
	AcquireResponseSnapshot = "cluster.mutation.acquire-response-snapshot"

	// ReplaceTLSCertificate makes the cluster's TLS endpoints present another certificate to every connection accepted from then on.
	// The private key is write-only: it is in no event, error, capability or witness. A connection already accepted keeps its own.
	ReplaceTLSCertificate = "cluster.mutation.replace-tls-certificate"

	// StateTLSHandshakes is the TLS handshake accounting of a broker's connections (completed, failed), as fields of the connection
	// stats. A handshake is counted once, when the first read of the connection returns: it completed or it did not.
	StateTLSHandshakes = "state.field.connection-stats.tls-handshakes"

	// StateTransactionState is the state of a transactional id (state, producer, timeout, open partitions), read by the backend
	// putting DescribeTransactions to its own cluster on a connection of its own (own.go), because kfake exports no transaction state.
	StateTransactionState = "state.read.transaction-state"

	// Endpoints is the choice of bind host, advertised host and ports (#83).
	Endpoints = "cluster.endpoints"

	// TLS is TLS on the data-plane endpoints with the certificate the caller supplies (D6-07). The transport terminates
	// it below the frame view, so every frame stays observable and attributed (S7a); kfake's own TLS option is never
	// used, because it applies TLS above the listener the transport wraps and hides every frame.
	TLS = "cluster.security.tls"

	// SASL authenticates the data plane and Authorisation enforces ACLs (S7b, D6-09 to D6-11). Each mechanism is its own
	// capability, proven by the security contract with an unmodified Kafka client.
	SASLPlain     = "cluster.security.sasl.plain"
	SASLScram256  = "cluster.security.sasl.scram-sha-256"
	SASLScram512  = "cluster.security.sasl.scram-sha-512"
	Authorisation = "cluster.security.authorisation"

	RuleArmed       = "observation.event.rule-armed"
	RequestObserved = "observation.event.request-observed"
	RuleMatched     = "observation.event.rule-matched"
	FaultApplied    = "observation.event.fault-applied"
	// FaultMechanism and FaultErrorOrigin are the typed fields of a FaultApplied (ADR-0006 section 5): what the executing code
	// actually did, and, for a rule that fabricates an error answer, that it did. Never derived from the action name.
	FaultMechanism   = "observation.field.fault-applied.mechanism"
	FaultErrorOrigin = "observation.field.fault-applied.error-origin"
	ResponseWritten  = "observation.event.response-written"
	ConnectionClosed = "observation.event.connection-closed"
	// ConnectionStalled is the effect of a stall rule on an accepted connection (accept-then-silence), caused by the RuleArmed.
	ConnectionStalled = "observation.event.connection-stalled"
	// ControllerRequestDelegated is the record of a delegation that ran: the broker that received a controller request, the controller
	// that executed it and the request, caused by that request's RequestObserved.
	ControllerRequestDelegated = "observation.event.controller-request-delegated"
	// ControllerMoved is the record of the native controller moving because it was removed (a deterministic selection of the lowest
	// surviving broker, not an election).
	ControllerMoved = "observation.event.controller-moved"
	// ConnectionMatchBroker scopes a connection rule to the connections of one broker; ConnectionMatchOpen makes a stop-reading rule also act on
	// the connections that broker (or every broker) already has open, and be released by disarming it.
	ConnectionMatchBroker = "fault.connection.match.broker"
	ConnectionMatchOpen   = "fault.connection.match.open"
	// ResponseSnapshotAcquired is the record of an explicit capture: the snapshot, and what it answers.
	ResponseSnapshotAcquired = "observation.event.response-snapshot-acquired"

	// The hold events (#125, #58): a request held before apply reached its terminal resolution; a genuine response
	// is withheld; a withheld response was released or dropped. Each is advertised with the hold capability that
	// records it and the contract that proves it.
	RequestHoldResolved = "observation.event.request-hold-resolved"
	ResponseWithheld    = "observation.event.response-withheld"
	ResponseReleased    = "observation.event.response-released"
	// ResponseReleasedDelivery is the field of ResponseReleased that says what became of the write of a retained response.
	ResponseReleasedDelivery = "observation.field.response-released.delivery"

	// ProducerIdentity is a typed field of RequestObserved, advertised with its contract
	// (ADR-0006).
	ProducerIdentity = "observation.field.request-observed.producer-identity"
	FetchSession     = "observation.field.request-observed.fetch-session"
	GroupMember      = "observation.field.request-observed.group-member"
	// The details of a request that its API and version carry (ADR-0006, amendment of #56), one capability each.
	CoordinatorKeys    = "observation.field.request-observed.coordinator-keys"
	RequestGroups      = "observation.field.request-observed.groups"
	RequestTopics      = "observation.field.request-observed.topics"
	ProduceCompression = "observation.field.request-observed.produce-compression"
	EndTxnCommit       = "observation.field.request-observed.end-txn-commit"
	ResponseErrors     = "observation.field.response-written.errors"
	RequestBytes       = "observation.field.request-observed.bytes"
	ResponseBytes      = "observation.field.response-written.bytes"
	// ProduceAcks is the acknowledgment mode (-1, 0, 1) a Produce request carried, decoded from the received request: a typed
	// member of RequestObserved, not of its details.
	ProduceAcks = "observation.field.request-observed.produce-acks"

	// The connection an event concerns (#120): an opaque id minted at accept, never reused in a session.
	RequestConnection        = "observation.field.request-observed.connection"
	ResponseConnection       = "observation.field.response-written.connection"
	ConnectionClosedIdentity = "observation.field.connection-closed.connection"
	// RuleArming: every rule-bound event carries the generation of the arming of its rule id (ADR-0015 section 3a).
	RuleArming = "observation.field.rule.arming"
)

// Phase names, as the Java side spells them (kebab-case RequestPhase).
const (
	PhaseBeforeApply = "before-apply"
	PhaseAfterApply  = "after-apply-before-response"
	PhaseBeforeSend  = "before-send"
)

// HoldAPIs are the APIs whose requests can be held before apply and whose responses can be withheld: the ones with a
// witness of their effect (Produce: the partition offsets; OffsetCommit: the committed offsets; EndTxn: the last stable
// offset, D3-12), proven by the hold
// contract. ApiVersions and Metadata are not here because their hold has no witness of its effect; they are held by
// SignalHoldAPIs below. A request without a binding to one connection is never held (ADR-0015 section 3a).
var HoldAPIs = []int16{ProduceAPI, OffsetCommitAPI, EndTxnAPI}

// SignalHoldAPIs are the APIs whose requests can be held before apply and whose responses can be withheld, released on
// signal or by a bound, and proven by the client alone: the read-only ListOffsets, OffsetFetch and FindCoordinator, and Fetch, JoinGroup,
// Heartbeat, CreateTopics, DeleteTopics, InitProducerId, AddPartitionsToTxn and TxnOffsetCommit. The hold contract proves
// that the client that waits for the answer is not answered while the hold is in force and is answered, once, after the
// release, with the genuine answer, and that the trace shows the hold and its resolution. The mechanism that sleeps a request
// before kfake handles it is the same for every API (the effect of holding is witnessed on Produce, OffsetCommit and EndTxn,
// HoldAPIs); these cells claim the hold and its release, on signal and by a bound (the client is not answered before the bound and
// is answered, once, after it, and the trace records BOUND_EXPIRED). Their connection is attributable like any other
// request's, which is exact, by the identity kfake gives the request (connection, sequence, correlation, client id), so even a byte-identical
// ApiVersions or Metadata on several connections is held on its own; a request that cannot be bound to one connection is refused
// and fails the session (ErrNotBound), never applied to a guess.
var SignalHoldAPIs = []int16{
	MetadataAPI, ListOffsetsAPI, OffsetFetchAPI, FindCoordinatorAPI, ApiVersionsAPI,
	FetchAPI, JoinGroupAPI, HeartbeatAPI, CreateTopicsAPI, DeleteTopicsAPI, InitProducerIdAPI, AddPartitionsToTxnAPI, TxnOffsetCommitAPI,
}

// SurvivePeerCloseAPIs are the APIs whose withheld response can be retained across the close of the peer's end: the ones the
// retained response contract drives with a raw client (Produce, Metadata, OffsetCommit and FindCoordinator). The mechanism is the
// transport's, the same for every API; a cell is advertised only where it is proven.
var SurvivePeerCloseAPIs = []int16{ProduceAPI, MetadataAPI, OffsetCommitAPI, FindCoordinatorAPI}

// ProduceAPI and OffsetCommitAPI are the APIs whose faults are advertised.
const (
	ProduceAPI      int16 = 0
	OffsetCommitAPI int16 = 8

	// FindCoordinatorAPI is the API a client asks which broker coordinates a group (D4-01).
	FindCoordinatorAPI int16 = 10

	// OffsetFetchAPI is the API a client reads a group's committed offsets with (D4-12).
	OffsetFetchAPI int16 = 9

	// ListOffsetsAPI is the API a client asks for the offsets of a partition with (D5a-09).
	ListOffsetsAPI int16 = 2

	// HeartbeatAPI is the API a classic group member keeps its membership alive with (D4-07).
	HeartbeatAPI int16 = 12

	// JoinGroupAPI and SyncGroupAPI are the two requests a classic member makes to enter a group (D4-07).
	JoinGroupAPI int16 = 11

	// MetadataAPI is the API a client asks for brokers, topics and leaders with. Only response patches act on it.
	MetadataAPI int16 = 3

	// DescribeClusterAPI is the API an admin client asks for the brokers and the controller with. Only the controller id patch acts on it.
	DescribeClusterAPI int16 = 60

	// ApiVersionsAPI is the API a client opens every connection with. A handshake fault answers it with an error
	// (ADR-0015 amendment, "advertised ceilings"); it takes precedence over a version ceiling.
	ApiVersionsAPI int16 = 18

	// InitProducerIdAPI is the API a producer asks for its id and epoch with (D3-08).
	InitProducerIdAPI int16 = 22

	// The four transaction APIs a transactional producer calls after InitProducerId (D3-09..11, D3-12).
	AddPartitionsToTxnAPI int16 = 24
	AddOffsetsToTxnAPI    int16 = 25
	EndTxnAPI             int16 = 26
	TxnOffsetCommitAPI    int16 = 28

	// FetchAPI is the API a consumer reads records with (D5a-10).
	FetchAPI     int16 = 1
	SyncGroupAPI int16 = 14

	// The topic administration APIs: a broker that is not the controller answers them with NOT_CONTROLLER (41).
	CreateTopicsAPI     int16 = 19
	DeleteTopicsAPI     int16 = 20
	CreatePartitionsAPI int16 = 37

	// PushTelemetryAPI is how a client reports its metrics (KIP-714); a broker over its quota answers it with 89.
	PushTelemetryAPI int16 = 72
)

// MatchGroup is the predicate that selects a request by the consumer group it carries (ADR-0015 section 9).
const MatchGroup = "group"

// MatchBroker is the predicate that selects the requests one broker received (ADR-0005 amendment of #56): the serving broker is a property of
// the connection, so the predicate is API-independent in the engine; a cell is advertised only for the APIs a contract drives.
const MatchBroker = "broker"

// MatchTopicAPIs are the APIs whose requests name topics but no partitions, so a rule may select one by topic
// (`fault.match.api-N.topic`): the request is the unit that is matched and counted, never the topic.
var MatchTopicAPIs = []int16{MetadataAPI, CreateTopicsAPI, DeleteTopicsAPI, CreatePartitionsAPI}

// NamesTopics reports whether api is in MatchTopicAPIs.
func NamesTopics(api int16) bool {
	for _, a := range MatchTopicAPIs {
		if a == api {
			return true
		}
	}
	return false
}

// MatchBrokerAPIs are the APIs whose rules may select the serving broker. Extend it together with its contract.
var MatchBrokerAPIs = []int16{ProduceAPI, FetchAPI, HeartbeatAPI, FindCoordinatorAPI}

// MatchPending is the predicate that makes a rule also act on a request already pending when it was armed (ADR-0005 amendment of #56):
// a long-poll Fetch parked at the broker is answered when it completes, and a rule armed while it waited is given it then.
const MatchPending = "pending"

// MatchPendingAPIs are the APIs whose rules may include a request that was already pending. Extend it together with its contract.
var MatchPendingAPIs = []int16{FetchAPI}

// MatchTopic is the predicate that selects a Metadata request by a topic it names (ADR-0005 amendment of #56): the request is the
// unit that is matched and counted, never the topic, and a request for every topic names none.
const MatchTopic = "topic"

// ErrorCodes are the Kafka error codes a Produce can be answered with before it is applied. The set is
// a finite, deliberately chosen list: every id advertised must be proven, and an unbounded family
// cannot be. Extend it together with its contract.
var ErrorCodes = []int16{
	-1, // UNKNOWN_SERVER_ERROR
	3,  // UNKNOWN_TOPIC_OR_PARTITION
	5,  // LEADER_NOT_AVAILABLE
	6,  // NOT_LEADER_OR_FOLLOWER
	7,  // REQUEST_TIMED_OUT
	10, // MESSAGE_TOO_LARGE (non-retriable, so a client sees it)
	19, // NOT_ENOUGH_REPLICAS
	20, // NOT_ENOUGH_REPLICAS_AFTER_APPEND
	29, // TOPIC_AUTHORIZATION_FAILED
	45, // OUT_OF_ORDER_SEQUENCE_NUMBER
	46, // DUPLICATE_SEQUENCE_NUMBER: a Kafka client reads it as the acknowledgment of a duplicate and reports no error, so
	//      the contract proves it through the response the backend wrote and a native probe, not through a client exception
	47,  // INVALID_PRODUCER_EPOCH
	59,  // UNKNOWN_PRODUCER_ID (D3-05: an idempotent producer resets its identity and retries)
	120, // TRANSACTION_ABORTABLE
}

// MutationTriggerAPIs are the APIs whose Nth matching request can trigger a cluster mutation (ADR-0015 amendment, "counted
// triggers with a completion barrier"): the request is handled natively and the mutation runs after its response was written,
// on a goroutine of the backend, never inside kfake's request loop. Extend it together with its contract.
var MutationTriggerAPIs = []int16{ProduceAPI, FetchAPI, HeartbeatAPI, TxnOffsetCommitAPI, AddPartitionsToTxnAPI}

// MutationTriggerKinds are, per kind of mutation, the APIs whose Nth matching request can trigger it. A leader move can be
// triggered by every API of MutationTriggerAPIs; a coordinator move only by the requests of the group (Heartbeat, TxnOffsetCommit)
// or of the transaction (AddPartitionsToTxn) whose coordinator it moves, which are the ones a test of a move needs.
var MutationTriggerKinds = map[string][]int16{
	"move-leader":                  MutationTriggerAPIs,
	"move-group-coordinator":       {HeartbeatAPI, TxnOffsetCommitAPI},
	"move-transaction-coordinator": {AddPartitionsToTxnAPI},
}

// PartialErrorCodes are, per API, the error codes a rule can report for only the selected partitions of a request, before it
// is applied (ADR-0015 amendment, "scoped errors"): the selected partitions are not applied and the others execute normally.
// Each is driven through the response read exactly as encoded and through a state witness by the partial-error contract.
var PartialErrorCodes = map[int16][]int16{
	ProduceAPI:      {3, 6, 7, 10},
	OffsetCommitAPI: {-1, 12, 15, 16},
	// A batched OffsetFetch (version 8 and later) fails the entry of the group the rule selects and fetches the others (the codes are
	// those a group's entry can report; OffsetFetchErrorCodes lists what a whole request can carry).
	OffsetFetchAPI: {14, 15, 16},
}

// PartialErrorID is the capability of a rule that reports code for only the selected partitions of api at phase.
func PartialErrorID(phase string, api int16, code int16) string {
	return fmt.Sprintf("fault.%s.partial-error.api-%d.%s", phase, api, codeToken(code))
}

// ApiVersionsErrorCodes are the codes an ApiVersions request can be answered with before it is applied: 35 UNSUPPORTED_VERSION,
// the handshake fault (the answer then lists ApiVersions itself so a client can retry, as a real broker's does).
var ApiVersionsErrorCodes = []int16{35}

// Rule lifetimes (ADR-0015 amendment, "rule lifetimes"): a rule fires once by default, for the next N matching requests
// (counted) or for every matching request from the Nth on (persistent). A backend that cannot repeat a rule does not advertise
// them and is refused at arming, never left to fire the rule once.
const (
	LifetimeCounted    = "fault.lifetime.counted"
	LifetimePersistent = "fault.lifetime.persistent"
)

// PatchOps are, per API, the response patches a rule can apply at before-send (ADR-0015 amendment, "typed response patches"):
// each changes only what the answer reports. Each is driven through a request written by hand and read exactly as encoded, and
// the cluster is shown unchanged, by the patch contract.
var PatchOps = map[int16][]string{
	3:  {"drop-broker", "rewrite-broker", "set-leader", "set-partition-error", "set-partition-replicas", "wrong-correlation-id", "garbage-body", "truncate", "truncate.keep-bytes", "capture-response", "replay-response", "set-topic-error", "set-leader-epoch", "advance-leader-epoch", "append-partition-replicas", "set-offline-replicas", "set-throttle", "set-controller-id"}, // Metadata
	0:  {"set-throttle", "wrong-correlation-id", "garbage-body", "truncate", "truncate.keep-bytes", "set-partition-error"},                                                                                                                                                                                                                                                          // Produce
	60: {"set-controller-id"},                                                                                                                                                                                                                                                                                                                                                       // DescribeCluster
	19: {"set-throttle"},                                                                                                                                                                                                                                                                                                                                                            // CreateTopics: an administrative answer whose throttle a quota changes
	10: {"set-coordinator-error", "capture-response", "replay-response"},                                                                                                                                                                                                                                                                                                            // FindCoordinator
	1:  {"set-high-watermark", "set-last-stable-offset", "set-preferred-read-replica", "capture-response", "replay-response", "set-partition-error", "set-log-start-offset", "strip-records", "set-throttle"},                                                                                                                                                                       // Fetch
}

// PatchID is the capability of a rule that applies the patch op to the response of api at phase.
func PatchID(phase string, api int16, op string) string {
	return fmt.Sprintf("fault.%s.patch.api-%d.%s", phase, api, op)
}

// MutationID is the capability of a rule that applies a mutation of kind at phase on api.
func MutationID(phase string, api int16, kind string) string {
	return fmt.Sprintf("fault.%s.mutation.api-%d.%s", phase, api, kind)
}

// AfterApplyErrorCodes are, per API, the Kafka error codes whose genuine response is replaced after the request was
// applied (ADR-0015 amendment, "typed outcomes after apply"): the request is processed natively, so its effect
// stands, and only the answer the client sees carries the code. They are the ambiguous outcomes of a write:
// 7 REQUEST_TIMED_OUT, and for a Produce 20 NOT_ENOUGH_REPLICAS_AFTER_APPEND. A finite, proven set: each is driven
// through an unmodified Kafka client and its effect is read from the log or the committed offsets, never from the
// answer.
var AfterApplyErrorCodes = map[int16][]int16{
	ProduceAPI:      {7, 20},
	OffsetCommitAPI: {7},
}

// OffsetCommitErrorCodes are the Kafka error codes an OffsetCommit can be answered with before it is applied,
// every partition of the request carrying the code and the commit not applied (#56). The offset-commit fault contract
// drives each through an unmodified Kafka client where the client's reading of the code is meaningful: 12 and 29 and 30
// surface to the application as an exception, 15 and 16 are retriable so the client retries and the next commit
// succeeds. -1 is proven by the raw error-code contract instead, because a client's reading of it does not establish the
// code. The set is finite and proven, not an open family. UNKNOWN_MEMBER_ID and REBALANCE_IN_PROGRESS are absent: they
// concern a member of a group, which no contract drives through a rebalance yet.
var OffsetCommitErrorCodes = []int16{
	-1, // UNKNOWN_SERVER_ERROR (proven by the raw error code contract: a client's reading of it is not the code)
	14, // COORDINATOR_LOAD_IN_PROGRESS (retriable)
	22, // ILLEGAL_GENERATION
	12, // OFFSET_METADATA_TOO_LARGE
	15, // COORDINATOR_NOT_AVAILABLE
	16, // NOT_COORDINATOR
	29, // TOPIC_AUTHORIZATION_FAILED
	30, // GROUP_AUTHORIZATION_FAILED
}

// FindCoordinatorErrorCodes are the Kafka error codes a FindCoordinator can be answered with before it is applied
// (D4-01), each driven through an unmodified Kafka Admin client by the coordinator-discovery contract: 15 and 16 are
// retriable, so the client asks again and learns the coordinator; 30 surfaces as a group authorization failure.
// NOT_COORDINATOR (16) is deliberately absent: Kafka never answers a lookup with it, and the Admin client does not
// retry it but fails the lookup, so no contract proves it means what an OffsetCommit's 16 means. A finite, proven
// set, not an open family.
var FindCoordinatorErrorCodes = []int16{
	15, // COORDINATOR_NOT_AVAILABLE
	30, // GROUP_AUTHORIZATION_FAILED
}

// OffsetFetchErrorCodes are the Kafka error codes an OffsetFetch can be answered with before it is applied (D4-12),
// each driven through an unmodified Kafka consumer by the offset-fetch contract: 15 and 16 are retriable, so the
// client finds its coordinator again and the retry succeeds; 30 surfaces as a group authorization failure.
var OffsetFetchErrorCodes = []int16{
	14, // COORDINATOR_LOAD_IN_PROGRESS (retriable)
	88, // UNSTABLE_OFFSET_COMMIT (retriable)
	15, // COORDINATOR_NOT_AVAILABLE
	16, // NOT_COORDINATOR
	30, // GROUP_AUTHORIZATION_FAILED
}

// ListOffsetsErrorCodes are the Kafka error codes a ListOffsets can be answered with before it is applied (D5a-09),
// each driven through an unmodified Kafka consumer by the list-offsets contract: 3 and 6 are retriable (the client
// refreshes its metadata and asks again), 29 surfaces as a topic authorization failure.
var ListOffsetsErrorCodes = []int16{
	3,  // UNKNOWN_TOPIC_OR_PARTITION
	6,  // NOT_LEADER_OR_FOLLOWER
	29, // TOPIC_AUTHORIZATION_FAILED
	74, // FENCED_LEADER_EPOCH (the consumer refreshes its metadata and asks again)
	78, // OFFSET_NOT_AVAILABLE (retriable: the consumer asks again)
}

// HeartbeatErrorCodes are the Kafka error codes a Heartbeat can be answered with before it is applied (D4-07), each
// driven through an unmodified Kafka consumer by the heartbeat contract: every one tells a classic member to rejoin,
// and the contract reads the rejoin in the member and in the group's generation. 22 is ILLEGAL_GENERATION, 25
// UNKNOWN_MEMBER_ID, 27 REBALANCE_IN_PROGRESS.
var HeartbeatErrorCodes = []int16{22, 25, 27}

// JoinGroupErrorCodes and SyncGroupErrorCodes are the Kafka error codes a JoinGroup or SyncGroup can be answered with
// before it is applied (D4-07), each driven through an unmodified Kafka consumer by the group-join contract, whose
// member must still end up assigned. 15 COORDINATOR_NOT_AVAILABLE, 16 NOT_COORDINATOR, 22 ILLEGAL_GENERATION,
// 25 UNKNOWN_MEMBER_ID, 27 REBALANCE_IN_PROGRESS.
var (
	JoinGroupErrorCodes = []int16{15, 16, 25, 27, 30} // 30 GROUP_AUTHORIZATION_FAILED: proven by the raw error code contract, no consumer is assigned
	SyncGroupErrorCodes = []int16{22, 25, 27}
)

// InitProducerIdErrorCodes are the Kafka error codes an InitProducerId can be answered with before it is applied (D3-08).
// Each is proven where it is written, by the raw error code contract: a request written by hand is answered with exactly the code,
// the correlation id and a response that names no producer, the rule fires once and the next request on the connection is processed normally.
// What a Kafka client does with the code is the client's recovery, proven separately and not advertised: 15 and 51 are retried
// by the Java producer; 31 and 53 (the authorization codes) abandon the initialisation, fail only the batches buffered at that
// moment and re-initialise, so whether the application is told depends on thread timing (#282). After apply is not advertised.
var InitProducerIdErrorCodes = []int16{15, 31, 51, 53}

// TransactionErrorCodes are the Kafka error codes the transaction APIs can be answered with before they are applied,
// each driven through an unmodified transactional Java producer by the transaction fault contract: 15 (coordinator not
// available) and 51 (concurrent transactions) are retried by the client, 90 (PRODUCER_FENCED) is fatal and surfaces as
// what it is. TxnOffsetCommit has no 51: the client does not retry it.
var (
	AddPartitionsToTxnErrorCodes = []int16{15, 47, 48, 51, 53, 90}
	AddOffsetsToTxnErrorCodes    = []int16{15, 47, 48, 51, 90}
	EndTxnErrorCodes             = []int16{15, 47, 48, 51, 90, 120}
	TxnOffsetCommitErrorCodes    = []int16{15, 47, 48, 90}
)

// FetchErrorCodes are the Kafka error codes a Fetch can be answered with before it is applied (D5a-10), each driven
// through an unmodified Kafka consumer by the fetch contract: 6 (NOT_LEADER_OR_FOLLOWER) is retried after a metadata
// refresh, and so are 74 (FENCED_LEADER_EPOCH), 100 (UNKNOWN_TOPIC_ID) and 103 (INCONSISTENT_TOPIC_ID); 1 (OFFSET_OUT_OF_RANGE)
// and 29 (TOPIC_AUTHORIZATION_FAILED) surface as what they are, so 1 is the supported
// way to make a client see an out-of-range position without moving the log.
//
// 70 (FETCH_SESSION_ID_NOT_FOUND) and 71 (INVALID_FETCH_SESSION_EPOCH) are the session errors, which a Fetch answer carries
// as its own error code (version 7 and later) and not per partition: the client drops its session and fetches again.
var FetchErrorCodes = []int16{-1, 1, 3, 5, 6, 29, 70, 71, 74, 100, 103, 106}

// AdminErrorCodes are, per topic administration API, the Kafka error codes a request can be answered with before it is
// applied, each driven through an unmodified admin client by the admin contract: 41 (NOT_CONTROLLER) is retried by the
// client after it asks for the controller again, and 89 (THROTTLING_QUOTA_EXCEEDED, a quota the cluster would enforce) is retried
// by it too. PushTelemetry is not an administration API but is answered the same way: a client that reports its metrics is told
// it is over its quota, which only a request written by hand shows (no client library retries or interprets it).
var AdminErrorCodes = map[int16][]int16{
	CreateTopicsAPI:     {41, 89},
	DeleteTopicsAPI:     {41, 89},
	CreatePartitionsAPI: {41, 89},
	PushTelemetryAPI:    {89, 118},
}

// Advertised returns every capability the backend honors, sorted.
func Advertised() []string {
	ids := []string{
		FaultArming, LifetimeCounted, LifetimePersistent, ClusterMutation, MoveLeader, Observation, Endpoints, TLS, SASLPlain, SASLScram256, SASLScram512, Authorisation,
		StateInspection, StateCommittedOffsets, StatePartitionOffsets, StateLog, StateLastStableOffset, TransactionIsolation, StateGroupState, StateTopology, StateTransactionCoordinator, StateShareCoordinator, StateConnectionStats, StateTLSHandshakes, StateTransactionState, StateLeaderEpoch, StateGroupProtocol, StateAtLeastFrontier,
		CreateTopic, DeleteTopic, TopicConfig, TopicMaxMessageBytes, TopicAutoCreate, AddBroker, RemoveBroker,
		AdvanceLogStart, RehashCoordinators, MoveGroupCoordinator, MoveTransactionCoordinator, SetFollowers, CompactLogs, SetBrokerAvailability, SetBrokerAvailabilityCrashed, CloseBrokerConnections, SetApiVersionCeiling, SetAdvertisedHost, ChangeScramCredential, SetController, ReplaceTLSCertificate, AcquireResponseSnapshot, SetControllerForwarding,
		RuleArmed, RequestObserved, RuleMatched, FaultApplied, FaultMechanism, FaultErrorOrigin, ResponseWritten, ConnectionClosed, ConnectionStalled, ResponseSnapshotAcquired, ControllerRequestDelegated, ControllerMoved, AddBrokerNewEndpoint, ConnectionMatchBroker, ConnectionMatchOpen,
		RequestHoldResolved, ResponseWithheld, ResponseReleased,
		ProducerIdentity, FetchSession, GroupMember, CoordinatorKeys, RequestGroups, RequestTopics, ProduceAcks, ProduceCompression, EndTxnCommit,
		ResponseErrors, RequestBytes, ResponseBytes,
		RequestConnection, ResponseConnection, ConnectionClosedIdentity, RuleArming,
		fmt.Sprintf("fault.observe.api-%d", ProduceAPI),
		ObserveID(OffsetCommitAPI),
		ObserveID(HeartbeatAPI),
		// Observing the Fetch of a partition: counted and recorded as matched, nothing applied (the native-consumer first-Fetch witness).
		ObserveID(FetchAPI),
		// Matching an OffsetCommit by the group it carries; topic and partition stay under ADR-0005's extractor
		// refusal and have no ids.
		MatchID(OffsetCommitAPI, MatchGroup),
		DisconnectID(PhaseBeforeApply, ProduceAPI),
		// Losing the acknowledgment of a Produce that was applied: the one after-apply fault proven.
		DisconnectID(PhaseAfterApply, ProduceAPI),
		// A reset (RST) in place of an orderly close, on the same two cells (D2-03).
		ResetID(PhaseBeforeApply, ProduceAPI),
		ResetID(PhaseAfterApply, ProduceAPI),
		// Losing the acknowledgment of an EndTxn that was applied: an ambiguous commit or abort (D3-14).
		DisconnectID(PhaseAfterApply, EndTxnAPI),
		ResetID(PhaseAfterApply, EndTxnAPI),
		// Closing the next accepted connections at accept, before any byte is read (D2-01).
		RefuseConnection,
		// Stalls: bytes stop at a declared boundary, released by a bound or the close (D2-04, D2-06 to D2-08).
		StopReadingConnection, StallInputConnection, StallOutputConnection, BlackholeConnection,
		// Pacing: the broker's own bytes, whole and in order, written in pieces or no faster than a rate.
		FragmentOutputConnection, ThrottleOutputConnection,
	}
	for _, kind := range ResultKinds {
		ids = append(ids, MutationResultID(kind))
	}
	for _, api := range HoldAPIs {
		ids = append(ids, HoldID(api), WithholdID(api), HoldBoundID(api), WithholdBoundID(api))
	}
	for _, api := range SignalHoldAPIs {
		ids = append(ids, HoldID(api), WithholdID(api), HoldBoundID(api), WithholdBoundID(api))
	}
	for _, api := range SurvivePeerCloseAPIs {
		ids = append(ids, SurvivePeerCloseID(api))
	}
	ids = append(ids, ResponseReleasedDelivery)
	for _, code := range ErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, ProduceAPI, code))
	}
	for _, code := range ApiVersionsErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, ApiVersionsAPI, code))
	}
	for _, api := range HoldAnswerAPIs {
		ids = append(ids, HoldAnswerErrorID(api))
	}
	for api, ops := range PatchOps {
		for _, op := range ops {
			ids = append(ids, PatchID(PhaseBeforeSend, api, op))
		}
	}
	for api, codes := range PartialErrorCodes {
		for _, code := range codes {
			ids = append(ids, PartialErrorID(PhaseBeforeApply, api, code))
		}
	}
	for kind, apis := range MutationTriggerKinds {
		for _, api := range apis {
			ids = append(ids, MutationID(PhaseBeforeApply, api, kind))
		}
	}
	for api, codes := range AfterApplyErrorCodes {
		for _, code := range codes {
			ids = append(ids, ErrorID(PhaseAfterApply, api, code))
		}
	}
	// Discovery of a group's coordinator: matched by group, answered with a typed error before it is applied.
	for _, api := range MatchTopicAPIs {
		ids = append(ids, MatchID(api, MatchTopic))
	}
	for _, api := range MatchBrokerAPIs {
		ids = append(ids, MatchID(api, MatchBroker))
	}
	for _, api := range MatchPendingAPIs {
		ids = append(ids, MatchID(api, MatchPending))
	}
	ids = append(ids, MatchID(FindCoordinatorAPI, MatchGroup))
	for _, code := range FindCoordinatorErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, FindCoordinatorAPI, code))
	}
	ids = append(ids, MatchID(OffsetFetchAPI, MatchGroup))
	for _, code := range OffsetFetchErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, OffsetFetchAPI, code))
	}
	ids = append(ids, MatchID(HeartbeatAPI, MatchGroup))
	for _, code := range HeartbeatErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, HeartbeatAPI, code))
	}
	ids = append(ids, MatchID(JoinGroupAPI, MatchGroup), MatchID(SyncGroupAPI, MatchGroup), MatchID(TxnOffsetCommitAPI, MatchGroup))
	for _, code := range JoinGroupErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, JoinGroupAPI, code))
	}
	for _, code := range SyncGroupErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, SyncGroupAPI, code))
	}
	for _, code := range FetchErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, FetchAPI, code))
	}
	for api, codes := range map[int16][]int16{
		AddPartitionsToTxnAPI: AddPartitionsToTxnErrorCodes,
		AddOffsetsToTxnAPI:    AddOffsetsToTxnErrorCodes,
		EndTxnAPI:             EndTxnErrorCodes,
		TxnOffsetCommitAPI:    TxnOffsetCommitErrorCodes,
	} {
		for _, code := range codes {
			ids = append(ids, ErrorID(PhaseBeforeApply, api, code))
		}
	}
	for _, code := range InitProducerIdErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, InitProducerIdAPI, code))
	}
	for api, codes := range AdminErrorCodes {
		for _, code := range codes {
			ids = append(ids, ErrorID(PhaseBeforeApply, api, code))
		}
	}
	for _, code := range ListOffsetsErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, ListOffsetsAPI, code))
	}
	for _, code := range OffsetCommitErrorCodes {
		ids = append(ids, ErrorID(PhaseBeforeApply, OffsetCommitAPI, code))
	}
	sort.Strings(ids)
	return ids
}

// ErrorID is the capability to answer a request of api with code at phase.
func ErrorID(phase string, api int16, code int16) string {
	return fmt.Sprintf("fault.%s.error.api-%d.%s", phase, api, codeToken(code))
}

// RefuseConnection is the capability of a connection rule that closes the next accepted connections at accept
// (ADR-0015 amendment, D2-01). A broker-scoped selector would need fault.connection.match.broker, which is not
// advertised.
const RefuseConnection = "fault.connection.refuse"

// The stall capabilities (ADR-0015 amendment): one per action, each released by a bound.
const (
	StopReadingConnection = "fault.connection.stop-reading"
	StallInputConnection  = "fault.connection.stall-input"
	StallOutputConnection = "fault.connection.stall-output"
	BlackholeConnection   = "fault.connection.blackhole"

	// FragmentOutputConnection writes each response in pieces with a pause between them, ThrottleOutputConnection no faster than a rate;
	// both are released by a bound. They shape the broker's own bytes and never change them.
	FragmentOutputConnection = "fault.connection.fragment-output"
	ThrottleOutputConnection = "fault.connection.throttle-output"
)

// ResetID is the capability to reset (abort with RST) the connection at phase on api (D2-03).
func ResetID(phase string, api int16) string {
	return fmt.Sprintf("fault.%s.reset.api-%d", phase, api)
}

// DisconnectID is the capability to disconnect at phase on api.
func DisconnectID(phase string, api int16) string {
	return fmt.Sprintf("fault.%s.disconnect.api-%d", phase, api)
}

// HoldID is the capability to hold a request of api before it is applied until it is released on signal.
func HoldID(api int16) string {
	return fmt.Sprintf("fault.%s.hold.api-%d.signal", PhaseBeforeApply, api)
}

// HoldAnswerAPIs are the APIs whose held request can be answered with an error when it is released, instead of being processed. They are the
// ones the hold contract proves the answer for with a client that is told the error and a witness that the request was not applied.
var HoldAnswerAPIs = []int16{ProduceAPI, OffsetCommitAPI}

// HoldAnswerErrorID is the capability to hold a request of api and, on release, answer it with a typed error instead of processing it (ADR-0015
// amendment, "a held request answered with an error"). The error's own cell (ErrorID) is required beside it.
func HoldAnswerErrorID(api int16) string {
	return fmt.Sprintf("fault.%s.hold.api-%d.answer-error", PhaseBeforeApply, api)
}

// WithholdID is the capability to withhold the genuine response of a request of api, after it was processed,
// until it is released on signal.
func WithholdID(api int16) string {
	return fmt.Sprintf("fault.%s.withhold.api-%d.signal", PhaseBeforeSend, api)
}

// HoldBoundID is the capability to hold a request of api before it is applied until it is released on signal or a
// bound has passed (D2-09, D2-10).
func HoldBoundID(api int16) string {
	return fmt.Sprintf("fault.%s.hold.api-%d.bound", PhaseBeforeApply, api)
}

// WithholdBoundID is the capability to withhold the genuine response of a request of api until it is released on
// signal or a bound has passed (D2-09, D2-10).
func WithholdBoundID(api int16) string {
	return fmt.Sprintf("fault.%s.withhold.api-%d.bound", PhaseBeforeSend, api)
}

// SurvivePeerCloseID is the capability to retain the genuine response of a request of api across the close of the peer's end, so
// that a release attempts the write and records what became of it (ADR-0015 amendment, "retention across a peer close"). It is
// advertised only together with the hold cell of the same API and the observation it needs, and is proven by the retained
// response contract.
func SurvivePeerCloseID(api int16) string {
	return fmt.Sprintf("fault.%s.withhold.api-%d.survive-peer-close", PhaseBeforeSend, api)
}

// ResultKinds are the mutations whose established effect kfake reports when asked (a result-bearing mutation): add-broker with the
// broker identity it actually allocated, and the others as applied once the effect is established. Each has its own capability and
// its own conformance test; a kind is added here only with one. The rest stay unadvertised and refuse a request for a result.
var ResultKinds = []string{"add-broker", "remove-broker", "create-topic", "delete-topic", "move-leader"}

// MutationResultID is the capability to ask for the established effect of one kind of mutation, such as add-broker.
func MutationResultID(kind string) string { return "cluster.mutation.result." + kind }

// MatchID is the capability to select requests of api by a predicate beyond the API, topic and partition.
func MatchID(api int16, predicate string) string {
	return fmt.Sprintf("fault.match.api-%d.%s", api, predicate)
}

// ObserveID is the capability to count and record a match for api, applying nothing.
func ObserveID(api int16) string { return fmt.Sprintf("fault.observe.api-%d", api) }

func codeToken(code int16) string {
	if code < 0 {
		return fmt.Sprintf("code-neg%d", -int(code))
	}
	return fmt.Sprintf("code-%d", code)
}

// Missing returns, sorted, the members of required that are not advertised.
func Missing(required []string) []string {
	have := make(map[string]bool)
	for _, id := range Advertised() {
		have[id] = true
	}
	var missing []string
	seen := make(map[string]bool)
	for _, id := range required {
		if !have[id] && !seen[id] {
			seen[id] = true
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	return missing
}

// Kebab turns a protocol enum name such as REQUEST_PHASE_BEFORE_APPLY into the phase token.
func Kebab(name, prefix string) string {
	return strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(name, prefix), "_", "-"))
}
