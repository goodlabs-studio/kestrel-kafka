# ADR-0011: The production kfake backend

**Status:** Accepted (#36). It implements ADR-0010 (the control protocol) on ADR-0005 (request matching) and ADR-0006 (observation), under ADR-0003 and ADR-0004. The feasibility evidence is `docs/spikes/kfake-feasibility.md`.

**Implementation:** Verified. B4 (#62) adds state witnesses: committed offsets, partition offsets and the at-least-frontier guarantee are read from kfake's own state and proven by `StateWitnessContract` against the real sidecar; the log and the atomic guarantee are not advertised (see ADR-0006 section 7). The sidecar advertises only what a contract proves, and the contract suite runs against it end to end (`KfakeBackendContractTest`), including `EndpointsContract` for `cluster.endpoints` (#83) and `TopicsContract` for topic administration (#84). `BrokerLifecycleContract` proves adding and removing a broker (#85); the client-recovery witness (#94) shows an unmodified Java producer and consumer, and franz-go, working through an add and a removal; what kfake cannot model stays out (#91). The topology witnesses are generic contracts: advertised against bound addresses, node-id to address stability, the bootstrap addresses against Metadata, controller continuity, ids of surviving brokers and topic ids through other topics and broker changes, and what kfake cannot do is asserted unadvertised and refused (#55). The Docker-network witness (`DockerReachabilityWitness`, `./gradlew :kestrel-tests:kfake-backend:dockerWitness`, opt-in because it needs a Docker daemon, and failing rather than skipping without one) shows an unmodified Apache Kafka client and an unmodified franz-go client in a container network using the advertised addresses, and the loopback-only control plane refusing that network on the host address. Not done from #55: expanding the partitions of a topic, which kfake cannot do outside the request path (#90).

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively, with one intentional exception: `ReturnError` on an `acks=0` Produce is to stop being executed as a disconnect (ADR-0015 section 8). That change is not in effect yet: this ADR remains authoritative until #56 implements it and amends this ADR.

## Context

Until #36 there was no process that started a kfake cluster, served the control protocol, armed rules, applied faults or reported what a cluster presents. The spike showed what kfake can do through its public API; the Java side had a gRPC adapter checked only against a Java host of the protocol. This ADR records what the Go sidecar is, what it advertises and why, and the decisions that were not obvious.

## Decision

### Shape

`cmd/kestrel-kfake` is a sidecar that serves `KestrelControl` and hosts **one kfake cluster per session**, many sessions per process. It listens on a loopback address only and refuses any other: the control plane has no authentication or TLS (ADR-0010). It prints `listening <address>` when ready so a launcher can read the port it was given.

| Package | Role | Imports |
|---|---|---|
| `adapter/capability` | what the backend advertises and what a rule needs, as exact capability ids | nothing external |
| `adapter/cluster` | one kfake cluster: broker count, topics, Kafka target, the executor control, the effective profile | kfake, franz-go |
| `adapter/requestmatch`, `adapter/recorder`, `adapter/observe` | request identity and counting, the event recorder, recording of engine activity (ADR-0005, ADR-0006) | kfake (requestmatch only) |
| `adapter/session` | a session: cluster, recorder, armed rules; the registry that owns session lifecycle | none of the above externals |
| `adapter/control` | the gRPC service and all translation to and from the generated wire types | generated wire, gRPC |

`adapter/cluster` also holds the transport view (ADR-0013): a wrapper over the kfake listener, installed at creation, that sees frames, responses and closes.

Import rules are tests, not conventions (`internal/boundaries`): production code never imports the spike packages (#12), only `adapter/cluster` and `adapter/requestmatch` import kfake or franz-go, and only `adapter/control` imports the generated types.

### Capabilities: advertised only when proven

The backend advertises `fault.arming`, `observation.events` and the event types it records (`rule-armed`, `request-observed`, `rule-matched`, `fault-applied`, and, since the transport view of [ADR-0013](0013-kfake-transport-view.md) (#45), `response-written` and `connection-closed`), `cluster.mutation` and `cluster.mutation.move-leader`, `cluster.endpoints`, `cluster.topic.config`, `cluster.topic.auto-create`, `cluster.mutation.create-topic` and `cluster.mutation.delete-topic` (below), and the qualified fault ids it can honor: **before apply, on Produce**: `fault.before-apply.error.api-0.code-{-1,3,6,7,10}`, `fault.before-apply.disconnect.api-0`, `fault.observe.api-0`, and **after apply**, `fault.after-apply-before-response.disconnect.api-0` (the acknowledgment of an applied Produce is lost; ADR-0013). Every one has a registered contract: the existing arming and observation contracts, a new `ClusterMutationContract`, which proves `cluster.mutation.move-leader` alone (the move is read from the cluster the way a client reads it), and a `MutationCapabilityContract`, which proves the general `cluster.mutation` as an operation-neutral port: some kind is advertised with it, a kind is never advertised without it, and a kind that is not advertised is refused naming its capability (a backend that only deletes topics passes the suite), and a new `FaultExecutionContract`, which builds the rule each advertised `fault.*` id names, arms it, makes an unmodified Kafka client produce, and checks what the id promises (the client is told that error code, or its connection is lost, and the fault is recorded at that phase, caused by its match; the rule fires once). The qualified family is covered by one contract that fails for an id it cannot build a rule from, so it is never an open door.

### Endpoints: what the brokers bind and what they advertise (#83)

`ClusterSpecification` carries `BrokerEndpoints`: a **bind host** (an IP address, the interface the sockets open on), an **advertised host** (what Metadata hands out; a name or an IPv4 address) and an optional **base port** that pins broker `i` to `basePort + i`. The default is loopback on ports the backend picks, and a scenario whose cluster asks for anything else derives the capability `cluster.endpoints`, so a backend that does not advertise it answers `Unsupported`. kfake reports `Listener.Addr()` in Metadata and in `ListenAddrs()`, so the transport's `ListenFn` wrapper binds the bind host and reports the advertised host on the bound port. kfake creates its listeners in node order, which is what makes the node id to address mapping deterministic with pinned ports. The sidecar's own probes (the API versions a session presents) dial the bind host, or the loopback of its own family for a wildcard (`::1` for `::`, `127.0.0.1` for `0.0.0.0`), never the advertised name, which need not resolve from the sidecar. A port that is already in use fails the start and kfake releases the listeners it had opened; closing a session releases its ports.

Kestrel takes the advertised host from the caller and never discovers it: which host a container can reach (a Docker gateway, `host.docker.internal`, a DNS indirection) is the consumer's knowledge and stays out of the core. The data plane may bind any interface; the control plane stays loopback-only and `requireLoopback` is tested, so a wildcard data-plane bind does not widen it. A non-loopback control plane remains the open question of ADR-0010.

Not advertised, and refused when asked (`CapabilityMissing` with exactly the missing ids, never a no-op): before-send faults, after-apply error answers, rule-triggered mutations, and state inspection (not carried by protocol version 1). Whether a fault was applied before or after the request was applied is something only a consumer can see: the after-apply contract (`AfterApplyFaultContract`) reads the log, and the sidecar Go tests check that a fault before apply leaves no record.

### Topic administration (#84)

A topic is created and deleted through kfake's own `CreateTopic` and `DeleteTopic`, which run the code of the request handlers **outside the request path**: no engine counts them, no rule can fault them, nothing is recorded for them. That is what keeps the trace to the system under test's traffic. Three things are asked for and proven by `TopicsContract`, each read the way a client reads it (an unmodified Java `Admin` and producer):

- `cluster.topic.config`: `TopicSpec` carries Kafka topic configurations, at startup or in a create. A topic with any derives the capability; kfake reports them back through DescribeConfigs. A topic without configs is seeded as before.
- `cluster.topic.auto-create`: `ClusterSpecification.autoCreation` (off by default, with the partition count) lets a request for an unknown topic create it, but only for a client that allows it, as Kafka does. Turning it on derives the capability; off is the default and never creates.
- `cluster.mutation.create-topic` and `cluster.mutation.delete-topic`: `ClusterMutation.CreateTopic`, `DeleteTopic` and `ExpandPartitions` are modelled once as mutations, so a rule can trigger them like a leader move. A topic that already exists or does not exist is an error, never a no-op. A topic deleted and created again has a new topic id, which the contract checks; ids are stable across reads and distinct per topic.

**`cluster.mutation.expand-partitions` is not advertised.** kfake has no public way to add partitions; its CreatePartitions handler is reachable only as a request, and sending one from the sidecar would pass through the engine, where it would be recorded, counted for occurrences and open to faults like a client's. The mutation exists in the domain and the protocol, the sidecar answers it with the missing capability id, and `TopicsContract` refuses an unadvertised operation and proves an advertised one, so the capability appears the day a backend can honour it. Upstream kfake exposing a direct call would be enough. See ADR-0018 (proposed) for the route.

### Broker lifecycle (#85)

A broker joins or leaves for good: `ClusterMutation.AddBroker` (the next id, or one the caller names) and `RemoveBroker`, capabilities `cluster.mutation.add-broker` and `cluster.mutation.remove-broker`, proven by `BrokerLifecycleContract` with an unmodified Java `Admin` reading the brokers and the controller, and a plain socket trying a removed broker. The simulated topology is **simulated**: it is kfake's list of nodes, not a real broker's lifecycle. What the sidecar adds to kfake, because the contract found it missing:

- **A removed broker stops serving.** `RemoveNode` closes only the listener, so a client already connected would be served by a broker that no longer exists. The transport ends every connection accepted on that broker's listener, and records it as `ConnectionClosed` with the reason `BROKER_REMOVED`, never as the client's (`PEER`) or a fault's: no false evidence of what happened. No event is the proof of a lifecycle change; the brokers a client reads are.
- **The controller is never one that is gone.** kfake fixes the controller at start (the last broker) and keeps naming it in Metadata after it is removed. The sidecar refuses to remove it, as it refuses an unknown broker and the last one (errors, never no-ops), so the controller a client reads is always a broker of the cluster, through adds and removals. Electing another controller needs a kfake call that does not exist; it is a follow-up (#91). See ADR-0018 (proposed).
- **Leaders move.** kfake reassigns the leader of every partition at random whenever a node joins or leaves, so a scenario and the contract assume nothing about a leader across a change. Brokers keep their ids; a new broker takes the highest id plus one, and with a base port it listens on `basePort + id`.

**The clients keep working** (#94). A producer and a consumer that are in the middle of working are not disturbed beyond what a client retries: `ClientRecoveryTest` runs an unmodified Java idempotent producer (`acks=all`) and a consumer over a topic with more partitions than brokers, adds a broker and removes a non-controller one under them, and requires records *sent after the change* to be acknowledged and read, with the log read afterwards by a fresh consumer holding every acknowledged record once. The franz-go witness is the same in Go (`adapter/cluster/recovery_test.go`, against the cluster and its transport, not through the control protocol). Both synchronise on what the clients have done and use their timeout only as the bound on failure; neither assumes a leader stays put. Running a live workload through a removal found a race in the transport: kfake reads a request off a connection before the loop handles it, so a connection closed by the removal in between left a request no live connection held, and the recorder failed closed for the whole session. The request is now attributed to the frame of the closed connection, whether its bytes were collected before the close or just after it (the wrapper reads and collects in two steps), only when no live connection holds it, and to one request only; any further unattributable request still fails closed. Its response, which finds the connection gone, is not a defect. Frames of closed connections are never evicted: the set has an explicit capacity (4096), and exceeding it fails the session with a defect that says so. A client leaving at the wrong moment hit the same race.

Not advertised, because kfake cannot model it: a broker that is unavailable and comes back with its state, a graceful or an abrupt restart, and removing the controller. They are not in the domain either, so nothing can ask for one and be ignored (#91).

### Fault execution

A rule is armed through the request-matching engine and its occurrence is counted in kfake's one request loop. The engine's control is registered first, so a request is observed and counted before anything acts on it. A second control, the **executor**, is registered after it for Produce and turns what the engine just matched into what happens to the request: answer with an error code (a response is built for every entity of the request; the request is not applied) or close the connection (not applied). Both run in the same turn of the loop, so the action is atomic with the request, at the phase the rule names (ADR-0003). `FaultApplied` is recorded as the action takes effect, caused by the `RuleMatched` event of that match, whose sequence the observer now hands to the rule's action.

An error fault on a Produce with `acks=0` is **executed and recorded as a disconnect**: that request has no response, so an error cannot be delivered and an unsolicited frame would desynchronise the client. `FaultApplied.actionKind` is `disconnect` there, because it names the action actually taken (ADR-0006), not the one the rule asked for. The request is not applied either way.

**One fault applies to a request.** If two fault rules match the same request, the first to match is applied; the other is recorded as matched and applies nothing, which is visible in the stream rather than silent.

### Sessions

The registry implements the ownership of ADR-0010 under real concurrency (it is tested with the race detector, with starts and closes of one id racing in every order):

- Start is idempotent per id; a concurrent start waits for the one in progress.
- Close is valid in any state, returns only once the session is released (also for a close that raced another), and remembers the id, so a start that arrives later is `ABORTED` and provisions nothing.
- A session belongs to the control **connection** that started it: when the connection ends, its sessions are released, so a client that disappeared cannot leave a cluster running. The cost is stated: a gRPC channel that reconnects (a network blip, a keepalive timeout) loses the sessions of the connection it dropped, later calls on them are `NOT_FOUND`, and a retried start of the same id is `ABORTED` because the id is closed for good. A client sees that as a failure, never as a silent loss; the Java adapter does not recreate a session behind the caller. A start whose caller has already gone when it is admitted is released too, so the narrow window between accepting a call and registering its session cannot leak a cluster.
- Closed ids are remembered for the life of the process, because a start can arrive arbitrarily late. The memory is bounded by **failing closed**: past a limit (default one million) new ids are refused (`RESOURCE_EXHAUSTED`), and the limit on what is remembered is unconditional: at most that many closed ids are remembered, whether they were sessions or ids that never existed, and sessions are released either way. Once the limit is reached every id the registry is not already running is refused, remembered or not, so an id that was not remembered cannot be started late. A closed id is therefore refused with `ABORTED` while it is remembered and with `RESOURCE_EXHAUSTED` after the limit; both mean it is never started, and a client treats both as the end of that session. A remembered id never becomes startable again to make room.
- A start of an id whose session belongs to **another connection** is refused (`ALREADY_EXISTS`): idempotent retries are for the owning connection. Answering another connection with success would hand it a session the owner's cleanup is about to release; a reconnecting client must start a new session.

### Credit allows some prefetch

Credit is bounded, not instantaneous: the backend may be up to the credit granted ahead of what the subscriber has consumed, so the recorder and the subscriber do not advance at the same instant. That is acceptable because the replay, backpressure and loss contracts hold: nothing is sent without credit, and a subscriber that stops asking falls behind retention and fails at the evicted event.

### Compatibility (ADR-0007)

A session asks its own brokers for their API versions before observation starts (so the probe never appears in the session's events), and reports that as the effective profile. The promise made before provisioning is what a throwaway cluster for the same Kafka target presents, so promise and effective profile can differ only if kfake behaves differently between two identical starts. A release kfake cannot present is `Unsupported` at resolution, preflight and start. The profile lists API ranges only; no feature is claimed, so every feature stays unknown.

### Observation flow control is credit, not byte windows

ADR-0010 originally said a backend relays one event per demand while the stream is ready. Against the real backend that did not hold: HTTP/2 flow control is measured in bytes, so a slow subscriber of small events is buffered by the transport and never lags past retention; the in-process transport used until now credits per message and hid it. The backend contract (a subscriber that falls behind fails at the evicted event; closing never completes a stream that missed events) failed against the sidecar for exactly this reason.

`Observe` is therefore bidirectional: the client sends `start`, then `credit` as its subscriber requests events, and the backend takes an event from its recorder only against credit. That makes the guarantee true over any transport. Credit is cumulative, saturates, and zero or out-of-order credit is a protocol violation. ADR-0010 is updated.

### Go bindings are generated, never checked in

Gradle (`:kestrel-backends:kfake:generateGoWire`) compiles `kestrel-protocol` for Go with the same pinned `protoc` the Java adapter uses and with `protoc-gen-go` and `protoc-gen-go-grpc` built from the versions pinned as `tool` directives in `go.mod`, into the git-ignored `internal/wire`. Nothing is installed, nothing generated is committed, and CI (the Go job and the Gradle job) generates from a clean checkout. The Go job therefore needs a JDK, and the Gradle job needs Go: the sidecar is built and launched by the Java contract tests.

### The spike (#12)

The spike packages stay as backend-local tests and a canary for kfake behavior until production tests replace them; they are isolated by the import test above, and nothing in production imports `spike/transportfault`.

## Alternatives considered

- **Weaken the observation contract for a networked backend.** Rejected: the contract encodes a guarantee scenarios rely on (a lost event is never concealed). Moving the guarantee into the protocol is the fix.
- **Check in the generated Go.** Simplest for `go build`, but it contradicts the rule that nothing generated is committed and invites drift from the schema.
- **Advertise fault ids by family without per-id proof.** Rejected: that is the over-claiming the honesty check exists to prevent.
- **Release a session only when the client asks.** A lost control connection would leak the cluster; ownership by connection is the cheapest guarantee that holds when the client is gone.
- **Evict old closed ids to bound memory.** Rejected: an evicted id could be recreated by a late start. Failing closed bounds the memory without that.

## Consequences

- An unmodified Kafka client can produce through a kfake-backed session, with a deterministic fault applied to one request and the events observed, through the Java core's ports.
- The backend contract suite runs against the real sidecar through the gRPC adapter; the suite grew a mutation contract, a fault-execution contract, and a way for a real client's handshake traffic to precede the request under test.
- The build needs Go as well as a JDK.
- What a scenario can ask of this backend is exactly its advertised ids; a scenario needing more is `Unsupported`, with the missing ids named.

## Open questions

- The rest of the transport layer: before-send faults and after-apply error answers, each with its own contract; a second Kafka client for the wrapper; and the upstream kfake extension of #7 (ADR-0013).
- Rule-triggered mutations (`fault.<phase>.mutation...`) and further APIs beyond Produce.
- Process lifecycle and launching the sidecar from the Java side (#30, #31).
- Other Kafka clients against the same contracts (only the Apache Java client is used so far).
