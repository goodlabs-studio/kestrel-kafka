# KESTREL patches to kfake

This directory is `github.com/twmb/franz-go/pkg/kfake` at the pseudo-version
`v0.0.0-20261109062748-d6ea02a174bc` (franz-go v1.22.3), without its tests, resolved by a `replace` in
`kestrel-backends/kfake/go.mod`. The BSD-3-Clause licence of the upstream module is kept in `LICENSE`
(Copyright 2020, Travis Bischel). ADR-0018 ("Fork discipline" and the amendment of 2026-11-24) governs it: the patch set is
no longer capped (the owner removed the cap of three on 2026-11-25: small, generic, maintainable instrumentation is preferred to a transport workaround where it lowers the total complexity); each patch says why it is not offered upstream, is documented here and regression-tested, and the set is rebased onto a newer upstream
commit or withdrawn.

Every hunk is marked `KESTREL patch N` in the source.

## Patch 1: a connection its owner vouches for (`acl.go`, `client_conn.go`, `cluster.go`)

**Why.** kfake authenticates a connection with SASL and authorises it with ACLs, and keeps both in state no caller can
reach. The backend must administer security state that exists only as a Kafka request (`AlterUserScramCredentials`, so a test
can rotate a credential at runtime) without adding a principal to the cluster, which would change the set of principals the
test configured, and without a credential an external client could use. The backend's own in-process connection
(`adapter/cluster/own.go`) therefore needs to be one kfake does not ask for credentials.

**What.** An accepted `net.Conn` that has the method `KestrelTrusted() bool` and returns true starts with SASL complete and
is allowed every ACL check. It has no user, so it is never a principal: nothing is added to the SASL users, the superusers or
the ACLs, and the credential stores are kfake's own, not an overlay. A connection from a socket is never trusted: only the
sidecar's wrapper implements the method, and only for a connection it created itself in process.

**Upstream.** Not offered: an internal-trust hook in a simulator's accept path is specific to this framework, and nobody has
been asked.

## Patch 2: choose the controller (`cluster.go`)

**Why.** kfake picks its controller when the cluster starts (the last node) and has no way to name another, and a controller that
leaves or is replaced is the substance of a proxy's controller scenarios. Reporting another controller in Metadata by
rewriting the answer would be a claim about a cluster that did not change, so the selection must be the cluster's own.

**What.** `Cluster.SetController(nodeID)` runs in the cluster's loop, like `MoveTopicPartition`, and sets the controller to the
node. Everything kfake keys on the controller then follows natively: the controller id in Metadata and DescribeCluster, the broker
that serves CreateTopics, DeleteTopics, CreatePartitions and AlterUserScramCredentials, and NOT_CONTROLLER from the others. An
unknown node is an error and nothing changes.

**Upstream.** A natural small proposal (a public call beside `AddNode` and `RemoveNode`); not offered, nobody has been asked.

## Patch 3: the identity kfake gave a request (`cluster.go`)

**Why.** A control function is handed a decoded request, which holds neither the connection it was read from nor the correlation id
and client id of its header. The transport therefore reconstructed which frame a request was from a digest of its body, which cannot
tell two byte-identical requests of two connections apart: two consumers reading one partition from one position sent the same first
Fetch, the transport failed closed, and ApiVersions and Metadata had to be tolerated as "ambiguous" and recorded as unattributed
(#71, #94; the intermittent `HeartbeatFaultContract` failure of 2026-11-25 was exactly this). The identity existed natively and was
discarded at the processing boundary.

**What.** `Cluster.CurrentRequest() (RequestInfo, bool)`, valid like `CurrentNode` only inside a control function, returns the
`net.Conn` the request was read from (the very value the cluster's listener returned, so a listener that wraps its connections gets
its own wrapper back), `Seq` (the number of requests kfake had read from that connection before this one), the correlation id and the
client id of the header, and the receiving node. It is set and cleared next to `currentBroker` at every place kfake sets that.

**Used by.** `adapter/cluster/transport.go` `stage`: the frame of the connection at that position is the request, and a frame that
does not agree (another API, version or correlation id) is a defect. Nothing is inferred from a body, nothing is tolerated as
ambiguous, and byte-identical concurrent requests of separate connections are attributed exactly (`TestSimultaneousIdentical
RequestsOfSeparateConnectionsAreAllAttributedExactly`, ApiVersions and Fetch; its negative control, the old attribution, fails it).

**Upstream.** A natural small proposal (a public accessor beside `CurrentNode`); not offered, nobody has been asked.

## Patch 4: move one key's coordinator (`cluster.go`, `groups.go`)

**Why.** kfake derives the coordinator of every group and transactional id from one generation counter, so `RehashCoordinators` re-keys all of them and nothing can move one. A proxy's coordinator scenarios (a move after the Nth Heartbeat, TxnOffsetCommit or AddPartitionsToTxn, isolated to one group) need the move of one key with a destination and no other key moving; rehashing until the key moved is neither isolated (other groups see every intermediate generation) nor atomic. Rewriting FindCoordinator answers would claim a coordinator that the cluster did not change (ADR-0015 section 5).

**What.** `Cluster.SetCoordinator(key, node)` runs in the cluster's loop and records the node for the key; `coordinator(key)` consults that record first and falls back to the hash when the node has left the cluster (the stale record is dropped). Everything keyed on the coordinator then follows natively: FindCoordinator, the NOT_COORDINATOR of the other brokers, the group and transaction state machines. `RehashCoordinators` forgets every chosen coordinator, as it re-keys every key. An unknown node is an error and nothing changes. The group state itself is not moved (kfake keeps it in one place).

**Two namespaces (R09, 2026-11-26).** The chosen coordinators are kept per kind (`coordKey{txn, id}`): `SetCoordinator` and `CoordinatorFor` are the group's, `SetTransactionCoordinator` and `TransactionCoordinatorFor` the transactional id's, and FindCoordinator key type 1 and the transaction APIs read the transaction namespace, so a group and a transactional id of one name no longer move together. The hash of an unmoved key is unchanged (equal names still hash alike).

**Used by.** `adapter/cluster/cluster.go` `MoveCoordinator`, regression tests `adapter/control/coordinator_move_test.go`, `adapter/control/coordinator_namespace_test.go` and the contract `CoordinatorMoveContract`.

**Upstream.** A natural small proposal (a public call beside `RehashCoordinators`); not offered, nobody has been asked.

## Patch 5: give a parked Fetch to the controls that ask for it again (`cluster.go`, `client_conn.go`)

**Why.** kfake parks a long-poll Fetch until data arrives or its wait ends, and a control function is given a request once: the controls already given it are skipped when it wakes. A rule armed while a Fetch is parked therefore never saw it, and the answer formed when the data arrives is the genuine one. A proxy's session scenarios (a rule armed while a consumer long-polls, then a record produced) need the broker's answer to *that* Fetch to be the rule's error, which kfake's own native fault check gives by accident (it is created lazily, and is still empty when the request first passes). A transport workaround would have to rewrite the answer after kfake had formed it (a second source of truth for what a Fetch answered); the instrumentation is two small calls.

**What.** `Cluster.ControlKeyOnWake(key, fn)` registers a control like `ControlKey` that is also given a parked Fetch again when it wakes, before the Fetch is completed (the controls registered with `ControlKey` are not: they have had the request). `Cluster.Woken()`, valid inside a control, says whether the call is that second one, and `Cluster.WokenPeerGone()` whether the Fetch's client connection has ended by then. The wake path of the request loop marks the request woken and forgets only the on-wake controls it had been given. A control that answers a woken Fetch answers the request instead of the data, which stays in the log.

**Used by.** `adapter/requestmatch` (`Engine.observeWake`, for the rules that asked and were armed after the request arrived) and the executor of Fetch (`adapter/cluster` `Execute`). Regression tests `adapter/control/pending_fetch_test.go` (the stimulus with and without the flag, and a rule armed before the Fetch) and `PendingRequestContract` against the sidecar.

**Upstream.** A natural small proposal (a registration beside `ControlKey` and a predicate beside `CurrentNode`); not offered, nobody has been asked.


## Patch 6: a connection its owner opens for a principal that already authenticated (`acl.go`, `client_conn.go`, `cluster.go`)

**Why.** A control function runs before kfake's SASL admission and the ACL checks, and a request a control answers is never checked
by either. The backend's controller delegation (ADR-0015 amendment) answers a controller request that reached a broker that is not
the controller by putting a copy to the controller on its own trusted connection (patch 1), so any client, authenticated or not,
authorised or not, changed the cluster through any broker but the controller (pre-merge review R01, 2026-11-26). A broker that
forwards a request (KIP-590) forwards the client's principal, and the controller authorises it; kfake had no way to say whose request
a connection carried.

**What.** `RequestInfo` (patch 3) gains `Authenticated` (SASL is off, or the connection completed it), `User` and `Host` (the principal
and the client host its ACLs are checked against). An accepted `net.Conn` that has the method `KestrelPrincipal() (user, host string,
ok bool)` and returns ok starts with SASL complete, with that user, and its ACL checks use that host; it is **not** trusted, so every ACL
check (and the superuser rule) applies to it exactly as to the principal's own connection. A connection from a socket never has the
method: only the sidecar's wrapper does, and only for a connection it created itself in process, from the identity a client's
connection had completed.

**Used by.** `adapter/cluster/delegation.go`: a request of a connection that has not authenticated is left to kfake's admission (it is
not delegated); the delegated copy acts for the client's principal, so the controller answers its genuine authorisation error and
changes nothing for a principal that may not. Regression tests `adapter/cluster/delegation_auth_test.go`.

**Upstream.** Not offered: an acting-principal connection is specific to a framework that puts requests to its own cluster.


## Patch 7: the protocol kfake holds for a group (`group_info.go`)

**Why.** `GroupInfo` did not say whether a group is classic or consumer-protocol (KIP-848), so the state witness inferred it from the
requests that reached the cluster, and a ConsumerGroupHeartbeat kfake rejected (a classic group with active members) was taken for a
change of protocol (pre-merge review R03, 2026-11-26). A witness that guesses is not a witness.

**What.** `GroupInfo.Type` is `g.typ` (`classic` or `consumer`; a share group is `share`), the field kfake itself switches on.

**Used by.** `adapter/cluster/state.go` `GroupState`; the inference (`groupProtocols`) is deleted. Regression test
`adapter/cluster/group_protocol_native_test.go` (a rejected heartbeat leaves a classic group classic).

**Upstream.** A natural small proposal (a field of an exported snapshot); not offered, nobody has been asked.


## Patch 8: an administrative call reports whether it ran, and does not wait for a loop that has stopped (`cluster.go`, `topic_lifecycle.go`, `group_info.go`)

**Why.** Every call that reads or changes kfake's state is handed to its request loop through an unbuffered channel and waited for. A
loop that has stopped never takes it, so the caller waited for ever: a state read that timed out (or raced the release of the cluster) kept
its goroutine blocked after the cluster was gone, and a read the loop never ran could not be told from an answer (pre-merge review R10,
2026-11-26).

**What: one execution contract at the native boundary.** `admin` returns whether its function was executed: `nil` means the loop took it
and ran it to its end (the wait for a taken function is unchanged), `ErrStopped` means the cluster had been told to stop and the function
was **not** run, so nothing it would change changed. There is no third answer inside kfake (the loop either took the function or it did
not); "unresolved" exists only above kfake, as the adapter's `ErrUnavailable` for a state read that timed out. Every exported mutator
returns it: `MoveTopicPartition`, `SetController`, `SetCoordinator`/`SetTransactionCoordinator`, `AddNode`, `RemoveNode`, `CreateTopic`,
`DeleteTopic`, `DeleteRecords`, and (they returned nothing before) `RehashCoordinators`, `ShufflePartitionLeaders`, `SetFollowers`,
`Compact`, `ApplyRetention`, `SetGroupConfigs`; `RehashCoordinators` rekeys inside the loop, so a call that did not run did not rekey.
The readers (`LeaderFor`, `GroupInfo`, `TopicInfo`, `PartitionInfo`...) return values and cannot say; the adapter checks `Done()` after
them. `Done()` is closed when the cluster is told to stop: it is **not** proof that the loop has returned or that a function it had taken
has finished, and nothing here claims that.

**In the adapter.** `native(err)` maps `ErrStopped` to `ErrClosed` for every mutator (before any other classification: a leader move on a
stopped loop is not a "not found"), `read` checks `Done()` after it, and the session methods return it. State reads are admitted through
`MaxPendingStateReads` (8) slots: a read waiting for a loop that is alive but does not answer holds its slot until the loop answers (kfake
cannot cancel a call it has not taken), so repeated timed-out reads cannot accumulate goroutines; reads that cannot be admitted within
`StateReadTimeout` are `ErrUnavailable` and start no work.

**Used by.** `adapter/cluster/cluster.go`, `state.go`, `adapter/session/session.go`. Regression tests
`adapter/cluster/state_read_lifecycle_test.go` (every mutator of a stopped loop errors, never succeeds silently; reads of a stopped loop
leave no goroutine; bounded admission under a stall).

**Upstream.** A natural small proposal (an `admin` that selects on the cluster's own `die`); not offered, nobody has been asked.

## Patch 9: OffsetFetch of a group that has never committed (`groups.go`)

**Why.** kfake answered OffsetFetch for a group it has no state for with `GROUP_ID_NOT_FOUND`. Apache Kafka 3.9.2 answers that request with no error and a committed offset of -1 on each requested partition (an all-offsets fetch returns no topics). kafka-clients 3.9.2 treats `GROUP_ID_NOT_FOUND` on OffsetFetch as fatal, so a manual group consumer's first fetch of a group that has never committed could not run on kfake (#410). Rewriting the answer in the wrapper would keep two sources of truth for what OffsetFetch answered.

**What.** `handleOffsetFetch` no longer answers a missing group with `GROUP_ID_NOT_FOUND`. Coordinator (`NOT_COORDINATOR`) and authorisation (`GROUP_AUTHORIZATION_FAILED`) errors are still decided first. For a group with no state, requested partitions are filled with offset -1, leader epoch -1 and no error; an all-offsets fetch returns no topics. The fetch does not create group state and does not seed a committed offset. Versions 0–1 still have no top-level error, 2–7 keep one for the request, and 8+ keep one per group. Heartbeat, OffsetDelete and the other group APIs still answer `GROUP_ID_NOT_FOUND` for a missing group.

**Used by.** The native OffsetFetch handler. Regression tests `adapter/cluster/offsetfetch_unknown_group_test.go` (unknown-group versions 1, 2, 7, 8 and 9; all-offsets; v9 with a member id; batched v8; a committed offset still returned; `NOT_COORDINATOR` and `GROUP_AUTHORIZATION_FAILED` still genuine; the fetch does not create the group).

**Upstream.** Kafka's OffsetFetch behaviour is what kfake should have answered; not offered, nobody has been asked.

## Provenance, licence and maintenance

**Provenance.** The source is `github.com/twmb/franz-go/pkg/kfake`, pseudo-version `v0.0.0-20261109062748-d6ea02a174bc` (franz-go v1.22.3),
copied without its `_test.go` files. Nothing else was changed except the hunks marked `KESTREL patch N` (grep for it: the patch is only
what the marks enclose). The patches are not offered upstream (each says why), and nobody has been asked.

**Licence.** The upstream licence is BSD-3-Clause, Copyright 2020 Travis Bischel, kept unmodified in `LICENSE` in this directory. It must
stay with the copied files, and any redistribution of the sidecar (`kestrel-backend-kfake-sidecar`) carries it. The patches are KESTREL's own
and are under the licence of this repository; they do not change the upstream terms.

**Who may change this directory.** Only to add, change or withdraw a patch, or to re-vendor, and each of those updates this file, ADR-0018 and
the regression test of the patch in the same change. Never edit an unmarked line.

**Re-vendoring onto a newer upstream commit.**
1. Fetch the upstream module at the new commit (`go mod download github.com/twmb/franz-go/pkg/kfake@<commit>`) and copy its non-test `.go` files and
   `LICENSE` over this directory, in a branch of its own.
2. Reapply each patch: for every `KESTREL patch N` mark of the previous copy, find the same place and restore the hunk (`git diff` against the
   previous copy, filtered to the marked hunks, is the patch). A hunk that no longer applies is rewritten, never dropped silently; a patch the
   new upstream has made unnecessary is withdrawn here and in ADR-0018, and its users move to the upstream call.
3. Update the pseudo-version above and in `kestrel-backends/kfake/go.mod`'s `require` if it changed, and run `go mod tidy`.
4. Run, in this order: `./gradlew :kestrel-backends:kfake:generateGoWire`, then in `kestrel-backends/kfake` `go build ./... && go vet ./... && go test -race ./...`
   (the spike tests are the canary for kfake behaviour), then `./gradlew :kestrel-tests:kfake-backend:test` and `:kestrel-tests:remote-go:goTest`,
   and the opt-in `:kestrel-tests:kfake-backend:realKafkaConformance`: a divergence it pins that has ended, or a new one, is recorded, not hidden.
5. Update `docs/spikes/kfake-feasibility.md` where a verdict changed.

**What proves each patch** (a patch without its test is not merged): patch 1, `adapter/cluster/scram_test.go` and the backend's own-request
tests (a socket connection is never trusted); patch 2, `adapter/cluster/controller_test.go` and `ControllerContract`; patch 3,
`adapter/control/transport_test.go` (`TestSimultaneousIdenticalRequestsOfSeparateConnectionsAreAllAttributedExactly`, with its negative control)
and `adapter/cluster/connection_identity_test.go`; patch 5, `adapter/control/pending_fetch_test.go` and `PendingRequestContract`; patch 6, `adapter/cluster/delegation_auth_test.go`; patch 7, `adapter/cluster/group_protocol_native_test.go`; patch 8, `adapter/cluster/state_read_lifecycle_test.go`; patch 9, `adapter/cluster/offsetfetch_unknown_group_test.go`.

