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
leaves or is replaced is the substance of ORKA's controller scenarios (ask 10). Reporting another controller in Metadata by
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
