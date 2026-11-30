# Cross-client matrix (S10a, D10a-01 to D10a-05, D6-06)

Status: a record of what is exercised today, not a promise. Written 2026-11-21 from the test sources; the test names were re-checked against the tree on 2026-11-26.

## What the matrix is, and is not

KESTREL drives the kfake backend with two unmodified Kafka clients that exist in this repository's build:

- **Java**: Apache Kafka's own client (`kafka-clients`), in the Java contract suites (`kestrel-tests/backend-contract` run by `kestrel-tests/kfake-backend` against the real sidecar) and in the consumer acceptance.
- **franz-go** (`github.com/twmb/franz-go`, the library kfake itself is written for): in the sidecar's own Go tests (`kestrel-backends/kfake/adapter/...`) and in the Go side of the shared remote contract (`kestrel-tests/remote-go/conformance`, against a real host over the real sidecar).

It is **parallel evidence, not one contract run twice.** The Java capability contracts (`HoldContract`, `StateWitnessContract`, ...) are written once and run with the Java client; the franz-go tests are separate tests of the same behaviour, written in Go, with their own assertions. No single assertion body is executed with both clients. The only rows executed by two implementations under the same id are the remote rows of `contracts.tsv`, and there the two sides differ in their host (Java: a scripted backend; Go: the real sidecar) as well as in their client. So a cell below says "this behaviour has a test driven by this client", never "the same test passed with both".

**One exception, narrow and real (added 2026-11-22):** the *cross-client scenario*. `kestrel-tests/remote-go/contracts/cross-client.textproto` is a single remote `ScenarioDefinition` (a retriable Produce error armed before apply, three assertions: at least two Produces observed, the fault applied exactly once, recovery within 30 s). The Go suite (`conformance/crossclient_test.go`, franz-go) and the Java suite (`kestrel-tests/kfake-backend`, `CrossClientScenarioTest`, an unmodified `kafka-clients` producer) each read that file, add only the sidecar executable, run it as an external-workload run against the **same kind of host over the real sidecar**, and require the same outcome: the run PASSED and the same three assertions passed. Both runs report the same definition digest (`sha-256:768cd168...`), because the host fingerprints the meaning of the definition, which is the evidence that the same scenario ran. What is shared is the definition and its assertions, judged by the host's one engine; the clients' own code is of course separate, and the file is the one place the assertions live. It covers this one behaviour (recovery from a retriable Produce error), not the matrix; every other cell below is still parallel evidence.

A client that is not in the build (librdkafka and its wrappers, the Python and Node clients, the Kafka Streams and Connect runtimes) has **no evidence at all**, and none is claimed. Real Kafka is compared only for two fault-free baselines and an opt-in witness (see below); it is not a second broker for the matrix.

## The matrix

`J` = a Java client test drives it, `G` = a franz-go test drives it, `-` = no client-driven test (a raw socket or a scripted double, or nothing).

| Behaviour (ids) | Java client | franz-go | Notes |
|---|---|---|---|
| Produce request faults: error, disconnect, observe (D5a, D2-02) | J (`FaultExecutionContract`, `FaultArmingContract`) | G (`control/server_test.go`, remote C42, C43) | |
| Loss of an applied Produce's acknowledgment (D2, ADR-0013) | J (`AfterApplyFaultContract`, `LostAcknowledgmentRecoveryTest`) | G (`control/transport_test.go`, `cluster/recovery_test.go`) | the client's recovery differs by library and is the point |
| OffsetCommit faults by group (D5a-01) | J (`OffsetCommitFaultContract`) | G (`control/offsetcommit_test.go`) | |
| Holds and withholds, release, discard on loss (D3-12, D2-05, D2-10) | J (`HoldContract`) | G (`control/hold_test.go`, remote C56 to C70, C113) | |
| Connection reset (D2-03) | J (`ConnectionFaultContract`, raw socket for the RST) | G (`control/reset_test.go`, remote C114) | |
| Refuse, stop-reading, stall, blackhole (D2-01, D2-04 to D2-08) | - (raw socket in `RawConnectionTraffic`) | - (`control/refuse_test.go` uses a raw socket) | by design: a client library retries and hides the wire behaviour |
| Observation events and typed fields (D7, ADR-0006) | J (`ObservationContract`) | G (`observe/observer_test.go`, `requestmatch/engine_test.go`) | |
| State witnesses: offsets, committed offsets, last stable offset (D5b) | J (`StateWitnessContract`, `TransactionVisibilityContract`) | G (`control/state_test.go`, remote C24, C110) | |
| Group state and lifecycle (D4) | J (`GroupStateContract`, `GroupLifecycleContract`) | G (remote C105, C109 on the wire; no sidecar-level franz-go group lifecycle contract) | |
| Transactions: fault answers, visibility, ambiguity (D3) | J (`TransactionFaultContract`, `TransactionVisibilityContract`, `TransactionAmbiguityContract`) | G (remote C110: a transactional producer commit and abort) | the typed-answers table is tested with raw requests (`cluster/transaction_answer_test.go`), not a client |
| Broker add and remove, endpoints, topics (D1) | J (`BrokerLifecycleContract`, `EndpointsContract`, `TopicsContract`, `ClientRecoveryTest`) | G (`cluster/recovery_test.go`, `cluster/endpoints_test.go`, `cluster/topics_test.go`) | |
| TLS on the data plane (D6-07) | J (`TlsContract`) | G (`cluster/tls_visibility_test.go`) | |
| SASL (PLAIN, SCRAM) and ACLs (D6-09 to D6-11) | J (`SecurityContract`) | G (`cluster/sasl_answers_test.go`; no ACL test with franz-go) | |
| Reachability on a container network | J (`DockerReachabilityWitness`) | G (`cluster/docker_probe_test.go`) | the opt-in `docker-witness` job |
| Remote consumer API (host, sessions, faults, scenario runs) | J (`HostContractTest`, scripted backend) | G (`conformance`, real sidecar) | the same ids in both suites |

## What is not covered, and why

- **No other client library.** D10a-01 to D10a-05 asked for more than the two clients available; nothing installable by the build exists for a third, and nothing is claimed.
- **Flexible headers and per-version applicability across clients (D6-04, D6-05)** are exercised only as far as the two clients negotiate; neither is driven to older or newer protocol versions on purpose. Not verified.
- **Real Kafka (D10a-06, D10a-07)** is covered only in part: two fault-free baselines (`produce.acked-durable`, `txn.commit-abort-visibility`) are reproduced against Apache Kafka 3.9.0 (`docs/conformance/`, ADR-0009), and the opt-in `realKafkaConformance` witness compares hand-written answers and a few client scenarios. No fault scenario and no KESTREL scenario outcome is compared, and `real-kafka-conformance` stays partial (#26) and is not a release condition. Every other "verified" here is about kfake and what a client does against it.
- **A same-assertion run with both clients** (one contract body, a client factory) was not built: it would need the Java contracts' traffic classes ported to Go or the reverse, which is a rewrite, not a run.
