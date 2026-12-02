# Portable actor workload v1 (candidate)

Implementation increment of the consumer API and portable workload proposals.
Not the final Java API, general composition model, or complete portable workload API.

A concrete remote `ScenarioDefinition.actor_workload` describes one topic, named
native client actors and a finite ordered control lane. Producers can have several
outstanding operations; group members poll concurrently until explicitly closed.
The actor identity is not a broker connection. Every actor must open once and
close once; every asynchronous batch must be joined; partition bindings must be
introduced before use. The operation vocabulary is closed and bounded. This
version supports classic group clients, non-idempotent manual-partition producers,
metadata, assignment and callback observations, asynchronous Produce, readback,
and checkpoints. A native binding evaluates the declared client obligations and
only signals completion after they pass. The host independently evaluates the
backend evidence; actor diagnostics are not a substitute for its verdict.

Actor plans are part of the definition digest, including action order and client
expectations. Clients explicitly negotiate `scenario.actor-workload.v1`; old
catalogue consumers continue receiving the original linear workload definitions.
New step and oracle features are `scenario.await-hold.v1`,
`scenario.assert.group-churn.v1`, and `scenario.assert.partition-window.v1`.
The host validates the concrete definition, actor lifetimes, partition bounds,
checkpoint correspondence and unknown nested actor fields before allocating a run.
Actor v1 currently refuses variants/fragments and structured engine branches.

A checkpoint stops the control lane, not live consumer polls or queued Produce.
Live boundaries may capture witnesses; they cannot be treated as quiescent points
for arming or mutating the backend. `AwaitHold` waits for the backend's actual
fault application without releasing it. `ReleaseHold` retains the existing hold
lifecycle and semantics. This permits explicit synchronization with a held head
request instead of sleeping to guess whether the hold was established. A bounded
negative callback interval is an experimental obligation, not a readiness wait.

## Proving cases

* `consumer.cooperative-member-churn@1`: two classic cooperative members, exact
  partial revocation, disjoint assignment, consumption before/during/after churn.
* `consumer.explicit-member-leave@1`: explicit leave, surviving member and stable
  assignment, observed leave/join/sync, no rediscovery, successful consumption.
* `produce.held-head-pipeline@1`: a held applied head, no early callback, ordered
  completion, high-watermark and exact-log witnesses, bounded Produce count.

The group oracle uses ordered group/topology witnesses and complete typed request
attribution; the partition-window oracle refuses incomplete attribution. These
windows rely on the declared workload boundaries (AT_LEAST_FRONTIER does not
mean an atomic snapshot). No claim is made that all external traffic is paused.

Next capabilities: exact-wire and transaction actors, more general concurrent
operation handles and actor reports in retained remote evidence, explicitly
negotiated external interventions, Java consumer API facade and typed authoring.
Until then, the existing imperative tests remain authoritative for those cases.

The candidate is not runtime-qualified by source inspection. Native direct and
proxy runs and the host/binding tests are required before adoption.
