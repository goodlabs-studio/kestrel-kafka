# ADR-0005: Request identity and occurrence counting

**Status:** Accepted

**Implementation:** Verified. The Go request-matching engine (`adapter/requestmatch`) owns identity and occurrence counting, with its own tests under the race detector.

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively (typed predicates on the request selector); nothing accepted here changes.

## Context

A rule fires on "the Nth matching request" within an `OccurrenceScope`. The kfake spike ([report](../spikes/kfake-feasibility.md)) found a gap between that meaning and what kfake offers natively: `Fault.When` is called once per *entity* a request names, so one Produce request carrying batches for two partitions called it twice. Counting there would count partitions, not requests. The spike also found that recent request versions identify topics by ID, not name.

The observation model (#6) must say which request each event concerns. If it defined request identity separately from rule matching, we would end up reconciling two interpretations of what a Kafka request is.

KESTREL's semantics are authoritative. A backend conforms to them, even when that needs bookkeeping the simulator does not provide. We do not redefine `Occurrence` to match what a simulator happens to count.

## Decision

### What is counted

An occurrence counts **requests**, not the entities inside them.

| Scope | Counted population | A request addressing several partitions |
| --- | --- | --- |
| `CLUSTER` | matching requests across the cluster | counts **once** |
| `BROKER` | matching requests received by each broker, separately | counts **once**, for the broker that received it |
| `TOPIC_PARTITION` | matching requests for each topic-partition, separately | counts **once for each** partition it addresses |

A request matches a selector when its API matches and, if the selector names a topic and optionally a partition, when it addresses at least one matching topic-partition. A selector that does not constrain topic or partition matches by API alone.

A rule fires **once per scope key**: once for the cluster, once per broker, or once per topic-partition. The key is `cluster`, `broker-<node>` or `<topic>-<partition>`. A request that brings two partitions to the Nth occurrence produces one match per partition. Counting starts when the rule is armed; earlier requests are not counted.

A retried request is a new request. The count is taken when a request **arrives** at the backend, not when it completes.

### Request identity

A backend gives every request it handles one identity, assigned **in the order requests reach its request loop**, so identity order equals processing order. A request has an id, its API and version, the broker that received it, and the topic-partitions it addresses. Topic IDs are resolved to names inside the backend; a rule never sees an ID, and the domain contract is unchanged.

Rule matching and the observation model use this same identity. Observers subscribe to the requests the engine sees instead of deriving their own. The kfake transport attributes frames, responses and connections to this identity by the connection and position kfake itself gives each request ([ADR-0013](0013-kfake-transport-view.md), ADR-0018 patch 3), not by comparing request bytes.

### Where it runs

Counting and matching happen **inside the backend, in its request loop, before the request is processed**. A rule's action runs synchronously at the match, which is what makes it atomic with the request. There is no call out of the process on the request path.

### Refusing what cannot match

Arming a rule that could never fire is an error, not a silently inert rule. That covers a selector for an API the backend does not observe at all, and a selector that names a topic, or counts per partition, for an API whose topic-partitions the backend does not know how to read. The set of observed APIs is defined once and used both to register the observing controls and to validate rules, so the two cannot disagree. A rule that cannot fire must not look armed, since an unfired fault could otherwise let a test pass without testing anything.

### kfake mechanism

`adapter/requestmatch` implements this for kfake. It registers an observing control for **each API key** when the cluster is created and before any other control. kfake runs key-specific controls first and skips the catch-all control whenever one of them answers or holds a request, so a catch-all observer, or one registered later, could be hidden by another control. Registered first, the engine sees every request before anything can act on it. The controls only observe; they never handle a request. kfake runs controls one at a time, so counting needs no cross-connection coordination and is deterministic under concurrent connections.

## Consequences

- Scope semantics are fixed and testable independently of kfake: the same scenarios must count the same way on any backend.
- The engine must be installed before any other control and before traffic. A control registered before it could hide requests, and the engine cannot detect that.
- Produce, Fetch and OffsetCommit have topic-partition extraction, and Metadata a topic-only one (below). Other APIs match by API alone and are refused for topic or per-partition rules. An extractor is added when a scenario needs another API (`entitiesOf`).
- A request can also be selected by the consumer group it carries (`Selector.Group`, exact match, for the APIs that carry a group: OffsetCommit, OffsetFetch, FindCoordinator, Heartbeat, JoinGroup, SyncGroup and TxnOffsetCommit; `hasGroup`). The group narrows which requests are counted; it does not change what is counted: an occurrence is still one request, and a commit addressing two partitions is one. A group selector on an API with no group is refused as unmatchable, like a topic selector without entities.
- Every callback receives its own copy of the request, so a subscriber cannot change what a later match or another subscriber sees.
- Identity is assigned at arrival within one cluster. It is not a global id across clusters or restarts.
- A request held by another control has already been counted. That matches "counted on arrival" but means a count can run ahead of what has been processed.
- The observation adapter (#6) builds on the request identity defined here. It does not define a second notion of request. `Subscribe` runs callbacks synchronously in the request loop and is an internal hook, not the observation API: #6 specifies a recorder with bounded buffering, replay and explicit failure on loss, so that observation cannot stall request processing.
- A topic ID that cannot be resolved is carried in its own field (`Entity.UnresolvedTopicID`, with an empty `Topic`), never as a name, and ADR-0006 reports it as an unresolved reference. Only the scope key, which is a label for a counted population, still renders it as `id:<hex>-<partition>`.
- A Metadata request names topics but no partitions (amendment of #56, response patches for consumer scenario G12): a rule may select the Metadata requests that name a topic (`Selector.Topic`, capability `fault.match.api-3.topic`). The request is still the unit that is matched and counted, never the topic: a request that names two topics is one occurrence, a request for every topic names none and is not matched by a rule that names a topic, and a request that names another topic is not counted. A partition, or counting per topic-partition, is refused for Metadata as unmatchable, like a topic selector on an API that names no topics. The topics are used for matching only; the request event carries no entity for them. The same predicate applies, unchanged, to the administrative topic requests (CreateTopics 19, DeleteTopics 20, CreatePartitions 37; amendment of #58): the request is still the unit, so a request that names several topics is one occurrence and an error action applies to the whole request, not only to the selected topic; DeleteTopics names a topic by name (v0-v5) or by name or id (v6+), an id is resolved from the cluster's own state before the request is applied, and an id the cluster does not know names no topic and never matches a rule that names one; a partition and per-partition counting are refused as unmatchable (`fault.match.api-N.topic` for N in 3, 19, 20, 37).

## Amendment: a request that was pending when the rule was armed (#56, F-FETCH-1)

**Status:** Accepted with this change; additive and opt-in, the default is unchanged. A rule counts the requests that arrive after it is armed. A long-poll Fetch that arrived before and is still parked is not one of them, and by default a rule never acts on it. `Selector.IncludePending` (Java `RequestSelector.includingPending()`, capability `fault.match.api-N.pending`, advertised for Fetch only) makes the rule also act on such a request, when the broker completes it: the engine remembers the Fetches that may park (observed, not yet completed, bounded by their own wait plus 30 s), and a rule armed after one arrived and asking for it counts it once, at its wake, as a request of the same id; a rule armed before it arrived counted it at arrival and is not given it again. No second `RequestObserved`. See ADR-0015, "the group scope of a batched request, a request pending at the arming, a held request answered with an error".

A request that names several consumer groups (a batched OffsetFetch, a FindCoordinator for several keys) is matched by a rule that selects one of them (`Request.GroupIDs`); the occurrence count is still per request, never per group.
