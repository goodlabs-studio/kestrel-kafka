# Cluster mutations: changing the environment

A fault rule reacts to a matching request or connection. A **mutation** changes cluster state at an explicit point chosen by the test: for example a partition leader, one group's coordinator, broker availability, or an advertised API version ceiling. Mutations can be applied without waiting for a matching request. They are capability-negotiated independently of faults.

| Intent | Mechanism | Evidence to collect |
|---|---|---|
| Make the first Produce fail | Request rule | Match, applied fault, subsequent client requests |
| Move the leader of one partition | Cluster mutation | Topology before and after, clean selected traffic on the new route |
| Close existing connections without removing a broker | Cluster mutation | Connection statistics and attributed closes, then new successful traffic |
| Make a broker unavailable | Cluster mutation | Availability effect and client recovery; this is not a broker restart |
| Lower an advertised API version ceiling | Cluster mutation | Advertised version evidence and subsequent requests; an advertised ceiling does not itself enforce the version |

## Choosing a safe intervention boundary

In a scenario, an ordinary `Mutate` step runs when the workload has not started, has completed, or is at an established cooperative checkpoint. For intentional overlap, use the explicit active-workload mutation mode; it does not guarantee which in-flight request sees the change. In imperative control the caller establishes the boundary. See [synchronization](synchronization.md).

For topology recovery, collect the old route, mutate at a quiescent boundary, collect the new route, resume the workload, then establish that the correct client traffic succeeds on the new route. A successful mutation alone proves neither that the client rediscovered the route nor that any application operation succeeded.

Java exposes mutations through `ClusterHandle.mutations()` and `Step.Mutate`; the remote imperative surface is `Cluster.ExecuteMutation`. The [catalogue](../using/catalogue.md) contains quiescent leader and coordinator movement scenarios. Not every mutation is supported by every backend; use [capability negotiation](capabilities.md).
