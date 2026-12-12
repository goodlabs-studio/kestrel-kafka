# Scenarios and steps: what one resilience test is

A scenario-based KESTREL test uses a **scenario**: a description of one failure-and-recovery story, run against a Kafka cluster that KESTREL starts for it. A scenario names:

- the **cluster** your application will talk to (brokers, topics, Kafka release): see [Cluster and topics](cluster.md);
- an ordered list of **steps** that shape the cluster and the traffic;
- the **assertions** that decide whether your application behaved correctly;
- a **deadline**, so a hung application ends the test instead of hanging the build.

KESTREL runs your application's ordinary Kafka client against that cluster. The client is not modified and is not mocked: it opens real connections, sends real Produce and Fetch requests and receives real responses. KESTREL decides, request by request, which of those responses are replaced by a failure.

## Steps

Sequential steps run in order; parallel branches may execute concurrently with explicit causal barriers. Core step kinds include:

| Step | What it does for your test |
| --- | --- |
| Inject | Installs a [fault rule](faults.md), for example "answer the first Produce to `orders-0` with a retriable error". The run continues only once the backend has confirmed the rule is armed. |
| Mutate | Changes the cluster, for example moving a partition leader, so a client has to rediscover it. Ordinary mutations require a quiescent lifecycle phase; intentional overlap must use the explicit active-workload mode. Available only where the backend advertises the mutation ([capabilities](capabilities.md)). |
| StartWorkload | Explicitly activates the supplied workload. |
| AwaitWorkload | Waits for the workload report before advancing to subsequent steps. |
| AwaitWorkloadCheckpoint | Waits for a cooperative workload to report that all its traffic is quiescent at a named point. |
| ResumeWorkload | Permits that workload to continue after the intervening steps finish. |
| PrepareObservation | Arms a named observation rule before traffic starts or at an established checkpoint, for example "the second Produce to `orders-0`". It has no fault effect. |
| AwaitObservation | Waits for the backend’s recorded match of a prepared observation by id. A match already recorded satisfies the await; repeating an await does not consume or rearm it. See [evidence](evidence.md). |

The excerpt below is the complete scenario of the Java quickstart: one injected error, then a wait for the retry, then two assertions.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

Two ordering rules follow from how Kafka clients behave, and the runner enforces them:

- A rule counts requests from the moment it is armed. Arm it before the traffic it is meant for. A scenario that arms a fault or observation during active traffic without an established cooperative checkpoint is refused as `Invalid` before anything runs.
- A scenario with a supplied workload must explicitly declare one `StartWorkload` followed by one `AwaitWorkload`. Prepare the initial rules before activation; later rules require a cooperative checkpoint. Waiting for a signal, observation or hold does not start traffic.

Composition is validated before provisioning: the same Java validator rejects unordered conflicting effects, cyclic barriers, ambiguous witness dependencies and definitions that could exceed 50,000 expanded step instances. The only parallel join policy is `WAIT_ALL`; the old fail-fast wire value is reserved and refused. At the absolute scenario deadline, a result is already too late to pass.

## Where your application fits

Your code is supplied as a **workload**: a small piece of code that is handed the cluster's bootstrap address, drives an ordinary Kafka client (or coordinates a system your harness manages) and returns what the application saw, for example how each record ended. The workload need not be your whole application. The scenario runner implements no application-specific logic; your assertions interpret what the workload returns.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:workload"
```

For an intervention between traffic phases, use a native `Workload` in Java and its `context.checkpoints()`. The workload completes its in-flight operations and stops background traffic, then calls `context.checkpoints().checkpoint("before-next-request")`. The scenario awaits that checkpoint, installs its next rules, and explicitly resumes it. The caller must guarantee quiescence; KESTREL cannot automatically pause an arbitrary Kafka client. For a remote workload, the equivalent arrival is the `checkpoint_arrival` of `SignalRun`, and the caller waits for the named grant in `Run.resumed_workload_checkpoints`. See the [shared checkpoint contract](../../design/cooperative-workload-phases.md).

If your test needs to drive the system under test and its assertions itself, without KESTREL running steps, use the cluster handle instead; both modes are supported ([ADR-0014](../../adr/0014-cluster-handle.md)).

## Running a scenario

From JUnit 5, a scenario is run through the `Scenarios` parameter and its result becomes the test result: see the [Java quickstart](../getting-started/java.md). From another language, a scenario is a `ScenarioDefinition` message started with `CreateRun`: see the [remote quickstart](../getting-started/remote.md).

## Further reading

- [ADR-0012: the scenario runner](../../adr/0012-scenario-runner.md) states the step semantics, ordering and outcomes.
- [ADR-0017: the remote control API](../../adr/0017-remote-control-api.md) states how a scenario is expressed and run remotely (experimental).

For independent test-harness orchestration see [imperative control](../using/imperative.md). For step composition, see [write and execute scenarios](../using/scenarios.md) and [synchronization](synchronization.md). For shared definitions see [catalogue](../using/catalogue.md).
