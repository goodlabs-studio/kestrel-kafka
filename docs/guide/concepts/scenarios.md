# Scenarios and steps: what one resilience test is

A KESTREL test is a **scenario**: a description of one failure-and-recovery story, run against a Kafka cluster that KESTREL starts for it. A scenario names:

- the **cluster** your application will talk to (brokers, topics, Kafka release): see [Cluster and topics](cluster.md);
- an ordered list of **steps** that shape the cluster and the traffic;
- the **assertions** that decide whether your application behaved correctly;
- a **deadline**, so a hung application ends the test instead of hanging the build.

KESTREL runs your application's ordinary Kafka client against that cluster. The client is not modified and is not mocked: it opens real connections, sends real Produce and Fetch requests and receives real responses. KESTREL decides, request by request, which of those responses are replaced by a failure.

## Steps

Steps run in order. The three kinds are:

| Step | What it does for your test |
| --- | --- |
| Inject | Installs a [fault rule](faults.md), for example "answer the first Produce to `orders-0` with a retriable error". The run continues only once the backend has confirmed the rule is armed. |
| Mutate | Changes the cluster, for example moving a partition leader, so a client has to rediscover it. Available only where the backend advertises the mutation ([capabilities](capabilities.md)). |
| WaitFor | Waits until the client has made a particular request, for example "a second Produce was observed". It never holds the request, and it counts nothing itself: it waits for the backend's own report ([evidence](evidence.md)). |

The excerpt below is the complete scenario of the Java quickstart: one injected error, then a wait for the retry, then two assertions.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

Two ordering rules follow from how Kafka clients behave, and the runner enforces them:

- A rule counts requests from the moment it is armed. Arm it before the traffic it is meant for. A scenario that arms a rule after waiting for a request that rule could select is refused as `Invalid` before anything runs.
- Your application starts after the steps listed before the first `WaitFor` have run, so the first rule is in place before the first request. It then runs while the remaining steps execute.

## Where your application fits

Your code is supplied as a **workload**: a small piece of code that is handed the cluster's bootstrap address, drives an ordinary Kafka client (or coordinates a system your harness manages) and returns what the application saw, for example how each record ended. The workload need not be your whole application. The scenario runner implements no application-specific logic; your assertions interpret what the workload returns.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:workload"
```

If your test needs to drive the system under test and its assertions itself, without KESTREL running steps, use the cluster handle instead; both modes are supported ([ADR-0014](../../adr/0014-cluster-handle.md)).

## Running a scenario

From JUnit 5, a scenario is run through the `Scenarios` parameter and its result becomes the test result: see the [Java quickstart](../getting-started/java.md). From another language, a scenario is a `ScenarioDefinition` message started with `CreateRun`: see the [remote quickstart](../getting-started/remote.md).

## Further reading

- [ADR-0012: the scenario runner](../../adr/0012-scenario-runner.md) states the step semantics, ordering and outcomes.
- [ADR-0017: the remote control API](../../adr/0017-remote-control-api.md) states how a scenario is expressed and run remotely (experimental).
