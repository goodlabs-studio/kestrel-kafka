# adapters/junit5

Driving adapter: the optional JUnit 5 integration for running scenarios from Java test suites (ADR-0008, A; #99). JUnit is never a dependency of the core, and this module holds no scenario engine, outcome logic or backend knowledge: it is a layer over the `Kestrel` facade (consolidation design 9, #525 S9). It injects the facade and turns the terminal outcome of a run into a JUnit result.

This adapter serves tests **using KESTREL**: the real client/application and its product-specific checks stay in the consuming test. Reuse isolated scenarios on a shared registry and follow [efficient CI execution](../../docs/guide/using/efficient-hosts.md); the adapter must not reinterpret timing or verdicts for speed.

```java
@KestrelTest(backend = "kfake")
class RecoveryTest {

    @Test
    void producerRecovers(Scenarios scenarios) {
        var request = ExecutionRequest.of(aDefinition).on(scenarios.target()).workload(aWorkload);
        scenarios.run(request);   // starts it on the facade, awaits it, returns only if the run Passed
    }

    @Test
    void aCatalogueExperiment(Kestrel kestrel, Scenarios scenarios) {   // the real facade is injected too
        var entry = kestrel.catalogue().instantiate(REF, Arguments.of("topic", "orders"));
        scenarios.run(ExecutionRequest.of(entry).on(scenarios.target()).managed(KafkaActorExecutorProvider.REFERENCE));
    }
}
```

- **Lifecycle.** The extension owns one backend registry for the whole test run (found through the providers on the classpath) and closes it when the run ends, which releases every session and every process the backend launched. For each test it builds one `Kestrel` over that registry, with the annotation's backend as its default target (`scenarios.target()`), and closes it when the test ends: a run still going is cancelled and every cluster still open is closed, and a cleanup that fails fails the test. A test never starts or stops a backend.
- **Managed executors** are installed explicitly: `@KestrelTest(executors = KafkaActorExecutorProvider.class)`. Nothing is discovered.
- **Outcomes** (ADR-0008): `Passed` returns. `Failed` throws `ScenarioFailedError` (an `AssertionFailedError`). `Invalid` throws `ScenarioNotVerifiedError` and is never skippable. `InfrastructureError` and `Cancelled` throw `ScenarioInfrastructureException` and `ScenarioCancelledException`, which are not assertion failures. `Unsupported` and `Inapplicable` fail the test with `ScenarioNotVerifiedError` by default.
- **Skipping is explicit.** `@KestrelTest(unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)` and `@KestrelTest(inapplicable = InapplicablePolicy.INAPPLICABLE_IS_SKIP)` make the test *aborted* (`TestAbortedException`), which JUnit reports apart from passed and from a disabled test. The KESTREL outcome is unchanged; only the JUnit status differs. Nothing is read from the environment or defaulted per backend. A method's annotation overrides the class's.
- **A cluster of your own.** A test that declares a `ClusterHandle` parameter gets a cluster opened for it by `openCluster` (`@KestrelTest(brokers, topics = {"orders:3"}, kafka = "3.7", requires = {...})`), through the test's facade, and released when it ends. A cluster that cannot be opened fails the test by the same table (an unsupported one aborts it only by an explicit `unsupported` policy), and never becomes a handle.
- **Options.** `@KestrelTest(options = {"name=value"})` passes backend options through; unknown ones are the backend's to reject.
- **Parallel execution** is supported: the registry is shared by every test of the run and each scenario gets a cluster of its own. `kestrel-consumer-acceptance` runs four scenario tests at once on one registry and one sidecar process, from the staged artifacts.

The outcome mapping is `OutcomeMapping`, tested for every outcome under every combination of policies and against the domain's own `SuitePolicy`, and the extension is tested through the JUnit engine. A wait that ends before the run does is a `ScenarioWaitTimeoutException`: a caller's wait timeout, never an outcome.
