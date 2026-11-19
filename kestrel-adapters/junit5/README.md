# adapters/junit5

Driving adapter: the optional JUnit 5 integration for running scenarios from Java test suites (ADR-0008, A; #99). JUnit is never a dependency of the core, and this module holds no scenario engine, outcome logic or backend knowledge: it turns a test's scenario into a call to the application and the returned outcome into a JUnit result.

```java
@Kestrel(backend = "kfake")
class RecoveryTest {

    @Test
    void producerRecovers(Scenarios scenarios) {
        scenarios.run(aScenario, aWorkloadDriver);   // returns only if the scenario Passed
    }
}
```

- **Lifecycle.** The extension owns one backend registry for the whole test run (found through the providers on the classpath) and closes it when the run ends, which releases every session and every process the backend launched. A test never starts or stops a backend.
- **Outcomes** (ADR-0008): `Passed` returns. `Failed` throws `ScenarioFailedError` (an `AssertionFailedError`). `Invalid` throws `ScenarioNotVerifiedError` and is never skippable. `InfrastructureError` and `Cancelled` throw `ScenarioInfrastructureException` and `ScenarioCancelledException`, which are not assertion failures. `Unsupported` and `Inapplicable` fail the test with `ScenarioNotVerifiedError` by default.
- **Skipping is explicit.** `@Kestrel(unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)` and `@Kestrel(inapplicable = InapplicablePolicy.INAPPLICABLE_IS_SKIP)` make the test *aborted* (`TestAbortedException`), which JUnit reports apart from passed and from a disabled test. The KESTREL outcome is unchanged; only the JUnit status differs. Nothing is read from the environment or defaulted per backend. A method's annotation overrides the class's.
- **A cluster of your own.** A test that declares a `ClusterHandle` parameter gets a cluster opened for it by `openCluster` (`@Kestrel(brokers, topics = {"orders:3"}, kafka = "3.7", requires = {...})`) and released when it ends. A cluster that cannot be opened fails the test by the same table (an unsupported one aborts it only by an explicit `unsupported` policy), and never becomes a handle.
- **Options.** `@Kestrel(options = {"name=value"})` passes backend options through; unknown ones are the backend's to reject.
- **Parallel execution** is supported: the registry is shared by every test of the run and each scenario gets a cluster of its own. `kestrel-consumer-acceptance` runs four scenario tests at once on one registry and one sidecar process, from the staged artifacts.

The outcome mapping is `OutcomeMapping`, tested for every outcome under every combination of policies, and the extension is tested through the JUnit engine.
