# Testing recipes for Kafka applications

Each recipe is one problem a Kafka developer has, with a scenario, the code that tests it, what the test proves and
what it does not. The code in every recipe is extracted from a test that KESTREL's CI compiles and runs; none of it is
written in the page. Start with the [Java quickstart](../getting-started/java.md) if you have not run a test yet.

| Recipe | Problem | Outcome shown |
|---|---|---|
| [Producer recovers from a retriable error](producer-recovers.md) | does my producer retry and get every record acknowledged? | `Passed` |
| [Detect a producer that does not recover](producer-does-not-recover.md) | does my test fail, and name the failed send, when the producer does not retry? | `Failed` |
| [Verify that the fault was applied](verify-fault-applied.md) | how do I assert on evidence, not just on the application's view? | assertions over the recorded trace |
| [Handle unsupported capabilities](unsupported-capabilities.md) | what happens when the backend cannot run my scenario? | `Unsupported` |
| [A complete remote-control scenario](remote-scenario.md) | how do I run a scenario from outside the JVM? | `Passed` over the remote API |
| [Author and share a portable scenario](portable-scenarios.md) | how do I extend the scenario library without rebuilding KESTREL? | `Passed` and a deliberate `Failed` |
| [Recover from a lost acknowledgement](lost-acknowledgement.md) | did an applied write recover without a second append? | native workload, retry identity and exact log witness |
| [Hold a request or response](holds.md) | can I control an intervention boundary? | hold and resolution evidence |
| [Verify a group rebalance](group-recovery.md) | did membership change and the group settle? | positive and negative witness assertions |
| [Inspect transaction visibility](transaction-witness.md) | did ending the transaction release the stable offset? | ordered partition witnesses |

The Go conformance walkthroughs use local test fixtures, not a public SDK. They demonstrate tested semantics; use the remote quickstart for standalone consumer setup. For more involved exact-record, offset commit and topology experiments, see the [scenario catalogue](../using/catalogue.md). See [What can I test?](../what-can-i-test.md) for coverage boundaries.

## How to read a recipe

Identify the problem and Given/When/Then behavior, then read the implementation and verification together. Check the prerequisites, expected result and limitations before adapting the example to your own workload.

Only `Passed` is success. A recipe never presents an unsupported, invalid, inconclusive or failed outcome as
equivalent.
