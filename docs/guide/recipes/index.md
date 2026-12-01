# Testing recipes for Kafka applications

Each recipe is one problem a Kafka developer has, with a scenario, the code that tests it, what the test proves and
what it does not. The code in every recipe is extracted from a test that KESTREL's CI compiles and runs; none of it is
written in the page. Start with the [Java quickstart](../getting-started/java.md) if you have not run a test yet.

| Recipe | Problem | Outcome shown |
|---|---|---|
| [Producer recovers from a retriable error](producer-recovers.md) | does my producer retry and get every record acknowledged? | `Passed` |
| [Detect a producer that does not recover](producer-does-not-recover.md) | does my test fail, and name the lost record, when the producer does not retry? | `Failed` |
| [Verify that the fault was applied](verify-fault-applied.md) | how do I assert on evidence, not just on the application's view? | assertions over the recorded trace |
| [Handle unsupported capabilities](unsupported-capabilities.md) | what happens when the backend cannot run my scenario? | `Unsupported` |
| [A complete remote-control scenario](remote-scenario.md) | how do I run a scenario from outside the JVM? | `Passed` over the remote API |
| [Author and share a portable scenario](portable-scenarios.md) | how do I extend the scenario library without rebuilding KESTREL? | `Passed` and a deliberate `Failed` |

These are deliberately few. Further recipes (consumer groups, offsets, transactions, connection failures) are added
only when an existing executable contract demonstrates the behaviour reliably; see
[What can I test?](../what-can-i-test.md) for what is verified today and what is not.

## How every recipe is laid out

**Problem**, **Scenario** (given, when, then), **Prerequisites**, **Implementation**, **Verification** (what the
assertions establish about fault application, client behaviour and the final outcome), **Expected result** (what
`Passed`, `Failed`, `Unsupported` and the others mean), **Limitations** and **Related APIs**.

Only `Passed` is success. A recipe never presents an unsupported, invalid, inconclusive or failed outcome as
equivalent.
