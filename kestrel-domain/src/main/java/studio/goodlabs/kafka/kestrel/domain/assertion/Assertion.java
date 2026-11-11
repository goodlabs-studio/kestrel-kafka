package studio.goodlabs.kafka.kestrel.domain.assertion;

/**
 * A check on a scenario's result. The two kinds are separate because they need different
 * evidence: protocol assertions need only the backend's event trace, application assertions
 * also need observations from a workload adapter.
 */
public sealed interface Assertion permits ProtocolAssertion, ApplicationAssertion {

    String name();
}
