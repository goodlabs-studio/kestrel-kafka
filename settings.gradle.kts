rootProject.name = "kestrel-kafka"

include(
    ":kestrel-domain",
    ":kestrel-application",
    ":kestrel-bootstrap",
    ":kestrel-scenarios",
    ":kestrel-adapters:grpc",
    ":kestrel-adapters:junit5",
    ":kestrel-adapters:cli",
    ":kestrel-adapters:scenario-yaml",
    ":kestrel-backends:inmemory-stub",
    ":kestrel-tests:architecture",
    ":kestrel-tests:backend-contract",
    ":kestrel-tests:simulator-conformance",
    ":kestrel-tests:end-to-end",
)
