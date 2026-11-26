rootProject.name = "kestrel-kafka"

include(
    ":kestrel-domain",
    ":kestrel-application",
    ":kestrel-bootstrap",
    ":kestrel-host",
    ":kestrel-scenarios",
    ":kestrel-adapters:compatibility-registry",
    ":kestrel-adapters:grpc",
    ":kestrel-adapters:junit5",
    ":kestrel-adapters:cli",
    ":kestrel-adapters:scenario-yaml",
    ":kestrel-docs",
    ":kestrel-dist:kestrel-core",
    ":kestrel-dist:kestrel-backend-kfake",
    ":kestrel-dist:kestrel-junit5",
    ":kestrel-dist:kestrel-backend-kfake-sidecar",
    ":kestrel-backends:inmemory-stub",
    ":kestrel-backends:kfake",
    ":kestrel-tests:architecture",
    ":kestrel-tests:backend-contract",
    ":kestrel-tests:kfake-backend",
    ":kestrel-tests:remote-go",
    ":kestrel-tests:simulator-conformance",
    ":kestrel-tests:end-to-end",
)

// Exploratory spikes are excluded from the default build and from CI. They need Go on the
// PATH and are run explicitly:  ./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test
if (providers.gradleProperty("kestrel.spikes").isPresent) {
    include(":kestrel-spikes:kfake-java-client")
}
