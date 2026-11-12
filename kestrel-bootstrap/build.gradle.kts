// Composition root: the only module that discovers and wires implementations.
dependencies {
    api(project(":kestrel-application"))
    implementation(project(":kestrel-adapters:compatibility-registry"))

    // The in-memory stub is a test double, so it is wired only for tests.
    testRuntimeOnly(project(":kestrel-backends:inmemory-stub"))
}
