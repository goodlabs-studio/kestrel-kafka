dependencies {
    api(project(":kestrel-domain"))

    // Deterministic time and execution for the temporal tests (docs/development/test-determinism.md).
    testImplementation(project(":kestrel-tests:determinism"))
}
