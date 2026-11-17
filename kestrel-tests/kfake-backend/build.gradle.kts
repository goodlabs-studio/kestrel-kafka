// The production kfake backend, tested as a consumer would meet it: the Go sidecar is built and
// launched as a process, reached through the gRPC adapter, and held to the backend contract suite
// and to what an unmodified Kafka client sees. Needs Go on the PATH (the build says so if not).
dependencies {
    testImplementation(project(":kestrel-adapters:grpc"))
    testImplementation(project(":kestrel-bootstrap"))
    testImplementation(project(":kestrel-tests:backend-contract"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
    testImplementation(libs.grpc.netty.shaded)
    testImplementation(libs.kafka.clients)
    testRuntimeOnly(libs.slf4j.simple)
}

val buildSidecar = project(":kestrel-backends:kfake").tasks.named("buildSidecar")

tasks.test {
    dependsOn(buildSidecar)
    // Resolved when the task runs, so configuring the build never needs Go.
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf("-Dkestrel.sidecar=" + buildSidecar.get().outputs.files.singleFile.absolutePath)
        },
    )
    // The sidecar is an external process whose source Gradle cannot see through the Java inputs.
    inputs.files(buildSidecar.get().outputs.files)
}
