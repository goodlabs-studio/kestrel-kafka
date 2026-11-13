// Scans every production module, so all of them are on the test classpath.
dependencies {
    testImplementation(project(":kestrel-domain"))
    testImplementation(project(":kestrel-application"))
    testImplementation(project(":kestrel-bootstrap"))
    testImplementation(project(":kestrel-adapters:compatibility-registry"))
    testImplementation(project(":kestrel-adapters:grpc"))
    testImplementation(project(":kestrel-scenarios"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
    testImplementation(libs.archunit.junit5)
    // Reads .github/workflows to check how credentials are isolated (WorkflowSecurityTest).
    testImplementation(libs.snakeyaml)
}

// What the core modules pull in at runtime, resolved on its own: it must never include a transport
// library, however the adapter's dependencies change. The ArchUnit rules check what code references;
// this checks what the build puts on the classpath.
val coreRuntime by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
}

dependencies {
    coreRuntime(project(":kestrel-domain"))
    coreRuntime(project(":kestrel-application"))
    coreRuntime(project(":kestrel-scenarios"))
}

tasks.test {
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf("-Dkestrel.coreRuntimeClasspath=" + coreRuntime.files.joinToString(File.pathSeparator) { it.name })
        },
    )
}

// WorkflowSecurityTest reads the workflow files, so changing one must re-run it.
tasks.test {
    inputs.dir(rootProject.layout.projectDirectory.dir(".github/workflows")).withPropertyName("workflows")
}
