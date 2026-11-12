// Scans every production module, so all of them are on the test classpath.
dependencies {
    testImplementation(project(":kestrel-domain"))
    testImplementation(project(":kestrel-application"))
    testImplementation(project(":kestrel-bootstrap"))
    testImplementation(project(":kestrel-adapters:compatibility-registry"))
    testImplementation(project(":kestrel-scenarios"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
    testImplementation(libs.archunit.junit5)
}
