// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The JUnit 5 driving adapter (ADR-0008, A). Optional: nothing in the core depends on it, and it holds no
// scenario engine, outcome logic or backend knowledge; it translates a test's scenario into a call to the
// application and the returned outcome into a JUnit result.
dependencies {
    // What a test method sees: Scenario, ScenarioResult, WorkloadDriver.
    api(project(":kestrel-application"))
    implementation(project(":kestrel-bootstrap"))
    api(platform(libs.junit.bom))
    api("org.junit.jupiter:junit-jupiter-api")

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.platform.testkit)
    // A real, discoverable backend that advertises nothing: it cannot honour a fault, so it is Unsupported.
    testImplementation(project(":kestrel-backends:inmemory-stub"))
}

tasks.test {
    // The fixtures are test classes that the tests run through the engine test kit; the build must not run them itself.
    useJUnitPlatform {
        excludeTags("kestrel-fixture")
    }
}
