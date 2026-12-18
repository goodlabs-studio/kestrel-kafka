// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The JUnit 5 driving adapter (ADR-0008, A). Optional: nothing in the core depends on it, and it holds no
// scenario engine, outcome logic or backend knowledge; it is a layer over the Kestrel facade that injects it and
// translates the terminal outcome of a run into a JUnit result (consolidation design 9).
dependencies {
    // What a test method sees: the Kestrel facade and its requests and results, the ClusterHandle, and the outcomes.
    api(project(":kestrel-application"))
    api(project(":kestrel-bootstrap"))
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
