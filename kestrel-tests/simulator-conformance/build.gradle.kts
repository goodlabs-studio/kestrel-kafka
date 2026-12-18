// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The comparison contract of ADR-0009 as code (the result record and the verdict function), the validated
// fidelity catalogue, and the real-Kafka reference fixture. Everything here is Docker-free except
// RealKafkaFixture, which only runs when a test asks for it: ordinary builds never start a container.
// Like backend-contract it is a library in src/main so that the module that owns a backend's sidecar can run it.
dependencies {
    api(platform(libs.junit.bom))
    api(libs.junit.jupiter)
    api(libs.assertj.core)
    api(libs.kafka.clients)
    api(libs.testcontainers)
}

// The catalogue tests read the catalogue, its retained results and the list of what kfake advertises from the repository. They are
// inputs of the test task: without them a change to a row or to a result alone is "up to date" and passes without running anything.
tasks.test {
    inputs.dir(rootProject.layout.projectDirectory.dir("docs/conformance")).withPropertyName("conformanceEvidence")
    inputs.file(rootProject.layout.projectDirectory.file("kestrel-backends/kfake/adapter/capability/capability.go")).withPropertyName("kfakeCapabilities")
}

// The managed qualification gate (#344): compares the reports the inventory runs generate. The source report is written by
// :kestrel-tests:kfake-backend:test (build/qualification/source.tsv), the pinned one by the consumer acceptance
// (kestrel-consumer-acceptance/build/qualification/pinned.tsv); this task only reads them, it runs no inventory. Fails when the lanes disagree
// or when a revision that passed in the baseline is refused, not qualified or absent now, unless a justification names it:
//   ./gradlew :kestrel-tests:simulator-conformance:compareQualification -Pkestrel.qualification.pinned=<file>
//       -Pkestrel.qualification.baseline=<file of a previous build> -Pkestrel.qualification.justifications=<file>
// (-Pkestrel.qualification.source defaults to the source report of this checkout). See docs/development/pinned-consumption.md.
val compareQualification by tasks.registering(JavaExec::class) {
    description = "Compares the source and pinned managed qualification reports with each other and with a baseline; fails on an unjustified regression."
    group = "verification"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("studio.goodlabs.kafka.kestrel.conformance.QualificationComparison")
    outputs.upToDateWhen { false }
    doFirst {
        fun property(name: String) = providers.gradleProperty("kestrel.qualification.$name").orNull
        val source = property("source") ?: rootProject.file("kestrel-tests/kfake-backend/build/qualification/source.tsv").absolutePath
        val arguments = mutableListOf("--source", source)
        property("baseline")?.let { arguments += listOf("--baseline", it) }
        for (name in listOf("pinned", "justifications")) property(name)?.let { arguments += listOf("--$name", it) }
        if (property("justifications") == null) {
            val justifications = rootProject.file(".github/qualification-justifications.txt")
            if (justifications.isFile) arguments += listOf("--justifications", justifications.absolutePath)
        }
        args = arguments
    }
}
