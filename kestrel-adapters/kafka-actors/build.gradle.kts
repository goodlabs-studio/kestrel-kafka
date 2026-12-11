// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Optional driving adapter: no Kafka client dependency enters kestrel-core.
dependencies {
    api(project(":kestrel-bootstrap"))
    implementation(libs.kafka.clients)
}

// Test fixtures that reach kafka-clients the same way on every line under test (the root build's kafkaRecordsFixture).
@Suppress("UNCHECKED_CAST")
sourceSets.named("test") { java.srcDirs(rootProject.extra["kafkaRecordsFixture"] as List<File>) }

// Source verification (S15) is the second of the three separate statuses of the qualification report: the executor's contract tests over a
// fake peer (@SourceVerifies). They run here, in a task of their own, so that the operation kinds whose tests PASSED are recorded as generated
// evidence (build/qualification/source-verified-kinds.txt) that the source lane of the qualification inventory
// (:kestrel-tests:kfake-backend:test) depends on. The task is part of `check` (hence of every tier that checks this module) and is
// excluded from `test`, so no contract test runs twice. The file is removed first: a failed run leaves only what passed before the failure.
val sourceVerificationPattern = "*SourceVerificationTest"
val sourceVerificationEvidence = layout.buildDirectory.file("qualification/source-verified-kinds.txt")

tasks.test {
    filter { excludeTestsMatching(sourceVerificationPattern) }
}

val sourceVerification by tasks.registering(Test::class) {
    description = "Runs the source-verification contract tests of the executor and records the operation kinds whose tests passed."
    group = "verification"
    val test = sourceSets.test.get()
    testClassesDirs = test.output.classesDirs
    classpath = test.runtimeClasspath
    useJUnitPlatform()
    filter { includeTestsMatching(sourceVerificationPattern) }
    outputs.file(sourceVerificationEvidence).withPropertyName("sourceVerificationEvidence")
    systemProperty("kestrel.sourceVerification.evidence", sourceVerificationEvidence.get().asFile.absolutePath)
    doFirst { sourceVerificationEvidence.get().asFile.delete() }
}

tasks.named("check") { dependsOn(sourceVerification) }
