// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Spike for issue #3: an unmodified Java Kafka client against a kfake cluster over TCP.
// Opt-in (see settings.gradle.kts); needs Go on the PATH to build the spike broker.
dependencies {
    testImplementation(libs.kafka.clients)
    testRuntimeOnly(libs.slf4j.simple)
}

tasks.test {
    systemProperty("kfake.dir", rootProject.file("kestrel-backends/kfake").absolutePath)
    systemProperty("spike.build.dir", layout.buildDirectory.get().asFile.absolutePath)
    // Always run when asked: the interesting part is the external process.
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = false
    }
}
