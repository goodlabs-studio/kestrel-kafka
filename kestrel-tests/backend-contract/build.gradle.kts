// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

plugins {
    `java-test-fixtures`
}

// The contract suite lives in src/main so that any backend module's tests can reuse it.
dependencies {
    api(project(":kestrel-application"))
    api(platform(libs.junit.bom))
    api(libs.junit.jupiter)
    api(libs.assertj.core)

    // The doubles of the fixtures can run on time a test controls (docs/development/test-determinism.md).
    testFixturesApi(project(":kestrel-tests:determinism"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
}

// JUnit Jupiter parallel execution for this module (src/test/resources/junit-platform.properties holds the sequential defaults).
// -Pkestrel.test.parallelism=<n> runs up to n test methods at once; 1 is sequential. Audited for it:
//  - no mutable static state (the static sets of the bites tests are filled once in a static initializer and only copied after);
//  - every bites invocation builds a double and a clock of its own, and ContractRunner a thread group and a driver of its own;
//  - no ports, files, system properties or tmp dirs (the doubles are in memory; the socket contracts do not apply to them);
//  - the only shared mutable thing is the opt-in perf CSV, whose writes are synchronized.
// Real-time bounds remain (a few hundred milliseconds in places, each individually justified in test-determinism.md), so the
// level is a trade: past the number of cores such a bound can expire on a starved thread. The default (4) is chosen from
// measurement of the whole module on a 32-thread machine, no build cache: 1 = 50 s, 2 = 20 s, 4 = 14 s, 8 = 8 s, 16 = 6 s. Beyond
// 4 the gain is a few seconds while a 4-core CI runner would be oversubscribed, so the default stays where the speed-up is
// still large and the risk to those bounds is small.
val testParallelism = providers.gradleProperty("kestrel.test.parallelism").map(String::toInt).orElse(4)

tasks.test {
    val parallelism = testParallelism.get()
    require(parallelism >= 1) { "kestrel.test.parallelism must be at least 1" }
    systemProperty("junit.jupiter.execution.parallel.enabled", (parallelism > 1).toString())
    systemProperty("junit.jupiter.execution.parallel.config.fixed.parallelism", parallelism.toString())
    inputs.property("kestrel.test.parallelism", parallelism)
    // Opt-in per-method timing of the bites matrix: -Pkestrel.perf writes build/perf/bites-durations.csv.
    if (providers.gradleProperty("kestrel.perf").isPresent) {
        systemProperty("kestrel.perf.dir", layout.buildDirectory.dir("perf").get().asFile.absolutePath)
    }
    // Re-baselining of the flaw expectations: -Pkestrel.flaw.record=<dir> (see FlawExpectations).
    providers.gradleProperty("kestrel.flaw.record").orNull?.let { systemProperty("kestrel.flaw.record", it) }
}
