// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// perfReport: where the test time of the last run went, and whether any module or class exceeds its budget. It reads the JUnit XML
// that Gradle already wrote, so it costs nothing to run and nothing to keep: run the tests, then `./gradlew perfReport`.
//
//   ./gradlew perfReport                          warns about budget overruns (exit 0)
//   ./gradlew perfReport -Pkestrel.perf.enforce   fails on an overrun (for a branch that is tuning, not for every CI run)
//
// Budgets are in gradle/perf-budget.properties: `<project path>=<seconds>` for the summed time of a module's test classes and
// `class:<SimpleName>=<seconds>` for one class. They are deliberately generous (a regression, not noise) and say what the module
// cost on the reference machine recorded in docs/development/build-performance.md. Reports from a run served from the build
// cache carry the timings of the run that produced them, so the report says when each module's results were written.
//
// The wall-clock of a whole build, and what each Gradle task cost, is `./gradlew <tasks> --profile` (build/reports/profile).
tasks.register("perfReport") {
    group = "verification"
    description = "Summarises test time per module and class from the last run's JUnit XML, against gradle/perf-budget.properties."
    outputs.upToDateWhen { false }
    val reports = subprojects.map { it.path to it.layout.buildDirectory.dir("test-results/test") }
    val budgetFile = layout.projectDirectory.file("gradle/perf-budget.properties")
    val out = layout.buildDirectory.file("perf/test-timings.md")
    val enforce = providers.gradleProperty("kestrel.perf.enforce").isPresent
    doLast {
        val budgets = java.util.Properties().apply { budgetFile.asFile.takeIf { it.isFile }?.reader()?.use { load(it) } }
        data class Suite(val module: String, val name: String, val seconds: Double, val tests: Int, val skipped: Int, val written: Long)

        val factory = javax.xml.parsers.DocumentBuilderFactory.newInstance()
        val suites = mutableListOf<Suite>()
        for ((path, dir) in reports) {
            dir.get().asFile.listFiles { f -> f.name.startsWith("TEST-") && f.name.endsWith(".xml") }.orEmpty().forEach { f ->
                val root = factory.newDocumentBuilder().parse(f).documentElement
                suites += Suite(
                    path, root.getAttribute("name").substringAfterLast('.'), root.getAttribute("time").toDoubleOrNull() ?: 0.0,
                    root.getAttribute("tests").toIntOrNull() ?: 0, root.getAttribute("skipped").toIntOrNull() ?: 0, f.lastModified(),
                )
            }
        }
        val overruns = mutableListOf<String>()
        val text = StringBuilder("# Test time of the last run\n\n| Module | Classes | Tests | Skipped | Seconds | Budget | Written |\n|---|---:|---:|---:|---:|---:|---|\n")
        for ((module, rows) in suites.groupBy { it.module }.toSortedMap()) {
            val total = rows.sumOf { it.seconds }
            val budget = budgets.getProperty(module)?.toDoubleOrNull()
            if (budget != null && total > budget) overruns += "$module: %.0f s, budget %.0f s".format(total, budget)
            val newest = java.time.Instant.ofEpochMilli(rows.maxOf { it.written })
            text.append("| $module | ${rows.size} | ${rows.sumOf { it.tests }} | ${rows.sumOf { it.skipped }} | %.0f | %s | %s |\n".format(total, budget?.let { "%.0f".format(it) } ?: "", newest))
        }
        text.append("\n## Slowest classes\n\n| Class | Module | Seconds | Budget |\n|---|---|---:|---:|\n")
        for (s in suites.sortedByDescending { it.seconds }.take(15)) {
            val budget = budgets.getProperty("class:${s.name}")?.toDoubleOrNull()
            text.append("| ${s.name} | ${s.module} | %.1f | %s |\n".format(s.seconds, budget?.let { "%.0f".format(it) } ?: ""))
        }
        for (s in suites) {
            val budget = budgets.getProperty("class:${s.name}")?.toDoubleOrNull() ?: continue
            if (s.seconds > budget) overruns += "${s.name}: %.1f s, budget %.0f s".format(s.seconds, budget)
        }
        out.get().asFile.apply { parentFile.mkdirs(); writeText(text.toString()) }
        println(text)
        if (suites.isEmpty()) println("No JUnit XML found: run the tests first.")
        if (overruns.isNotEmpty()) {
            val message = "Over budget (gradle/perf-budget.properties):\n  - " + overruns.joinToString("\n  - ")
            if (enforce) throw GradleException(message) else logger.warn("WARNING: $message")
        }
    }
}
