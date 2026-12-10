// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Scans every production module, so all of them are on the test classpath. They are discovered from
// the project graph, not listed by hand: a new module is inspected from the day it is added.
//
// A production module is a leaf project that is not under one of the prefixes below. Those are test
// infrastructure (:kestrel-tests), the assembled artifacts (:kestrel-dist, which merge the modules
// already scanned), the opt-in spikes, and the Go backend. ModuleCoverageTest checks the result against
// the files on disk, so a module with Java sources that is neither enrolled nor exempt fails the build.
val notProduction = listOf(":kestrel-tests", ":kestrel-dist", ":kestrel-spikes", ":kestrel-backends:kfake")
val enrolledModules = rootProject.subprojects.filter { module ->
    module.childProjects.isEmpty() &&
        module.plugins.hasPlugin("java-library") &&
        notProduction.none { module.path == it || module.path.startsWith("$it:") }
}

dependencies {
    enrolledModules.forEach { testImplementation(project(it.path)) }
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
}

tasks.test {
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf("-Dkestrel.coreRuntimeClasspath=" + coreRuntime.files.joinToString(File.pathSeparator) { it.name })
        },
    )
}

// ModuleCoverageTest: which modules are enrolled, and the tree to compare them with. The Java sources
// are inputs so that adding a module re-runs it.
val repositoryRoot = rootProject.layout.projectDirectory
tasks.test {
    val enrolled = enrolledModules.map { repositoryRoot.asFile.toPath().relativize(it.projectDir.toPath()).toString().replace(File.separatorChar, '/') }
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-Dkestrel.repositoryRoot=" + repositoryRoot.asFile.absolutePath,
                "-Dkestrel.enrolledModules=" + enrolled.joinToString(","),
            )
        },
    )
    // The tree below the root contains the output of generateGoWire, so Gradle needs the order spelled out.
    // This is ordering only: the architecture tests still run without Go when that task is not scheduled.
    mustRunAfter(":kestrel-backends:kfake:generateGoWire")
    inputs.files(
        fileTree(repositoryRoot) {
            include("**/src/main/java/**/*.java", "settings.gradle.kts")
            exclude("**/build/**", "**/.gradle/**")
        },
    ).withPropertyName("javaSources")
}

// PackageClassificationTest and the public API rule read the one list of designated packages (#114).
tasks.test {
    inputs.file(rootProject.layout.projectDirectory.file("kestrel-dist/package-classification.txt")).withPropertyName("packageClassification")
}

// WorkflowSecurityTest reads the workflow files, so changing one must re-run it.
tasks.test {
    inputs.dir(rootProject.layout.projectDirectory.dir(".github/workflows")).withPropertyName("workflows")
}

// DocsPublishVerifyScriptTest runs the publication's authorization script against its behavioural test (#503). A bash that is not on
// the path (Windows) is named with -Pkestrel.pin.bash, as for the pin tasks.
tasks.test {
    val scripts = rootProject.layout.projectDirectory.dir(".github/scripts")
    inputs.files(scripts.file("docs-publish-verify.sh"), scripts.file("test-docs-publish-verify.sh")).withPropertyName("docsPublishScripts")
    val bash = providers.gradleProperty("kestrel.pin.bash").orElse("bash")
    jvmArgumentProviders.add(CommandLineArgumentProvider { listOf("-Dkestrel.bash=" + bash.get()) })
}

// ArchUnit imports every enrolled production module's classes at once; the default 512 MB test heap
// was exhausted once the consumer lifecycle and external-run API classes were added.
tasks.test {
    maxHeapSize = "1g"
}
