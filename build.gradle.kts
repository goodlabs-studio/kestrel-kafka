// Shared conventions for every leaf module. Container directories
// (kestrel-adapters, kestrel-backends, kestrel-tests) get no Java plugin.

val javaRelease = providers.gradleProperty("kestrel.javaRelease").get().toInt()
val catalog = extensions.getByType<VersionCatalogsExtension>().named("libs")

allprojects {
    group = "studio.goodlabs.kafka.kestrel"
    version = providers.gradleProperty("kestrel.version").get()

    repositories {
        mavenCentral()
    }
}

subprojects {
    if (childProjects.isNotEmpty()) return@subprojects
    // The kfake backend is a Go module; its build file only drives Go and protoc.
    if (path == ":kestrel-backends:kfake") return@subprojects
    // The documentation build drives Javadoc, Buf and MkDocs over the other modules; it has no Java sources.
    if (path == ":kestrel-docs") return@subprojects
    // The sidecar distribution packages native executables; it has no Java sources.
    if (path == ":kestrel-dist:kestrel-backend-kfake-sidecar") return@subprojects

    apply(plugin = "java-library")

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(javaRelease))
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(javaRelease)
        // Warnings are errors on purpose: new lint categories in a newer JDK should
        // be handled deliberately, so lint is pinned to an explicit list rather than "all".
        options.compilerArgs.addAll(
            listOf(
                "-Xlint:cast,deprecation,divzero,empty,fallthrough,finally,overrides," +
                    "rawtypes,removal,serial,static,try,unchecked,varargs",
                "-Werror",
            ),
        )
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        // A failure in CI shows its message and cause, not only the exception type and line: an
        // assertion that fails once in a while is worthless to diagnose without what it asserted.
        testLogging {
            events("failed")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            showCauses = true
            showStackTraces = false
        }
    }

    dependencies {
        "testImplementation"(platform(catalog.findLibrary("junit-bom").get()))
        "testImplementation"(catalog.findLibrary("junit-jupiter").get())
        "testImplementation"(catalog.findLibrary("assertj-core").get())
        "testRuntimeOnly"(catalog.findLibrary("junit-platform-launcher").get())
    }
}
