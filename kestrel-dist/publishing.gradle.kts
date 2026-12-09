// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Shared by the four artifacts (ADR-0008, #31): POM metadata, the local staging repository, and the rules
// that keep every archive reproducible and carrying its version and licence. Nothing is published from here.
// A child sets `kestrelDescription` and applies this file.
apply(plugin = "maven-publish")

val kestrelDescription: String by extra
val repoUrl = "https://github.com/goodlabs-studio/kestrel-kafka"

// Archives are byte-for-byte reproducible: no timestamps, a fixed file order.
tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}

// Every archive says which release it is and carries the licence.
tasks.withType<Jar>().configureEach {
    manifest {
        attributes(
            "Implementation-Title" to project.name,
            "Implementation-Version" to project.version.toString(),
            "Implementation-Vendor" to "GoodLabs Studio",
        )
    }
    from(rootProject.file("LICENSE")) { into("META-INF") }
    from(rootProject.file("NOTICE")) { into("META-INF") }
}

// Plain Maven publications (ADR-0008, C): no Gradle Module Metadata until platform selection exists.
tasks.withType<GenerateModuleMetadata>().configureEach { enabled = false }

configure<PublishingExtension> {
    publications.withType<MavenPublication>().configureEach {
        pom {
            name.set(project.name)
            description.set(kestrelDescription)
            url.set(repoUrl)
            licenses {
                license {
                    name.set("The Apache License, Version 2.0")
                    url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                }
            }
            developers {
                developer {
                    id.set("goodlabs-studio")
                    name.set("GoodLabs Studio")
                    url.set("https://github.com/goodlabs-studio")
                }
            }
            scm {
                connection.set("scm:git:$repoUrl.git")
                developerConnection.set("scm:git:ssh://git@github.com/goodlabs-studio/kestrel-kafka.git")
                url.set(repoUrl)
            }
            issueManagement {
                system.set("GitHub")
                url.set("$repoUrl/issues")
            }
        }
    }
    repositories {
        // A local repository that anything can inspect: the build publishes here and nowhere else.
        maven {
            name = "staging"
            url = uri(rootProject.layout.buildDirectory.dir("staging-repo"))
        }
    }
}

// Javadoc errors fail the build; missing comments are not errors (the public surface is documented
// where it matters, and #31 does not rewrite every comment).
tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).apply {
        addBooleanOption("Xdoclint:all,-missing", true)
        quiet()
    }
}
