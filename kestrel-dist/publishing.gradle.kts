// Shared by the three published artifacts (ADR-0008, #31): POM metadata, signing, the staging
// repository, and the rules that keep every archive reproducible and carrying its version and licence.
// A child sets `kestrelDescription` and applies this file.
apply(plugin = "maven-publish")
apply(plugin = "signing")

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
            "Implementation-Vendor" to "Good Labs Studio",
        )
    }
    from(rootProject.file("LICENSE")) { into("META-INF") }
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
                    name.set("Good Labs Studio")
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
        // A local repository that anything can inspect: the dry run publishes here and nowhere else.
        maven {
            name = "staging"
            url = uri(rootProject.layout.buildDirectory.dir("staging-repo"))
        }
    }
}

// Signatures are made only when a key is supplied (the release workflow supplies one, and so does its
// dry run, with an ephemeral key); nothing is signed or published by a plain build.
val signingKey = providers.environmentVariable("KESTREL_SIGNING_KEY")
val signingPassword = providers.environmentVariable("KESTREL_SIGNING_PASSWORD")
configure<SigningExtension> {
    isRequired = false
    if (signingKey.isPresent) {
        useInMemoryPgpKeys(signingKey.get(), signingPassword.orNull)
        sign(the<PublishingExtension>().publications)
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

// The Central STAGING repository, present only where its credentials are (the release workflow's
// protected publish job). Uploading there releases nothing: a person releases or drops the staging
// repository in the Central Portal. Not exercised by any dry run, so the first real use is its test.
val centralUser = providers.environmentVariable("CENTRAL_USERNAME")
if (centralUser.isPresent) {
    configure<PublishingExtension> {
        repositories {
            maven {
                name = "central"
                url = uri("https://ossrh-staging-api.central.sonatype.com/service/local/staging/deploy/maven2/")
                credentials {
                    username = centralUser.get()
                    password = providers.environmentVariable("CENTRAL_PASSWORD").orNull
                }
            }
        }
    }
}
