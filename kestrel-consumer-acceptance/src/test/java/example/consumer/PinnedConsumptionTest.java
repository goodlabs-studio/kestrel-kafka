// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pinned consumption (#122): KESTREL is obtained by a version and a SHA-256 from an archive of the staged
 * repository, by {@code pin/kestrel-pin.sh}, which is all a consuming CI job needs (a JRE, {@code bash},
 * {@code tar} and a SHA-256 tool: no KESTREL source and no Go). The scenarios of {@link PackagedScenarioTest}
 * then run from what the script verified and unpacked.
 *
 * <p>The failures matter as much: a corrupted archive, a substituted artifact, a missing platform artifact and
 * a missing or too old JRE each stop the script with a reason, before anything is unpacked into the repository
 * a build would resolve from, so before any scenario can run. Nothing here passes silently: the tests are skipped
 * only when the build did not hand them an archive, and {@link #theScenariosRanFromTheVerifiedRepository}
 * fails when the pinned run was asked for and the verified repository was not the one used.
 */
@Timeout(300)
class PinnedConsumptionTest {

    /** The PATH the build had, before the Go directories were taken off it for the rest of the acceptance. */
    private static final String HOST_PATH = System.getProperty("kestrel.pin.hostPath", System.getenv("PATH"));
    private static final String BASH = onHostPath(System.getProperty("kestrel.pin.bash", "bash"));
    private static final String SCRIPT = System.getProperty("kestrel.pin.script");
    private static final String ARCHIVE = System.getProperty("kestrel.pin.archive");
    private static final String SHA256 = System.getProperty("kestrel.pin.sha256");
    private static final String VERSION = System.getProperty("kestrel.pin.version");
    private static final String PLATFORM = System.getProperty("kestrel.pin.platform");

    /** An executable found on the host PATH, as an absolute path (the JVM resolves a bare name on its own PATH). */
    private static String onHostPath(String name) {
        if (name.contains("/") || name.contains("\\")) {
            return name;
        }
        if (HOST_PATH != null) {
            for (String dir : HOST_PATH.split(java.io.File.pathSeparator)) {
                if (dir.isEmpty()) {
                    continue;
                }
                for (String candidate : new String[] {name, name + ".exe"}) {
                    java.io.File file = new java.io.File(dir, candidate);
                    if (file.isFile() && file.canExecute()) {
                        return file.getAbsolutePath();
                    }
                }
            }
        }
        return name;
    }

    private static void useHostPath(ProcessBuilder builder) {
        if (HOST_PATH != null) {
            String key = builder.environment().keySet().stream().filter(k -> k.equalsIgnoreCase("PATH")).findFirst().orElse("PATH");
            builder.environment().put(key, HOST_PATH);
        }
    }

    /** The outcome of one run of the script. */
    private record Run(int exit, String out, String err) {
        String all() {
            return out + err;
        }
    }

    private static void requirePin() {
        if (Boolean.getBoolean("kestrel.pin.verified")) {
            assertThat(ARCHIVE).as("a verified pin run must supply the archive").isNotNull();
        }
        assumeTrue(ARCHIVE != null, "no pin was handed to this run (kestrel.pin.archive): run :kestrel-dist:acceptPinnedConsumption");
    }

    private static Run consume(Path archive, String sha, String version, Path into, Map<String, String> env, String... more)
            throws Exception {
        List<String> command = new ArrayList<>(List.of(BASH, SCRIPT, "consume", "--archive", archive.toString(),
                "--version", version, "--sha256", sha, "--into", into.toString()));
        command.addAll(List.of(more));
        ProcessBuilder builder = new ProcessBuilder(command);
        useHostPath(builder);
        builder.environment().putAll(env);
        Path out = Files.createTempFile("pin-out", ".txt");
        Path err = Files.createTempFile("pin-err", ".txt");
        try {
            builder.redirectOutput(out.toFile()).redirectError(err.toFile());
            Process process = builder.start();
            if (!process.waitFor(120, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError("the pin script did not finish: " + command);
            }
            return new Run(process.exitValue(), Files.readString(out), Files.readString(err));
        } finally {
            Files.deleteIfExists(out);
            Files.deleteIfExists(err);
        }
    }

    /** The genuine pin, consumed with the real version and checksum. */
    private static Run consumeGenuine(Path into, Map<String, String> env, String... more) throws Exception {
        return consume(Paths.get(ARCHIVE), SHA256, VERSION, into, env, more);
    }

    private static String[] allowSnapshot() {
        return VERSION.endsWith("-SNAPSHOT") ? new String[] {"--allow-snapshot"} : new String[0];
    }

    private static String sha256(Path file) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }

    private static void tar(Path directory, String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of(onHostPath("tar")));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command).directory(directory.toFile()).redirectErrorStream(true);
        useHostPath(builder);
        Process process = builder.start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(120, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new AssertionError("tar " + command + " failed: " + output);
        }
    }

    /** The archive unpacked into a directory of its own, to be altered and packed again. */
    private static Path unpacked(Path work) throws Exception {
        Path content = Files.createDirectories(work.resolve("content"));
        Files.copy(Paths.get(ARCHIVE), work.resolve("genuine.tar.gz"));
        tar(work, "-xzf", "genuine.tar.gz", "-C", "content");
        return content;
    }

    /** Packs a directory as an archive, as the pinned archive is laid out, and returns it. */
    private static Path pack(Path work, Path content, String name) throws Exception {
        tar(work, "-czf", name, "-C", "content", "PIN-MANIFEST.properties", "PIN-FILES.sha256", "repo");
        return work.resolve(name);
    }

    private static Properties readManifest(Path content) throws IOException {
        Properties manifest = new Properties();
        try (var in = Files.newInputStream(content.resolve("PIN-MANIFEST.properties"))) {
            manifest.load(in);
        }
        return manifest;
    }

    private static List<Path> files(Path directory) throws IOException {
        try (Stream<Path> walk = Files.walk(directory)) {
            return walk.filter(Files::isRegularFile).sorted().collect(Collectors.toList());
        }
    }

    private static Path sidecarJarOf(Path content, String platform) throws IOException {
        return files(content.resolve("repo")).stream()
                .filter(p -> p.getFileName().toString().matches("kestrel-backend-kfake-sidecar-.*-" + platform + "\\.jar"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("the pin holds no sidecar jar for " + platform));
    }

    // ---- the pin as it is ---------------------------------------------------------------------------------

    @Test
    void theGenuinePinIsVerifiedAndUnpackedAndRecordsWhereItCameFrom(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of(), allowSnapshot());

        assertThat(run.exit()).as(run.all()).isZero();
        assertThat(run.out()).contains("repo=" + into.resolve("repo").toString().replace('\\', '/'));
        Properties manifest = readManifest(into);
        assertThat(manifest.getProperty("version")).isEqualTo(VERSION);
        assertThat(manifest.getProperty("source.revision")).as("the commit the artifacts were built from").matches("[0-9a-f]{40}");
        assertThat(manifest.getProperty("java.minimum")).isEqualTo("17");
        List<String> packaged = List.of(manifest.getProperty("platforms.packaged").split(","));
        assertThat(packaged).contains(PLATFORM).doesNotHaveDuplicates();
        assertThat(List.of(manifest.getProperty("platforms.exercised-by-ci").split(",")))
                .isNotEmpty().allMatch(packaged::contains);
        assertThat(into.resolve("repo/studio/goodlabs/kafka/kestrel/kestrel-core")).isDirectory();
        for (String platform : packaged) {
            assertThat(sidecarJarOf(into, platform)).exists();
        }
    }

    @Test
    void theScenariosRanFromTheVerifiedRepository() throws Exception {
        requirePin();
        assertThat(System.getProperty("kestrel.pin.verified"))
                .as("the pinned run resolved KESTREL from the repository the pin script verified and unpacked")
                .isEqualTo("true");
        Path repo = Paths.get(System.getProperty("kestrel.pin.repo"));
        Path manifest = repo.resolveSibling("PIN-MANIFEST.properties");
        assertThat(manifest).as("the repository sits next to the manifest the script verified").exists();
        Properties recorded = new Properties();
        try (var in = Files.newInputStream(manifest)) {
            recorded.load(in);
        }
        assertThat(recorded.getProperty("version")).isEqualTo(VERSION);
        // Every file of the repository is the one the manifest lists, checked again here by the test itself.
        for (String line : Files.readAllLines(repo.resolveSibling("PIN-FILES.sha256"))) {
            if (line.isBlank()) continue;
            Path file = repo.resolveSibling(line.substring(line.indexOf("  ") + 2));
            assertThat(sha256(file)).as(file.toString()).isEqualTo(line.substring(0, 64));
        }
    }

    // ---- failures before a scenario can run -----------------------------------------------------------------

    @Test
    void aCorruptedArchiveIsRefusedAndNothingIsUnpacked(@TempDir Path work) throws Exception {
        requirePin();
        byte[] bytes = Files.readAllBytes(Paths.get(ARCHIVE));
        bytes[bytes.length / 2] ^= 0x5a;
        Path corrupted = Files.write(work.resolve("corrupted.tar.gz"), bytes);
        Path into = work.resolve("kestrel");

        Run run = consume(corrupted, SHA256, VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).as(run.all()).isNotZero();
        assertThat(run.err()).contains("SHA-256", "does not match the pin", SHA256);
        assertThat(into).doesNotExist();
    }

    @Test
    void aTruncatedArchiveIsRefusedAndNothingIsUnpacked(@TempDir Path work) throws Exception {
        requirePin();
        byte[] bytes = Files.readAllBytes(Paths.get(ARCHIVE));
        Path truncated = Files.write(work.resolve("truncated.tar.gz"), java.util.Arrays.copyOf(bytes, bytes.length / 2));
        Path into = work.resolve("kestrel");

        Run run = consume(truncated, SHA256, VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("does not match the pin");
        assertThat(into).doesNotExist();
    }

    @Test
    void anArchiveThatIsNotTheOneThePinNamesIsRefused(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");
        String otherPin = "0".repeat(64);

        Run run = consume(Paths.get(ARCHIVE), otherPin, VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("does not match the pin").contains(otherPin);
        assertThat(into).doesNotExist();
    }

    @Test
    void anArchiveMissingEntirelyIsRefusedWithItsName(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        Run run = consume(work.resolve("not-there.tar.gz"), SHA256, VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("archive not found").contains("not-there.tar.gz");
        assertThat(into).doesNotExist();
    }

    @Test
    void anArtifactSubstitutedInsideAnArchiveThatMatchesItsPinIsStillRefused(@TempDir Path work) throws Exception {
        requirePin();
        Path content = unpacked(work);
        Path jar = files(content.resolve("repo")).stream()
                .filter(p -> p.getFileName().toString().matches("kestrel-core-.*\\.jar"))
                .filter(p -> !p.getFileName().toString().matches(".*-(sources|javadoc)\\.jar"))
                .findFirst().orElseThrow();
        Files.write(jar, "not the jar the manifest lists".getBytes(StandardCharsets.UTF_8));
        Path substituted = pack(work, content, "substituted.tar.gz");
        Path into = work.resolve("kestrel");

        // The pin names the substituted archive itself, so only the manifest inside can tell.
        Run run = consume(substituted, sha256(substituted), VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).as(run.all()).isNotZero();
        assertThat(run.err()).contains("does not match the manifest").contains(jar.getFileName().toString());
        assertThat(into).doesNotExist();
    }

    @Test
    void anArtifactAddedToTheArchiveIsRefused(@TempDir Path work) throws Exception {
        requirePin();
        Path content = unpacked(work);
        Files.writeString(content.resolve("repo/studio/goodlabs/kafka/kestrel/extra.jar"), "unlisted");
        Path added = pack(work, content, "added.tar.gz");
        Path into = work.resolve("kestrel");

        Run run = consume(added, sha256(added), VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("not listed in the manifest").contains("extra.jar");
        assertThat(into).doesNotExist();
    }

    @Test
    void aPlatformArtifactMissingFromTheArchiveIsRefusedNamingTheFile(@TempDir Path work) throws Exception {
        requirePin();
        Path content = unpacked(work);
        Path jar = sidecarJarOf(content, PLATFORM);
        Files.delete(jar);
        Path incomplete = pack(work, content, "incomplete.tar.gz");
        Path into = work.resolve("kestrel");

        Run run = consume(incomplete, sha256(incomplete), VERSION, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("is missing").contains(jar.getFileName().toString());
        assertThat(into).doesNotExist();
    }

    @Test
    void aPlatformTheArchiveDoesNotCoverIsRefusedSayingWhichOnesItDoes(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of("KESTREL_PIN_PLATFORM", "plan9-amd64"), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("no sidecar for platform plan9-amd64").contains("covers").contains(PLATFORM);
        assertThat(into).doesNotExist();
    }

    @Test
    void aVersionThatIsNotTheOneInTheArchiveIsRefused(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        String otherVersion = VERSION + "-different";
        Run run = consume(Paths.get(ARCHIVE), SHA256, otherVersion, into, Map.of(), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains(otherVersion).contains(VERSION);
        assertThat(into).doesNotExist();
    }

    @Test
    void aPinRequiresExplicitOptInOnlyForSnapshots(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of());

        if (VERSION.endsWith("-SNAPSHOT")) {
            assertThat(run.exit()).isNotZero();
            assertThat(run.err()).contains("is a SNAPSHOT").contains("--allow-snapshot");
            assertThat(into).doesNotExist();
        } else {
            assertThat(run.exit()).as(run.all()).isZero();
            assertThat(into.resolve("repo")).isDirectory();
        }
    }

    @Test
    void aJavaHomeWithoutAJavaIsRefusedAndNothingIsUnpacked(@TempDir Path work) throws Exception {
        requirePin();
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of("JAVA_HOME", work.resolve("no-jre-here").toString()), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("JAVA_HOME").contains("no-jre-here").contains("no java");
        assertThat(into).doesNotExist();
    }

    @Test
    void aJavaOlderThanTheDeclaredMinimumIsRefusedSayingBoth(@TempDir Path work) throws Exception {
        requirePin();
        int minimum = Integer.parseInt(readManifest(unpacked(work)).getProperty("java.minimum"));
        int older = minimum - 1;
        Path home = Files.createDirectories(work.resolve("old-jre/bin"));
        Path fake = home.resolve("java");
        Files.writeString(fake, "#!/bin/sh\necho 'openjdk version \"" + older + ".0.2\"' >&2\n");
        fake.toFile().setExecutable(true);
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of("JAVA_HOME", work.resolve("old-jre").toString()), allowSnapshot());

        assertThat(run.exit()).as(run.all()).isNotZero();
        assertThat(run.err()).contains("Java " + minimum + " or newer").contains("found Java " + older);
        assertThat(into).doesNotExist();
    }

    @Test
    void aJavaWhoseVersionCannotBeReadIsRefusedNotAssumed(@TempDir Path work) throws Exception {
        requirePin();
        Path home = Files.createDirectories(work.resolve("jreX/bin"));
        Path fake = home.resolve("java");
        Files.writeString(fake, "#!/bin/sh\necho 'what is a version'\n");
        fake.toFile().setExecutable(true);
        Path into = work.resolve("kestrel");

        Run run = consumeGenuine(into, Map.of("JAVA_HOME", work.resolve("jreX").toString()), allowSnapshot());

        assertThat(run.exit()).isNotZero();
        assertThat(run.err()).contains("could not read the Java version");
        assertThat(into).doesNotExist();
    }
}
