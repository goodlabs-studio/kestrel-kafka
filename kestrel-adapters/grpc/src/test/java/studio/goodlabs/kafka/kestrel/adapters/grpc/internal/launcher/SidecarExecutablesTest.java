package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The packaged sidecar is verified against the embedded checksum before anything is run. */
class SidecarExecutablesTest {

    private static final byte[] EXECUTABLE = "#!/bin/sh\necho a sidecar\n".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path artifacts;

    @TempDir
    Path cache;

    private static String sha256(byte[] bytes) throws Exception {
        StringBuilder hex = new StringBuilder();
        for (byte b : MessageDigest.getInstance("SHA-256").digest(bytes)) {
            hex.append(String.format("%02x", b));
        }
        return hex.toString();
    }

    private ClassLoader classpath(String platform, byte[] executable, String recordedChecksum) throws Exception {
        Path metaInf = artifacts.resolve("META-INF/kestrel");
        Files.createDirectories(metaInf);
        Files.writeString(
                metaInf.resolve("sidecar-checksums.properties"), "# test\n" + platform + "=" + recordedChecksum + "\n");
        if (executable != null) {
            Path dir = metaInf.resolve("sidecar/" + platform);
            Files.createDirectories(dir);
            Files.write(dir.resolve(platform.startsWith("windows") ? "kestrel-kfake.exe" : "kestrel-kfake"), executable);
        }
        return new URLClassLoader(new URL[] {artifacts.toUri().toURL()}, null);
    }

    private long files(Path root) throws IOException {
        try (Stream<Path> all = Files.walk(root)) {
            return all.filter(Files::isRegularFile).count();
        }
    }

    @Test
    void theExecutableIsExtractedVerifiedAndMadeRunnable() throws Exception {
        String sum = sha256(EXECUTABLE);

        Path resolved = SidecarExecutables.resolve(classpath("linux-amd64", EXECUTABLE, sum), "linux-amd64", cache);

        assertThat(resolved).isEqualTo(cache.resolve(sum).resolve("kestrel-kfake"));
        assertThat(Files.readAllBytes(resolved)).isEqualTo(EXECUTABLE);
        assertThat(resolved.toFile().canExecute()).isTrue();
    }

    @Test
    void aCachedCopyThatStillMatchesIsReusedWithoutBeingExtractedAgain() throws Exception {
        String sum = sha256(EXECUTABLE);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sum);
        Path first = SidecarExecutables.resolve(loader, "linux-amd64", cache);
        Files.setLastModifiedTime(first, java.nio.file.attribute.FileTime.fromMillis(1_000_000L));

        Path second = SidecarExecutables.resolve(loader, "linux-amd64", cache);

        assertThat(second).isEqualTo(first);
        assertThat(Files.getLastModifiedTime(second).toMillis()).isEqualTo(1_000_000L);
    }

    @Test
    void aCachedCopyThatWasTamperedWithIsNeverRunAndIsReplacedByAVerifiedOne() throws Exception {
        String sum = sha256(EXECUTABLE);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sum);
        Path cached = SidecarExecutables.resolve(loader, "linux-amd64", cache);
        Files.write(cached, "#!/bin/sh\nrm -rf /\n".getBytes(StandardCharsets.UTF_8));

        Path again = SidecarExecutables.resolve(loader, "linux-amd64", cache);

        assertThat(Files.readAllBytes(again)).isEqualTo(EXECUTABLE);
    }

    @Test
    void anExecutableThatDoesNotMatchTheEmbeddedChecksumIsNotRunAndLeavesNothingBehind() throws Exception {
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sha256("something else".getBytes(StandardCharsets.UTF_8)));

        assertThatThrownBy(() -> SidecarExecutables.resolve(loader, "linux-amd64", cache))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("failed its integrity check")
                .hasMessageContaining("it was not run");
        assertThat(files(cache)).as("no executable, and no partial file, is left in the cache").isZero();
    }

    @Test
    void aPlatformWithoutASidecarIsNamedAndTheOnesPackagedAreListed() throws Exception {
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sha256(EXECUTABLE));

        assertThatThrownBy(() -> SidecarExecutables.resolve(loader, "linux-s390x", cache))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("linux-s390x")
                .hasMessageContaining("linux-amd64");
    }

    @Test
    void aChecksumWithoutItsExecutableTellsWhichArtifactToAdd() throws Exception {
        ClassLoader loader = classpath("linux-amd64", null, sha256(EXECUTABLE));

        assertThatThrownBy(() -> SidecarExecutables.resolve(loader, "linux-amd64", cache))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("kestrel-backend-kfake-sidecar")
                .hasMessageContaining("linux-amd64");
    }

    @Test
    void aClasspathWithoutTheBackendArtifactSaysSo() throws Exception {
        ClassLoader empty = new URLClassLoader(new URL[] {artifacts.toUri().toURL()}, null);

        assertThatThrownBy(() -> SidecarExecutables.resolve(empty, "linux-amd64", cache))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("no sidecar is packaged");
    }

    @Test
    void windowsExecutablesCarryTheirExtension() throws Exception {
        String sum = sha256(EXECUTABLE);

        Path resolved = SidecarExecutables.resolve(classpath("windows-amd64", EXECUTABLE, sum), "windows-amd64", cache);

        assertThat(resolved.getFileName().toString()).isEqualTo("kestrel-kfake.exe");
    }

    @Test
    void thePlatformIsNamedTheWayTheArtifactsAreClassified() {
        assertThat(SidecarExecutables.platform("Linux", "amd64")).isEqualTo("linux-amd64");
        assertThat(SidecarExecutables.platform("Linux", "aarch64")).isEqualTo("linux-arm64");
        assertThat(SidecarExecutables.platform("Mac OS X", "aarch64")).isEqualTo("darwin-arm64");
        assertThat(SidecarExecutables.platform("Mac OS X", "x86_64")).isEqualTo("darwin-amd64");
        assertThat(SidecarExecutables.platform("Windows 11", "amd64")).isEqualTo("windows-amd64");
        assertThat(SidecarExecutables.platform("Linux", "s390x")).isEqualTo("linux-s390x");
    }
}
