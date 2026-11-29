// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
    void twoLaunchersCreatingTheSameAbsentCacheDirectoryAtTheSameInstantBothSucceed() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 1000; round++) {
                Path fresh = cache.resolve("dir-" + round).resolve("checksum");
                java.util.concurrent.CyclicBarrier together = new java.util.concurrent.CyclicBarrier(2);
                java.util.concurrent.Callable<Void> create = () -> {
                    together.await(10, java.util.concurrent.TimeUnit.SECONDS);
                    SidecarExecutables.requirePrivateCache(fresh);
                    return null;
                };
                java.util.concurrent.Future<Void> first = pool.submit(create);
                java.util.concurrent.Future<Void> second = pool.submit(create);

                first.get(30, java.util.concurrent.TimeUnit.SECONDS);
                second.get(30, java.util.concurrent.TimeUnit.SECONDS);

                assertThat(fresh).isDirectory();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void twoLaunchersStartingTogetherOnAnAbsentCacheBothGetTheSameVerifiedExecutable() throws Exception {
        String sum = sha256(EXECUTABLE);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sum);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                // A cache that does not exist yet, so both create the directory and its checksum subdirectory.
                Path fresh = cache.resolve("round-" + round);
                java.util.concurrent.CyclicBarrier together = new java.util.concurrent.CyclicBarrier(2);
                java.util.concurrent.Callable<Path> launch = () -> {
                    together.await(10, java.util.concurrent.TimeUnit.SECONDS);
                    return SidecarExecutables.resolve(loader, "linux-amd64", fresh);
                };
                java.util.concurrent.Future<Path> first = pool.submit(launch);
                java.util.concurrent.Future<Path> second = pool.submit(launch);

                Path a = first.get(30, java.util.concurrent.TimeUnit.SECONDS);
                Path b = second.get(30, java.util.concurrent.TimeUnit.SECONDS);

                assertThat(a).isEqualTo(b);
                assertThat(Files.readAllBytes(a)).isEqualTo(EXECUTABLE);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // --- the cache holds code that will be run, so it must be private to its owner (POSIX file systems) ---

    private static boolean posix() {
        return java.nio.file.FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
    }

    @Test
    void aCachedCopyWhoseExecutablePermissionWasRemovedIsMadeRunnableAgain() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(posix());
        String sum = sha256(EXECUTABLE);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sum);
        Path cached = SidecarExecutables.resolve(loader, "linux-amd64", cache);
        Files.setPosixFilePermissions(cached, java.nio.file.attribute.PosixFilePermissions.fromString("rw-r--r--"));
        assertThat(cached.toFile().canExecute()).isFalse();

        Path again = SidecarExecutables.resolve(loader, "linux-amd64", cache);

        assertThat(again.toFile().canExecute()).isTrue();
        assertThat(Files.readAllBytes(again)).isEqualTo(EXECUTABLE);
    }

    @Test
    void aNewCacheIsCreatedReadableAndWritableByItsOwnerOnly() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(posix());
        Path fresh = cache.resolve("new-cache");

        SidecarExecutables.resolve(classpath("linux-amd64", EXECUTABLE, sha256(EXECUTABLE)), "linux-amd64", fresh);

        assertThat(java.nio.file.attribute.PosixFilePermissions.toString(Files.getPosixFilePermissions(fresh)))
                .isEqualTo("rwx------");
    }

    @Test
    void aCacheThatOthersCanWriteIsRefusedAndNothingIsRunFromIt() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(posix());
        Path shared = Files.createDirectory(cache.resolve("shared"));
        Files.setPosixFilePermissions(shared, java.nio.file.attribute.PosixFilePermissions.fromString("rwxrwxrwx"));
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sha256(EXECUTABLE));

        assertThatThrownBy(() -> SidecarExecutables.resolve(loader, "linux-amd64", shared))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("can be written by others");
        assertThat(files(shared)).isZero();
    }

    @Test
    void aCacheThatIsASymbolicLinkIsRefused() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(posix());
        Path real = Files.createDirectory(cache.resolve("real"));
        Path link = cache.resolve("link");
        Files.createSymbolicLink(link, real);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sha256(EXECUTABLE));

        assertThatThrownBy(() -> SidecarExecutables.resolve(loader, "linux-amd64", link))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("symbolic link");
    }

    @Test
    void aCachedExecutableThatIsASymbolicLinkIsNeverFollowed() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(posix());
        String sum = sha256(EXECUTABLE);
        ClassLoader loader = classpath("linux-amd64", EXECUTABLE, sum);
        Path cached = SidecarExecutables.resolve(loader, "linux-amd64", cache);
        Path elsewhere = Files.write(cache.resolve("elsewhere"), EXECUTABLE);
        Files.delete(cached);
        Files.createSymbolicLink(cached, elsewhere);

        Path again = SidecarExecutables.resolve(loader, "linux-amd64", cache);

        assertThat(Files.isSymbolicLink(again)).as("replaced by a real file, not trusted through the link").isFalse();
        assertThat(Files.readAllBytes(again)).isEqualTo(EXECUTABLE);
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
