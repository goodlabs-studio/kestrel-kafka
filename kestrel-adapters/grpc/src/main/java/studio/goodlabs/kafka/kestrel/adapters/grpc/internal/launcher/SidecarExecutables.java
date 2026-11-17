package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import java.util.Properties;
import java.util.TreeSet;

/**
 * Finds the sidecar executable of this platform among the artifacts on the classpath (ADR-0008 C,
 * ADR-0014 C) and makes it ready to run: the checksums the backend artifact embeds say what the
 * executable must be, the platform's sidecar artifact holds it, and it is extracted into a cache
 * keyed by that checksum. <b>Nothing is launched that was not verified against the embedded
 * checksum immediately before</b>, a cached copy included, so a corrupted or replaced file is never
 * run; a copy that does not match is replaced by a fresh extraction, and an extraction that does not
 * match is an error.
 */
final class SidecarExecutables {

    static final String CHECKSUMS = "META-INF/kestrel/sidecar-checksums.properties";
    private static final String EXECUTABLES = "META-INF/kestrel/sidecar/";

    private SidecarExecutables() {}

    /** The platform id the sidecar artifacts are classified by, such as {@code linux-amd64}. */
    static String currentPlatform() {
        return platform(System.getProperty("os.name", ""), System.getProperty("os.arch", ""));
    }

    static String platform(String osName, String osArch) {
        String os = osName.toLowerCase(Locale.ROOT);
        String arch = osArch.toLowerCase(Locale.ROOT);
        String system = os.contains("win")
                ? "windows"
                : os.contains("mac") || os.contains("darwin") ? "darwin" : os.contains("linux") ? "linux" : os.replace(' ', '-');
        String machine = arch.equals("amd64") || arch.equals("x86_64")
                ? "amd64"
                : arch.equals("aarch64") || arch.equals("arm64") ? "arm64" : arch;
        return system + "-" + machine;
    }

    /**
     * @param loader where the artifacts are looked up
     * @param cache where verified copies are kept
     * @throws IOException naming the platform and what is missing or wrong
     */
    static Path resolve(ClassLoader loader, String platform, Path cache) throws IOException {
        Properties checksums = new Properties();
        try (InputStream in = loader.getResourceAsStream(CHECKSUMS)) {
            if (in == null) {
                throw new IOException("no sidecar is packaged on this classpath: " + CHECKSUMS + " is missing, so the "
                        + "kestrel-backend-kfake artifact is not present (or give the executable explicitly)");
            }
            checksums.load(in);
        }
        String expected = checksums.getProperty(platform);
        if (expected == null) {
            throw new IOException("there is no kfake sidecar for the platform " + platform + "; packaged: "
                    + new TreeSet<>(checksums.stringPropertyNames()) + " (or give the executable explicitly)");
        }
        String name = platform.startsWith("windows") ? "kestrel-kfake.exe" : "kestrel-kfake";
        String resource = EXECUTABLES + platform + "/" + name;
        Path directory = cache.resolve(expected);
        Path target = directory.resolve(name);

        if (Files.isRegularFile(target) && expected.equals(sha256(target))) {
            return target;
        }
        Files.createDirectories(directory);
        Path partial = Files.createTempFile(directory, name, ".partial");
        try {
            try (InputStream in = loader.getResourceAsStream(resource)) {
                if (in == null) {
                    throw new IOException("the sidecar artifact for " + platform + " is not on the classpath: " + resource
                            + " is missing (add kestrel-backend-kfake-sidecar with the classifier " + platform + ")");
                }
                Files.copy(in, partial, StandardCopyOption.REPLACE_EXISTING);
            }
            String actual = sha256(partial);
            if (!expected.equals(actual)) {
                throw new IOException("the sidecar for " + platform + " failed its integrity check: its SHA-256 is "
                        + actual + ", but kestrel-backend-kfake embeds " + expected + "; it was not run");
            }
            if (!partial.toFile().setExecutable(true, false)) {
                throw new IOException("could not make the sidecar executable: " + partial);
            }
            Files.move(partial, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(partial);
        }
        // What is launched is the file that was just put in place, checked once more at the last moment.
        if (!expected.equals(sha256(target))) {
            throw new IOException("the sidecar for " + platform + " changed after it was verified: " + target);
        }
        return target;
    }

    static String sha256(Path file) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(file)) {
                byte[] buffer = new byte[64 * 1024];
                for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                    digest.update(buffer, 0, n);
                }
            }
            StringBuilder hex = new StringBuilder();
            for (byte b : digest.digest()) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
