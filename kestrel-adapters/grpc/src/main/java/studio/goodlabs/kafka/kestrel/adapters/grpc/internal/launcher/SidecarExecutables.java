// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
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

    /** One extraction at a time per executable within this JVM. */
    private static final java.util.concurrent.ConcurrentHashMap<Path, Object> LOCKS = new java.util.concurrent.ConcurrentHashMap<>();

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
        requirePrivateCache(cache);
        Path directory = cache.resolve(expected);
        Path target = directory.resolve(name);

        if (usable(target, expected)) {
            return target;
        }
        // Launchers of one JVM extract one at a time; another process may still win the race, which
        // is handled where the file is put in place.
        synchronized (LOCKS.computeIfAbsent(target.toAbsolutePath().normalize(), key -> new Object())) {
            if (usable(target, expected)) {
                return target;
            }
            // Created owner-only whatever the umask is, so a permissive umask cannot make our own cache untrusted.
            requirePrivateCache(directory);
            Path partial = Files.createTempFile(directory, name, ".partial");
            try {
                try (InputStream in = loader.getResourceAsStream(resource)) {
                    if (in == null) {
                        throw new IOException("the sidecar artifact for " + platform + " is not on the classpath: "
                                + resource + " is missing (add kestrel-backend-kfake-sidecar with the classifier "
                                + platform + ")");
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
                try {
                    Files.move(partial, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException e) {
                    // Another process put its own copy in place first, or has the file open, so it
                    // cannot be replaced. That is fine, but only if what is there is the verified file.
                    if (!usable(target, expected)) {
                        throw e;
                    }
                }
            } finally {
                Files.deleteIfExists(partial);
            }
        }
        // What is launched is the file in place, checked once more at the last moment.
        if (!usable(target, expected)) {
            throw new IOException("the sidecar for " + platform + " changed after it was verified: " + target);
        }
        return target;
    }

    /**
     * Whether {@code target} is the verified executable: a real file (a symbolic link is never
     * followed, because what is verified and run must be the file itself), with the expected checksum,
     * that can be run, its permission restored if it had been removed.
     */
    private static boolean usable(Path target, String expected) throws IOException {
        return Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)
                && expected.equals(sha256(target))
                && (target.toFile().canExecute() || target.toFile().setExecutable(true, false));
    }

    /**
     * The cache is where code that will be run is kept, so only its owner may be able to change it:
     * on a POSIX file system it is created readable and writable by its owner alone, and a cache that
     * is a symbolic link, belongs to someone else or can be written by its group or by others is
     * refused rather than trusted. Another file system has no such permissions to check.
     */
    static void requirePrivateCache(Path directory) throws IOException {
        if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
            Path parent = directory.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try {
                if (posix(directory)) {
                    Files.createDirectory(
                            directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                } else {
                    Files.createDirectory(directory);
                }
            } catch (FileAlreadyExistsException e) {
                // Another launcher created it between the check and here. That is fine, but what
                // exists is whatever they made, so it is held to the same checks as any other cache.
            }
        }
        if (Files.isSymbolicLink(directory)) {
            throw new IOException("the sidecar cache " + directory + " is a symbolic link, so it is not trusted; "
                    + "choose a cache-dir that is a real directory of yours");
        }
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("the sidecar cache " + directory + " is not a directory");
        }
        if (!posix(directory)) {
            return;
        }
        String owner = Files.getOwner(directory, LinkOption.NOFOLLOW_LINKS).getName();
        String me = System.getProperty("user.name");
        if (!owner.equals(me)) {
            throw new IOException("the sidecar cache " + directory + " belongs to " + owner + ", not to " + me
                    + ", so it is not trusted; choose a cache-dir of your own");
        }
        Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(directory, LinkOption.NOFOLLOW_LINKS);
        if (permissions.contains(PosixFilePermission.GROUP_WRITE) || permissions.contains(PosixFilePermission.OTHERS_WRITE)) {
            throw new IOException("the sidecar cache " + directory + " can be written by others ("
                    + PosixFilePermissions.toString(permissions) + "), so it is not trusted; remove that permission "
                    + "or choose a cache-dir of your own");
        }
    }

    private static boolean posix(Path path) {
        return path.getFileSystem().supportedFileAttributeViews().contains("posix");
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
