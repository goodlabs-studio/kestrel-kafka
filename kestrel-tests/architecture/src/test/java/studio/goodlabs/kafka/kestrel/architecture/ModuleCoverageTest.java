package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Every module with production Java is inspected by the architecture rules (ADR-0001). The build enrols
 * modules from the Gradle project graph; this checks that against the files on disk, which do not depend
 * on the build: a module with Java sources that is neither enrolled nor deliberately exempt, including one
 * that was never included in {@code settings.gradle.kts}, fails here instead of being silently skipped.
 */
class ModuleCoverageTest {

    /**
     * Modules that hold Java in {@code src/main} and are deliberately not architecture-scanned. Each one
     * needs a reason, and adding one is a decision to review.
     */
    private static final Set<String> EXEMPT = Set.of(
            // The backend contract suite: test infrastructure that lives in src/main so that backends can
            // depend on it. It is a library for tests, not a production module.
            "kestrel-tests/backend-contract");

    private static final Set<String> SKIPPED_DIRECTORIES = Set.of("build", ".gradle", ".git", "node_modules");

    /** The module directories (relative, with '/') that have a Java source under {@code src/main/java}. */
    static Set<String> modulesWithProductionJava(Path root) {
        Set<String> modules = new TreeSet<>();
        try (Stream<Path> walk = Files.walk(root)) {
            walk.filter(Files::isRegularFile)
                    .filter(file -> file.getFileName().toString().endsWith(".java"))
                    .filter(file -> !passesThroughSkippedDirectory(root.relativize(file)))
                    .forEach(file -> moduleOf(root.relativize(file)).ifPresent(modules::add));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return modules;
    }

    private static boolean passesThroughSkippedDirectory(Path relative) {
        for (Path part : relative) {
            if (SKIPPED_DIRECTORIES.contains(part.toString())) {
                return true;
            }
        }
        return false;
    }

    /** The module a file belongs to: everything before {@code src/main/java}, or empty if it is not under one. */
    private static java.util.Optional<String> moduleOf(Path relative) {
        String path = relative.toString().replace('\\', '/');
        int at = path.indexOf("/src/main/java/");
        return at < 0 ? java.util.Optional.empty() : java.util.Optional.of(path.substring(0, at));
    }

    /** Modules with production Java that are neither enrolled nor exempt. */
    static List<String> uncovered(Path root, Set<String> enrolled, Set<String> exempt) {
        return modulesWithProductionJava(root).stream()
                .filter(module -> !enrolled.contains(module) && !exempt.contains(module))
                .toList();
    }

    private static Set<String> enrolledByTheBuild() {
        String property = System.getProperty("kestrel.enrolledModules");
        assertThat(property).as("set by the build: the modules it put on the architecture test classpath").isNotNull();
        return Set.of(Arrays.stream(property.split(",")).filter(name -> !name.isBlank()).toArray(String[]::new));
    }

    private static Path repositoryRoot() {
        String property = System.getProperty("kestrel.repositoryRoot");
        assertThat(property).as("set by the build: the repository root").isNotNull();
        return Path.of(property);
    }

    // ---- the repository

    @Test
    void everyModuleWithProductionJavaIsInspected() {
        assertThat(uncovered(repositoryRoot(), enrolledByTheBuild(), EXEMPT))
                .as("modules with production Java that the architecture rules do not see: they are enrolled "
                        + "automatically unless they sit under :kestrel-tests, :kestrel-dist, :kestrel-spikes or the "
                        + "Go backend, or are missing from settings.gradle.kts")
                .isEmpty();
    }

    @Test
    void theEnrolmentWasActuallyDiscovered() {
        assertThat(enrolledByTheBuild())
                .contains("kestrel-domain", "kestrel-application", "kestrel-adapters/grpc")
                .allSatisfy(module -> assertThat(repositoryRoot().resolve(module)).isDirectory());
    }

    @Test
    void theExemptionsStillExist() {
        assertThat(EXEMPT)
                .as("an exemption for a module that no longer has Java would hide a later one of the same name")
                .allSatisfy(module -> assertThat(modulesWithProductionJava(repositoryRoot())).contains(module));
    }

    // ---- the detection itself, on trees that have a violation

    private static void java(Path root, String module, String where) throws IOException {
        Path file = root.resolve(module).resolve(where).resolve("A.java");
        Files.createDirectories(file.getParent());
        Files.writeString(file, "class A {}");
    }

    @Test
    void anUnenrolledModuleWithProductionJavaIsDetected(@TempDir Path root) throws IOException {
        java(root, "kestrel-domain", "src/main/java/p");
        java(root, "kestrel-adapters/new-adapter", "src/main/java/p");

        assertThat(uncovered(root, Set.of("kestrel-domain"), Set.of())).containsExactly("kestrel-adapters/new-adapter");
    }

    @Test
    void aModuleOutsideTheNormalPrefixesIsDetectedToo(@TempDir Path root) throws IOException {
        java(root, "kestrel-dist/sneaky", "src/main/java/p");

        assertThat(uncovered(root, Set.of(), Set.of())).containsExactly("kestrel-dist/sneaky");
    }

    @Test
    void enrolledAndExemptModulesAreNotReported(@TempDir Path root) throws IOException {
        java(root, "kestrel-domain", "src/main/java/p");
        java(root, "kestrel-tests/backend-contract", "src/main/java/p");

        assertThat(uncovered(root, Set.of("kestrel-domain"), Set.of("kestrel-tests/backend-contract"))).isEmpty();
    }

    @Test
    void testSourcesAndBuildOutputAreNotProductionJava(@TempDir Path root) throws IOException {
        java(root, "some-module", "src/test/java/p");
        java(root, "some-module", "build/generated/src/main/java/p");
        java(root, "placeholder", "src/main/resources");

        assertThat(uncovered(root, Set.of(), Set.of())).isEmpty();
    }
}
