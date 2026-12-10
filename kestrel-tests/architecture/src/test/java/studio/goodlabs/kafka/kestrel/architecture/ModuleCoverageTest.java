// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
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
            "kestrel-tests/backend-contract",
            // The conformance model, catalogue and reference fixture (#26): test infrastructure for the same reason.
            "kestrel-tests/simulator-conformance",
            // Deterministic time and execution for tests of KESTREL itself (#295): test infrastructure, published by nothing.
            "kestrel-tests/determinism",
            // A standalone consumer project with its own settings: it resolves only published KESTREL artifacts and
            // holds the example system under test the documentation shows. It is not in the production module graph.
            "kestrel-consumer-acceptance");

    private static final Set<String> SKIPPED_DIRECTORIES = Set.of("build", ".gradle", ".git", "node_modules");

    /**
     * Where agent tooling checks out independent copies of this repository ({@code .claude/worktrees/<name>}). Each is another
     * checkout, not a module of this one, so it is not walked. Only this one directory at the repository root: a module elsewhere
     * that happens to have a directory of that name is still inspected.
     */
    private static final Path AGENT_WORKTREES = Path.of(".claude", "worktrees");

    /** The module directories (relative, with '/'; "." is the repository root) that have a Java source under {@code src/main/java}. */
    static Set<String> modulesWithProductionJava(Path root) {
        return modulesWithProductionJava(root, directory -> { });
    }

    /**
     * As above, reporting every directory it enters. Directories that cannot hold production sources are
     * pruned, not walked and filtered afterwards: a built repository holds a great deal of generated output.
     */
    static Set<String> modulesWithProductionJava(Path root, Consumer<Path> entered) {
        Set<String> modules = new TreeSet<>();
        try {
            Files.walkFileTree(root, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attributes) {
                    if (!directory.equals(root) && SKIPPED_DIRECTORIES.contains(directory.getFileName().toString())) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    if (root.relativize(directory).equals(AGENT_WORKTREES)) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    entered.accept(directory);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    if (file.getFileName().toString().endsWith(".java")) {
                        moduleOf(root.relativize(file)).ifPresent(modules::add);
                    }
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return modules;
    }

    /**
     * The module a file belongs to: everything before {@code src/main/java}, "." for the repository root
     * itself, or empty if the file is not under one.
     */
    private static Optional<String> moduleOf(Path relative) {
        String path = relative.toString().replace('\\', '/');
        if (path.startsWith("src/main/java/")) {
            return Optional.of(".");
        }
        int at = path.indexOf("/src/main/java/");
        return at < 0 ? Optional.empty() : Optional.of(path.substring(0, at));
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

    @Test
    void independentAgentWorktreesAreNotModulesOfTheCheckoutButRealUnenrolledModulesStillAre(@TempDir Path root) throws IOException {
        java(root, ".claude/worktrees/other-branch/kestrel-domain", "src/main/java/p");
        java(root, ".claude/worktrees/other-branch/kestrel-adapters/new-adapter", "src/main/java/p");
        java(root, "kestrel-domain", "src/main/java/p");
        java(root, "kestrel-adapters/new-adapter", "src/main/java/p");
        // the exclusion is that one directory of the root, not any directory of that name anywhere
        java(root, "kestrel-dist/sneaky/.claude/worktrees/x", "src/main/java/p");

        assertThat(uncovered(root, Set.of("kestrel-domain"), Set.of()))
                .containsExactly("kestrel-adapters/new-adapter", "kestrel-dist/sneaky/.claude/worktrees/x");
    }

    @Test
    void productionJavaDirectlyUnderTheRepositoryRootIsDetected(@TempDir Path root) throws IOException {
        Path file = root.resolve("src/main/java/p/A.java");
        Files.createDirectories(file.getParent());
        Files.writeString(file, "class A {}");

        assertThat(uncovered(root, Set.of("kestrel-domain"), Set.of())).containsExactly(".");
    }

    @Test
    void directoriesThatCannotHoldSourcesAreNeverEntered(@TempDir Path root) throws IOException {
        java(root, "kestrel-domain", "src/main/java/p");
        java(root, "kestrel-domain", "build/generated/p");
        java(root, "kestrel-domain", ".gradle/caches/p");
        java(root, "node_modules/lib", "src/main/java/p");
        java(root, "other", ".git/objects");

        List<Path> entered = new ArrayList<>();
        Set<String> found = modulesWithProductionJava(root, directory -> entered.add(root.relativize(directory)));

        assertThat(found).containsExactly("kestrel-domain");
        assertThat(entered).as("the walk did enter the directories that can hold sources").isNotEmpty();
        for (Path directory : entered) {
            for (Path part : directory) {
                assertThat(SKIPPED_DIRECTORIES)
                        .as("a skipped directory is pruned, so nothing at or below it is entered: " + directory)
                        .doesNotContain(part.toString());
            }
        }
    }
}
