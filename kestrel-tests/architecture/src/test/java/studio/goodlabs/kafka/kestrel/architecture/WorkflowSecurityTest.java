package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

/**
 * Credential isolation (#31) is checked from the workflow files, not left to convention:
 *
 * <ul>
 *   <li>a workflow that runs for a pull request or a push references no secret except the read-only
 *       {@code GITHUB_TOKEN} and has no write permission, so a pull request can never publish;
 *   <li>the release workflow is only ever started by hand, gives every job explicit permissions, keeps
 *       secrets and write permissions in a job that runs in a protected environment and only for a real
 *       (not dry-run) release, and pins every action to a commit.
 * </ul>
 */
class WorkflowSecurityTest {

    private static final Pattern SECRET = Pattern.compile("secrets\\.([A-Za-z0-9_]+)");
    private static final Pattern PINNED = Pattern.compile("[^@]+@[0-9a-f]{40}( .*)?");

    private static Path workflows() {
        // Gradle runs the tests of a module with the module directory as the working directory.
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.isDirectory(dir.resolve(".github/workflows"))) {
            dir = dir.getParent();
        }
        assertThat(dir).as("the repository root, found from the working directory").isNotNull();
        return dir.resolve(".github/workflows");
    }

    private static Map<String, Object> load(Path file) throws IOException {
        try (var in = Files.newInputStream(file)) {
            Object doc = new Yaml().load(in);
            assertThat(doc).as(file + " is a YAML mapping").isInstanceOf(Map.class);
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) doc;
            return map;
        }
    }

    /** YAML 1.1 reads the key {@code on} as the boolean true. */
    private static Map<String, Object> triggers(Map<String, Object> workflow) {
        Object on = workflow.containsKey("on") ? workflow.get("on") : workflow.get(Boolean.TRUE);
        if (on instanceof Map<?, ?> m) {
            @SuppressWarnings("unchecked")
            Map<String, Object> triggers = (Map<String, Object>) m;
            return triggers;
        }
        if (on instanceof String s) {
            return Map.of(s, Map.of());
        }
        if (on instanceof List<?> l) {
            Map<String, Object> triggers = new java.util.HashMap<>();
            l.forEach(t -> triggers.put(String.valueOf(t), Map.of()));
            return triggers;
        }
        throw new AssertionError("a workflow without triggers: " + workflow.keySet());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Map<String, Object>> jobs(Map<String, Object> workflow) {
        return (Map<String, Map<String, Object>>) workflow.get("jobs");
    }

    private static List<String> secretsIn(Object node) {
        List<String> found = new ArrayList<>();
        var matcher = SECRET.matcher(new Yaml().dump(node));
        while (matcher.find()) {
            found.add(matcher.group(1));
        }
        return found;
    }

    private static List<Path> workflowFiles() throws IOException {
        try (Stream<Path> files = Files.list(workflows())) {
            return files.filter(f -> f.toString().endsWith(".yml") || f.toString().endsWith(".yaml")).sorted().toList();
        }
    }

    @Test
    void aWorkflowThatRunsForAPullRequestOrAPushHasNoSecretAndNoWritePermission() throws IOException {
        for (Path file : workflowFiles()) {
            Map<String, Object> workflow = load(file);
            Map<String, Object> triggers = triggers(workflow);
            boolean automatic = triggers.containsKey("pull_request") || triggers.containsKey("pull_request_target")
                    || triggers.containsKey("push") || triggers.containsKey("schedule");
            if (!automatic) {
                continue;
            }
            String name = file.getFileName().toString();
            assertThat(triggers).as(name + " must not use pull_request_target, which runs with a write token").doesNotContainKey("pull_request_target");
            assertThat(secretsIn(workflow)).as(name + " runs automatically, so it may not reference a secret")
                    .allMatch(s -> s.equals("GITHUB_TOKEN"));
            assertThat(workflow.get("permissions")).as(name + " declares its permissions at the top").isInstanceOf(Map.class);
            assertThat(new Yaml().dump(workflow)).as(name + " must not grant a write permission")
                    .doesNotContain(": write");
            jobs(workflow).forEach((job, definition) ->
                    assertThat(definition.get("environment")).as(name + "/" + job + " runs automatically, so it may not use a protected environment").isNull());
        }
    }

    private static final List<String> RELEASE_WORKFLOWS = List.of("release.yml", "release-finalize.yml");

    @Test
    void theReleaseWorkflowsAreOnlyStartedByHand() throws IOException {
        for (String file : RELEASE_WORKFLOWS) {
            Map<String, Object> workflow = load(workflows().resolve(file));

            assertThat(triggers(workflow).keySet()).as(file).containsExactly("workflow_dispatch");
        }
    }

    @Test
    void secretsAndWritePermissionsExistOnlyInTheProtectedPublishJob() throws IOException {
        Map<String, Object> release = load(workflows().resolve("release.yml"));
        Map<String, Object> finalize = load(workflows().resolve("release-finalize.yml"));

        assertThat(release.get("permissions")).as("the default token has no permission").isEqualTo(Map.of());
        assertThat(finalize.get("permissions")).as("the default token has no permission").isEqualTo(Map.of());
        jobs(release).forEach((name, job) -> {
            Object permissions = job.get("permissions");
            assertThat(permissions).as("release job " + name + " declares its permissions").isInstanceOf(Map.class);
            boolean writes = new Yaml().dump(permissions).contains(": write");
            List<String> secrets = secretsIn(job).stream().filter(s -> !s.equals("GITHUB_TOKEN")).toList();
            if (name.equals("publish")) {
                assertThat(job.get("environment")).as("the publishing job runs in the protected environment").isEqualTo("release");
                assertThat(String.valueOf(job.get("if"))).as("and only for a real release").contains("dry_run");
                assertThat(job.get("needs")).as("and only after verification").isEqualTo("verify");
            } else {
                assertThat(secrets).as("job " + name + " has no secret").isEmpty();
                assertThat(writes).as("job " + name + " cannot write").isFalse();
                assertThat(job.get("environment")).as("job " + name + " is not in the protected environment").isNull();
            }
        });
        assertThat(jobs(release)).containsKey("publish");

        assertThat(jobs(finalize)).as("the finalization is one job").containsOnlyKeys("finalize");
        Map<String, Object> job = jobs(finalize).get("finalize");
        assertThat(job.get("environment")).as("the finalization runs in the protected environment").isEqualTo("release");
        assertThat(job.get("permissions")).as("and may write only the contents (the tag and the release), and read the record")
                .isEqualTo(Map.of("contents", "write", "actions", "read"));
    }

    /**
     * Running the finalization again must never put a version up twice, so it can only read Central and
     * publish the draft: it holds no upload, no handoff and no build.
     */
    @Test
    void theFinalizationUploadsNothingAndCreatesNoRelease() throws IOException {
        String text = Files.readString(workflows().resolve("release-finalize.yml"));

        assertThat(text)
                .doesNotContain("publishAllPublications")
                .doesNotContain("central-handoff")
                .doesNotContain("gradlew")
                .doesNotContain("upload-artifact")
                .doesNotContain("gh release create")
                .contains("central-published.sh")
                .contains("verify-draft.sh")
                .contains("verify-record.sh")
                .contains("tag-absent.sh")
                .contains("tag-commit.sh");
    }

    /** The GitHub Release is made a draft, so nothing is public and no tag exists until Central has published. */
    @Test
    void theReleaseWorkflowOnlyEverCreatesADraft() throws IOException {
        String text = Files.readString(workflows().resolve("release.yml"));

        assertThat(text).contains("gh release create");
        assertThat(text.lines().filter(line -> line.contains("gh release create")).count()).isEqualTo(1);
        int start = text.indexOf("gh release create");
        String command = text.substring(start, text.indexOf("echo", start));
        assertThat(command).as("the draft flag is on the creation command").contains("--draft");
        assertThat(text).doesNotContain("draft=false");
    }

    /**
     * An unauthenticated {@code git ls-remote} cannot tell "no such tag" from "could not ask" once its exit
     * code is read as a yes or no (#115), so the tag is looked up through the authenticated API scripts, which
     * accept only a 404 as absence.
     */
    @Test
    void theTagIsNeverLookedUpWithAnUnauthenticatedGitCall() throws IOException {
        for (String file : RELEASE_WORKFLOWS) {
            String text = Files.readString(workflows().resolve(file));

            assertThat(text).as(file).doesNotContain("ls-remote").contains("tag-absent.sh");
        }
    }

    /** The draft is compared with a record nobody can edit, which exists before the draft does. */
    @Test
    void thePreparationRecordIsKeptBeforeTheDraftIsCreated() throws IOException {
        String text = Files.readString(workflows().resolve("release.yml"));

        int record = text.indexOf("name: preparation-");
        int draft = text.indexOf("gh release create");
        assertThat(record).as("the record is uploaded").isPositive();
        assertThat(record).as("before the draft is created").isLessThan(draft);
    }

    @Test
    void everyActionOfTheReleaseWorkflowsIsPinnedToACommit() throws IOException {
        for (String file : RELEASE_WORKFLOWS) {
            Map<String, Object> workflow = load(workflows().resolve(file));

            jobs(workflow).forEach((name, job) -> {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> steps = (List<Map<String, Object>>) job.get("steps");
                steps.stream().map(step -> step.get("uses")).filter(java.util.Objects::nonNull).forEach(uses ->
                        assertThat(String.valueOf(uses)).as(file + "/" + name + " step uses a pinned action").matches(PINNED));
            });
        }
    }
}
