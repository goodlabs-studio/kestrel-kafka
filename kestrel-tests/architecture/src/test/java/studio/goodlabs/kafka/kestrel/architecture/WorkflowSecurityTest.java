// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
 * Credential isolation (#31, #268) is checked from the workflow files, not left to convention:
 *
 * <ul>
 *   <li>a workflow that runs for a pull request or a push, other than the release workflow, references no secret except the
 *       read-only {@code GITHUB_TOKEN} and has no write permission, so a pull request can never publish;
 *   <li>the release workflow runs only for a push to main (Release Please) or by hand (a retry), uses no protected environment,
 *       gives every job explicit permissions, holds the one secret {@code RELEASE_PLEASE_TOKEN} in the job that runs Release
 *       Please only, builds in a read-only job, publishes in a job that builds nothing, publishes a draft only after the assets
 *       it uploaded were checked, and pins every action to a commit.
 * </ul>
 */
class WorkflowSecurityTest {

    private static final Pattern SECRET = Pattern.compile("secrets\\.([A-Za-z0-9_]+)");
    private static final Pattern PINNED = Pattern.compile("[^@]+@[0-9a-f]{40}( .*)?");
    private static final String RELEASE_WORKFLOW = "release.yml";
    private static final String RELEASE_TOKEN = "RELEASE_PLEASE_TOKEN";
    private static final String PAGES_WORKFLOW = "docs-pages.yml";

    private static Path repositoryRoot() {
        // Gradle runs the tests of a module with the module directory as the working directory.
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.isDirectory(dir.resolve(".github/workflows"))) {
            dir = dir.getParent();
        }
        assertThat(dir).as("the repository root, found from the working directory").isNotNull();
        return dir;
    }

    private static Path workflows() {
        return repositoryRoot().resolve(".github/workflows");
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
            String name = file.getFileName().toString();
            if (!automatic || name.equals(RELEASE_WORKFLOW)) {
                continue;
            }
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

    @Test
    void theReleaseWorkflowRunsOnlyForAPushToMainOrByHand() throws IOException {
        Map<String, Object> workflow = load(workflows().resolve(RELEASE_WORKFLOW));
        Map<String, Object> triggers = triggers(workflow);

        assertThat(triggers.keySet()).as("never a pull request, a tag or a schedule").containsExactlyInAnyOrder("push", "workflow_dispatch");
        assertThat(triggers.get("push")).as("a push to main only").isEqualTo(Map.of("branches", List.of("main")));
        assertThat(workflow.get("permissions")).as("the default token has no permission").isEqualTo(Map.of());
        assertThat(jobs(workflow).values()).as("no protected environment: merging the release PR, or recovering an unpublished candidate, is the authorization")
                .allSatisfy(job -> assertThat(job.get("environment")).isNull());
        @SuppressWarnings("unchecked")
        Map<String, Object> dispatch = (Map<String, Object>) triggers.get("workflow_dispatch");
        @SuppressWarnings("unchecked")
        Map<String, Object> inputs = (Map<String, Object>) dispatch.get("inputs");
        assertThat(inputs.keySet()).as("a retry names the tag; recovery also names the commit and the recover flag")
                .contains("tag", "sha", "recover");
    }

    @Test
    void onlyTheReleasePleaseJobHoldsTheReleaseTokenAndTheBuildCannotWrite() throws IOException {
        Map<String, Object> workflow = load(workflows().resolve(RELEASE_WORKFLOW));

        assertThat(secretsIn(workflow)).as("the only secret there is").allMatch(s -> s.equals(RELEASE_TOKEN));
        jobs(workflow).forEach((name, job) -> {
            assertThat(job.get("permissions")).as("release job " + name + " declares its permissions").isInstanceOf(Map.class);
            List<String> secrets = secretsIn(job);
            if (name.equals("release-please")) {
                assertThat(secrets).as("the job that runs Release Please holds the token").isNotEmpty().containsOnly(RELEASE_TOKEN);
                assertThat(String.valueOf(job.get("if"))).as("and runs for a push only: a retry never runs Release Please").contains("push");
            } else {
                assertThat(secrets).as("job " + name + " has no secret").isEmpty();
            }
        });
        assertThat(jobs(workflow).get("build").get("permissions")).as("the build reads the repository and nothing else")
                .isEqualTo(Map.of("contents", "read"));
        assertThat(jobs(workflow).get("recover").get("permissions")).as("recovery writes the draft and nothing else")
                .isEqualTo(Map.of("contents", "write"));
        assertThat(jobs(workflow).get("publish").get("permissions")).as("the publication writes the contents and nothing else")
                .isEqualTo(Map.of("contents", "write"));
        assertThat(jobs(workflow).get("publish").get("needs")).as("and only after the build").isEqualTo(List.of("resolve", "build"));
        assertThat(String.valueOf(jobs(workflow).get("recover").get("if"))).as("recovery runs only by hand")
                .contains("workflow_dispatch").contains("recover");
    }

    /** The publication reads the assets from where the build's artifact is downloaded: the upload's root is the assets directory itself. */
    @Test
    @SuppressWarnings("unchecked")
    void thePublicationReadsTheAssetsWhereTheyAreDownloaded() throws IOException {
        Map<String, Map<String, Object>> jobs = jobs(load(workflows().resolve(RELEASE_WORKFLOW)));
        String uploaded = steps(jobs.get("build"), "actions/upload-artifact").get("path").toString().trim();
        Map<String, Object> publish = jobs.get("publish");
        String downloaded = steps(publish, "actions/download-artifact").get("path").toString();
        String assetDir = ((Map<String, Object>) ((Map<String, Object>) ((List<Object>) publish.get("steps")).stream()
                .filter(s -> ((Map<String, Object>) s).containsKey("env")).findFirst().orElseThrow()).get("env")).get("ASSET_DIR").toString();

        assertThat(uploaded).as("the build uploads the assets directory").isEqualTo("build/release/assets/");
        assertThat(assetDir).as("so its files land directly in the download directory, which is where the script looks").isEqualTo(downloaded);
    }

    /** The {@code with} block of the step of a job that uses the action. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> steps(Map<String, Object> job, String action) {
        return ((List<Map<String, Object>>) job.get("steps")).stream()
                .filter(s -> String.valueOf(s.get("uses")).startsWith(action)).findFirst().orElseThrow()
                .entrySet().stream().filter(e -> e.getKey().equals("with")).map(e -> (Map<String, Object>) e.getValue()).findFirst().orElseThrow();
    }

    /** What publishes builds nothing, so no repository build code runs with a write token. */
    @Test
    void thePublicationBuildsNothing() throws IOException {
        Map<String, Object> job = jobs(load(workflows().resolve(RELEASE_WORKFLOW))).get("publish");
        String text = new Yaml().dump(job);

        assertThat(text).doesNotContain("gradle").doesNotContain("setup-java").doesNotContain("setup-go").contains("release-publish.sh");
    }

    /**
     * Release Please makes the release a draft (nothing public, no tag). The workflow never creates a release and publishes the
     * draft in one place, release-publish.sh, after the upload and its verification; the tag is created by that publication.
     */
    @Test
    void aDraftIsPublishedOnlyAfterItsAssetsWereUploadedAndChecked() throws IOException {
        String workflow = Files.readString(workflows().resolve(RELEASE_WORKFLOW));
        String config = Files.readString(repositoryRoot().resolve("release-please-config.json"));
        String script = Files.readString(repositoryRoot().resolve(".github/scripts/release-publish.sh"));

        assertThat(config).as("Release Please creates a draft and leaves the tag to the publication")
                .contains("\"draft\": true").doesNotContain("force-tag-creation");
        String recover = Files.readString(repositoryRoot().resolve(".github/scripts/release-recover.sh"));
        assertThat(workflow).as("the workflow file never creates or publishes a release")
                .doesNotContain("gh release create").doesNotContain("draft=false");
        assertThat(recover).as("only recovery may create a draft, and it never publishes or tags")
                .contains("gh release create").contains("--draft").doesNotContain("draft=false");
        assertThat(script.lines().filter(line -> line.contains("draft=false")).count()).isEqualTo(1);
        int validated = script.indexOf("merge-base --is-ancestor");
        int upload = script.indexOf("gh release upload");
        int listed = script.indexOf("gh release view \"$TAG\" --json assets");
        int publish = script.indexOf("draft=false");
        assertThat(validated).as("the commit is validated before anything is uploaded").isPositive().isLessThan(upload);
        assertThat(script).as("the tag is shown to be absent right before the publication").contains("release-state.sh\" tag-absent");
        assertThat(script.lastIndexOf("tag-absent")).isLessThan(publish);
        assertThat(listed).as("the draft's assets are listed after the upload").isGreaterThan(upload);
        assertThat(publish).as("the draft is published after the assets were uploaded and checked").isGreaterThan(listed);
    }

    /** A draft has no tag, so Release Please is not run past one, and a retry starts from the draft. */
    @Test
    void releasePleaseDoesNotRunPastAWaitingDraft() throws IOException {
        String text = Files.readString(workflows().resolve(RELEASE_WORKFLOW));

        int guard = text.indexOf("release-state.sh outstanding");
        int books = text.indexOf("release-bookkeeping.sh");
        int action = text.indexOf("googleapis/release-please-action");
        assertThat(guard).isPositive();
        assertThat(books).as("bookkeeping is checked after a waiting draft and before Release Please").isGreaterThan(guard);
        assertThat(action).as("the draft is looked for before Release Please runs").isGreaterThan(books);
        assertThat(text).contains("steps.draft.outputs.outstanding == ''").contains("REQUIRE_DRAFT")
                .contains("steps.books.outputs.state == 'published-ok'")
                .contains("steps.books.outputs.state == 'awaiting-draft'");
        // Release Please makes the release and then the PR in one invocation; the PR would be proposed past a release that has no
        // tag yet. So the release is made first, and the PR only when none was just made.
        int releaseOnly = text.indexOf("skip-github-pull-request: true");
        int prOnly = text.indexOf("skip-github-release: true");
        assertThat(releaseOnly).isGreaterThan(action);
        assertThat(prOnly).as("the PR is maintained by a second invocation, after the release one").isGreaterThan(releaseOnly);
        String releaseStep = text.substring(text.lastIndexOf("googleapis/release-please-action", releaseOnly), releaseOnly);
        String prStep = text.substring(text.lastIndexOf("googleapis/release-please-action", prOnly), prOnly);
        assertThat(releaseStep).as("the initial draft may be created after the release PR merge")
                .contains("awaiting-draft");
        assertThat(prStep).as("the next version is proposed only after publication")
                .contains("steps.books.outputs.state == 'published-ok'")
                .contains("steps.release.outputs.release_created != 'true'")
                .doesNotContain("awaiting-draft");
        assertThat(text).as("the tag is never looked up with an unauthenticated git call").doesNotContain("ls-remote");
        assertThat(text).as("recovery recreates or retargets the draft before resolve reads it")
                .contains("release-recover.sh");
        int recover = text.indexOf("release-recover.sh");
        int resolve = text.indexOf("release-state.sh");
        assertThat(recover).isPositive();
        assertThat(text.indexOf("REQUIRE_DRAFT")).as("resolve still requires the draft").isGreaterThan(recover);
        assertThat(resolve).isPositive();
    }

    /** A Release Please PR is verified at the reserved release version, not as a SNAPSHOT (#631). */
    @Test
    void aReleasePullRequestIsVerifiedAtTheReleaseVersion() throws IOException {
        String build = Files.readString(workflows().resolve("build.yml"));
        assertThat(build).contains("release-please--branches--main--components--kestrel");
        assertThat(build).contains("-Pkestrel.release");
        assertThat(build).contains("release-pr-check.sh");
        int check = build.indexOf("release-pr-check.sh");
        int assets = build.indexOf(":kestrel-dist:releaseAssets");
        assertThat(check).as("the proposed version, tag and changelog are checked before packaging").isPositive().isLessThan(assets);
        String release = Files.readString(workflows().resolve(RELEASE_WORKFLOW));
        assertThat(release).as("the release build still uses the release version").contains("build -Pkestrel.release");
    }

    /** The site is published after a verified push build of main, or by hand from main; never for a pull request or a fork (#503). */
    @Test
    void theSiteIsPublishedOnlyAfterAVerifiedBuildOfMainOrByHand() throws IOException {
        Map<String, Object> workflow = load(workflows().resolve(PAGES_WORKFLOW));
        Map<String, Object> triggers = triggers(workflow);

        assertThat(triggers.keySet()).as("never a pull request, a push or a schedule").containsExactlyInAnyOrder("workflow_run", "workflow_dispatch");
        assertThat(triggers.get("workflow_run")).as("after a completed build run of main, and nothing else")
                .isEqualTo(Map.of("workflows", List.of("build"), "branches", List.of("main"), "types", List.of("completed")));
        assertThat(workflow.get("permissions")).as("the default token has no permission").isEqualTo(Map.of());
        assertThat(secretsIn(workflow)).as("no secret is needed").isEmpty();
        assertThat(workflow).as("no workflow-level concurrency: a skipped or ineligible run must not displace a pending publication")
                .doesNotContainKey("concurrency");

        Map<String, Map<String, Object>> jobs = jobs(workflow);
        String gate = String.valueOf(jobs.get("verify").get("if"));
        assertThat(gate).as("only the public upstream repository").contains("goodlabs-studio/kestrel-kafka").contains("repository.private");
        assertThat(gate).as("an automatic run needs a successful build").contains("workflow_run.conclusion == 'success'");
        assertThat(gate).as("a manual run starts from main").contains("github.ref == 'refs/heads/main'");
        assertThat(jobs.get("verify").get("permissions")).as("the verification reads the repository and the build's runs")
                .isEqualTo(Map.of("contents", "read", "actions", "read"));
        assertThat(jobs.get("build").get("permissions")).as("the build reads the repository and nothing else").isEqualTo(Map.of("contents", "read"));
        assertThat(jobs.get("deploy").get("permissions")).as("only the deployment may publish; it reads the tip of main")
                .isEqualTo(Map.of("contents", "read", "pages", "write", "id-token", "write"));
        assertThat(jobs.get("build").get("needs")).as("the build follows the verification").isEqualTo("verify");
        assertThat(jobs.get("deploy").get("needs")).as("the deployment follows both, and reads the verified commit").isEqualTo(List.of("verify", "build"));
        assertThat(new Yaml().dump(jobs.get("deploy").get("concurrency"))).as("only verified runs are serialized, never cancelled half-way")
                .contains("group: docs-pages").contains("cancel-in-progress: false");
        assertThat(jobs.get("verify")).as("ineligible runs never queue").doesNotContainKey("concurrency");
        assertThat(new Yaml().dump(jobs.get("build").get("concurrency")))
                .as("a newer verified publication supersedes a build still in progress, so a burst of merges builds the site once")
                .contains("group: docs-pages-build").contains("cancel-in-progress: true");
        assertThat(String.valueOf(jobs.get("build").get("if"))).as("only a run that passed verification reaches the build, and can cancel another")
                .contains("needs.verify.outputs.publish == 'true'");
    }

    /** What is built is the verified commit, so a moving main cannot change the site between verification and build. */
    @Test
    void theSiteIsBuiltFromTheVerifiedCommitAndOnlyWhileItIsTheTipOfMain() throws IOException {
        Map<String, Map<String, Object>> jobs = jobs(load(workflows().resolve(PAGES_WORKFLOW)));
        String build = new Yaml().dump(jobs.get("build"));
        String verify = new Yaml().dump(jobs.get("verify"));
        String script = Files.readString(repositoryRoot().resolve(".github/scripts/docs-publish-verify.sh"));

        assertThat(verify).as("the commit comes from the triggering run, or from the manual run's own commit")
                .contains("github.event.workflow_run.head_sha || github.sha");
        assertThat(steps(jobs.get("build"), "actions/checkout")).as("no ref chosen by an output is ever checked out").doesNotContainKey("ref");
        assertThat(build).as("what is checked out is built only if it is exactly the verified commit")
                .contains("git rev-parse HEAD").contains("steps.pinned.outputs.publish == 'true'");
        assertThat(steps(jobs.get("build"), "gradle/actions/setup-gradle")).as("it uses no build cache a build of main could restore")
                .containsEntry("cache-disabled", true);
        assertThat(steps(jobs.get("build"), "actions/setup-go")).containsEntry("cache", false);
        assertThat(build).as("it builds the hosted site naming that commit").contains("kestrel.docs.siteUrl").contains("kestrel.docs.revision");
        assertThat(build.indexOf("docs-publish-verify.sh current")).as("the tip of main is checked after the build, before the upload")
                .isGreaterThan(build.indexOf("gradle-retry.sh docs")).isLessThan(build.indexOf("upload-pages-artifact"));
        assertThat(String.valueOf(jobs.get("deploy").get("if"))).as("the deployment needs the build's check")
                .contains("needs.build.outputs.publish == 'true'");
        // A job re-run on its own keeps the outputs of the jobs it needs, so the deployment checks the tip of main itself.
        String deploy = new Yaml().dump(jobs.get("deploy"));
        assertThat(deploy.indexOf("commits/main")).as("the tip of main is read by the deployment job, before it deploys")
                .isPositive().isLessThan(deploy.indexOf("deploy-pages"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> deploySteps = (List<Map<String, Object>>) jobs.get("deploy").get("steps");
        assertThat(deploySteps.get(0).get("env")).as("the check compares the verified commit")
                .isInstanceOfSatisfying(Map.class, env -> assertThat(env.get("SOURCE_SHA")).isEqualTo("${{ needs.verify.outputs.sha }}"));
        assertThat(deploySteps.get(deploySteps.size() - 1).get("if")).as("deploy-pages runs only when that check passed")
                .isEqualTo("${{ steps.current.outputs.publish == 'true' }}");
        assertThat(script).as("the build run must be a successful push of this repository to main, with the examples gate passed")
                .contains(".event != \"push\"").contains(".head_branch != \"main\"").contains(".head_repository.full_name != $repo")
                .contains("docs-examples-gate").contains(".head_sha != $sha");
    }

    @Test
    void everyActionOfThePublicationWorkflowIsPinnedToACommit() throws IOException {
        jobs(load(workflows().resolve(PAGES_WORKFLOW))).forEach((name, job) -> {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> steps = (List<Map<String, Object>>) job.get("steps");
            steps.stream().map(step -> step.get("uses")).filter(java.util.Objects::nonNull).forEach(uses ->
                    assertThat(String.valueOf(uses)).as("pages/" + name + " step uses a pinned action").matches(PINNED));
        });
    }

    @Test
    void everyActionOfTheReleaseWorkflowIsPinnedToACommit() throws IOException {
        Map<String, Object> workflow = load(workflows().resolve(RELEASE_WORKFLOW));

        jobs(workflow).forEach((name, job) -> {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> steps = (List<Map<String, Object>>) job.get("steps");
            steps.stream().map(step -> step.get("uses")).filter(java.util.Objects::nonNull).forEach(uses ->
                    assertThat(String.valueOf(uses)).as(name + " step uses a pinned action").matches(PINNED));
        });
    }
}
