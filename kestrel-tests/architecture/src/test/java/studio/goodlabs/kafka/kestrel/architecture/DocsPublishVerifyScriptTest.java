// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Runs the behavioural tests of the documentation publication's authorization script (#503) with the ordinary build, so a change to
 * {@code .github/scripts/docs-publish-verify.sh} cannot regress unnoticed. The script test serves canned GitHub API answers through
 * a stub {@code gh}: no network and no token.
 *
 * <p>It needs {@code bash} and {@code jq}. On CI (the {@code CI} environment variable) their absence fails the test; on a
 * workstation without them the test is skipped, and the property {@code kestrel.pin.bash} names a bash that is not on the path.
 */
class DocsPublishVerifyScriptTest {

    private static final String SCRIPT_TEST = ".github/scripts/test-docs-publish-verify.sh";

    @Test
    void theAuthorizationScriptPassesItsBehaviouralTests() throws IOException, InterruptedException {
        Path root = Path.of(System.getProperty("kestrel.repositoryRoot", "")).toAbsolutePath();
        String bash = System.getProperty("kestrel.bash", "bash");

        Process process;
        try {
            process = new ProcessBuilder(bash, SCRIPT_TEST).directory(root.toFile()).redirectErrorStream(true).start();
        } catch (IOException missing) {
            if (System.getenv("CI") != null) {
                throw new AssertionError("bash is required to run " + SCRIPT_TEST, missing);
            }
            Assumptions.abort("bash is not available: " + missing.getMessage());
            return;
        }
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.waitFor(2, TimeUnit.MINUTES)).as("the script test finishes").isTrue();

        assertThat(process.exitValue()).as(output).isZero();
        assertThat(output).as("every case ran and the script says so").contains("all passed").doesNotContain("FAIL");
    }
}
