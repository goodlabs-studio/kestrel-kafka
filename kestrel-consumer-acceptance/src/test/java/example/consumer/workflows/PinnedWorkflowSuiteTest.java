// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Modifier;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * The pinned acceptance suite names every consumer workflow of the programme (W1 to W12, the Java side of the plan's table 14.1) and
 * fails by name for one that is absent or holds no test. That a workflow is also run from the pin, and not skipped, is checked by
 * {@code :kestrel-dist:acceptPinnedConsumption} over the result of this very run. W2r (the Java local binding against the Go reference binding)
 * and W11 (remote reconciliation) are remote workflows, run by {@code :kestrel-dist:acceptPinnedRemote} from the same pin; W13 is this
 * suite and that task together.
 */
@Tag("slice:S11")
class PinnedWorkflowSuiteTest {
    private static final Map<String, String> JAVA_WORKFLOWS = new LinkedHashMap<>();
    static {
        JAVA_WORKFLOWS.put("W1 reuse", "ReuseWorkflowTest");
        JAVA_WORKFLOWS.put("W2 and W2b bind my implementation", "BindOwnImplementationWorkflowTest");
        JAVA_WORKFLOWS.put("W2x external lane", "ExternalLaneWorkflowTest");
        JAVA_WORKFLOWS.put("W3 author", "AuthorWorkflowTest");
        JAVA_WORKFLOWS.put("W4 intervene", "InterveneWorkflowTest");
        JAVA_WORKFLOWS.put("W5 compose", "ComposeWorkflowTest");
        JAVA_WORKFLOWS.put("W6 async", "AsyncRunWorkflowTest");
        JAVA_WORKFLOWS.put("W7 cancel", "CancelWorkflowTest");
        JAVA_WORKFLOWS.put("W8 preflight refusal", "PreflightWorkflowTest");
        JAVA_WORKFLOWS.put("W9 missing observations", "MissingObservationsWorkflowTest");
        JAVA_WORKFLOWS.put("W10 imperative control", "ImperativeClusterWorkflowTest");
        JAVA_WORKFLOWS.put("W12 JUnit", "JUnitWorkflowTest");
    }

    @Test
    void everyJavaWorkflowOfThePlanIsPresentInThePinnedSuiteAndHoldsATest() {
        JAVA_WORKFLOWS.forEach((workflow, simpleName) -> {
            Class<?> type;
            try {
                type = Class.forName(PinnedWorkflowSuiteTest.class.getPackageName() + "." + simpleName);
            } catch (ClassNotFoundException missing) {
                throw new AssertionError("workflow " + workflow + " is absent from the pinned acceptance suite: " + simpleName, missing);
            }
            var tests = java.util.Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> m.isAnnotationPresent(org.junit.jupiter.api.Test.class) && !Modifier.isPrivate(m.getModifiers())).count();
            assertThat(tests).as("workflow %s (%s) holds no test", workflow, simpleName).isPositive();
        });
    }
}
