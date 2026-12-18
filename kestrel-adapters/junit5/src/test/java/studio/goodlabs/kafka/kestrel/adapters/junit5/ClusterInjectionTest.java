// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineTestKit;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/**
 * Given a test annotated with {@code @KestrelTest}, when it declares a {@link ClusterHandle} parameter, then the extension
 * opens a cluster for that test, negotiating exactly as {@code openCluster} does, and releases it when the test ends. A
 * cluster that cannot be opened is reported as the scenario path reports it: only an opened cluster is a handle, and
 * everything else fails the test (or aborts it by an explicit policy), never passes it.
 */
class ClusterInjectionTest {

    static final AtomicReference<ClusterHandle> INJECTED = new AtomicReference<>();

    private static Map<String, TestExecutionResult> run(Class<?> fixture) {
        Map<String, TestExecutionResult> ended = new TreeMap<>();
        EngineTestKit.engine("junit-jupiter")
                .selectors(selectClass(fixture))
                .execute()
                .testEvents()
                .executions()
                .finished()
                .list()
                .forEach(e -> ended.put(e.getTestDescriptor().getDisplayName(), e.getTerminationInfo().getExecutionResult()));
        return ended;
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", brokers = 2, topics = {"orders:3", "payments"})
    static class OpensACluster {
        @Test
        void usesTheCluster(ClusterHandle cluster) {
            INJECTED.set(cluster);
            org.junit.jupiter.api.Assertions.assertNotNull(cluster.id());
            org.junit.jupiter.api.Assertions.assertFalse(cluster.bootstrapEndpoints().addresses().isEmpty());
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", requires = {"fault.arming"})
    static class NeedsWhatTheBackendLacks {
        @Test
        void unsupported(ClusterHandle cluster) {
            INJECTED.set(cluster);
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", requires = {"fault.arming"}, unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)
    static class NeedsWhatTheBackendLacksAndSkipsIt {
        @Test
        void unsupported(ClusterHandle cluster) {
            INJECTED.set(cluster);
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", topics = {"orders:not-a-number"})
    static class MalformedTopic {
        @Test
        void test(ClusterHandle cluster) {
            INJECTED.set(cluster);
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub")
    static class TwoTestsTwoClusters {
        static final java.util.List<ClusterHandle> SEEN = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Test
        void one(ClusterHandle cluster) {
            SEEN.add(cluster);
        }

        @Test
        void two(ClusterHandle cluster) {
            SEEN.add(cluster);
        }
    }

    @Test
    void anOpenedClusterIsInjectedAndReleasedWhenTheTestEnds() {
        INJECTED.set(null);

        Map<String, TestExecutionResult> ended = run(OpensACluster.class);

        assertThat(ended.get("usesTheCluster(ClusterHandle)").getStatus()).isEqualTo(TestExecutionResult.Status.SUCCESSFUL);
        assertThatThrownBy(() -> INJECTED.get().mutations())
                .as("the cluster was closed after the test").isInstanceOf(BackendError.Closed.class);
    }

    @Test
    void aClusterThatCannotBeOpenedFailsTheTestByDefaultAndNeverPassesIt() {
        INJECTED.set(null);

        Map<String, TestExecutionResult> ended = run(NeedsWhatTheBackendLacks.class);

        TestExecutionResult result = ended.values().iterator().next();
        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(result.getThrowable().orElseThrow()).isInstanceOf(ScenarioNotVerifiedError.class).hasMessageContaining("fault.arming");
        assertThat(INJECTED.get()).as("the test body never ran").isNull();
    }

    @Test
    void anUnsupportedClusterIsAbortedOnlyByAnExplicitPolicyAndIsNeverAPass() {
        Map<String, TestExecutionResult> ended = run(NeedsWhatTheBackendLacksAndSkipsIt.class);

        assertThat(ended.values().iterator().next().getStatus()).isEqualTo(TestExecutionResult.Status.ABORTED);
    }

    @Test
    void aMalformedTopicDeclarationFailsTheTestInsteadOfOpeningAnotherCluster() {
        Map<String, TestExecutionResult> ended = run(MalformedTopic.class);

        assertThat(ended.values().iterator().next().getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
    }

    @Test
    void eachTestGetsItsOwnClusterAndBothAreReleased() {
        TwoTestsTwoClusters.SEEN.clear();

        run(TwoTestsTwoClusters.class);

        assertThat(TwoTestsTwoClusters.SEEN).hasSize(2);
        assertThat(TwoTestsTwoClusters.SEEN.get(0)).isNotSameAs(TwoTestsTwoClusters.SEEN.get(1));
        TwoTestsTwoClusters.SEEN.forEach(
                handle -> assertThatThrownBy(handle::mutations).isInstanceOf(BackendError.Closed.class));
    }
}
