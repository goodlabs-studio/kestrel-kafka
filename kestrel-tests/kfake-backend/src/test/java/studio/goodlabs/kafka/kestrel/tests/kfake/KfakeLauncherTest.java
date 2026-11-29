// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * The launcher against the real sidecar (ADR-0014 C, C2, D, E): a registry launches it on first use,
 * shares it where that is right, stops it on shutdown, and a dead owner leaves nothing running.
 * The processes are counted from outside, as the operating system sees them.
 */
@Timeout(300)
class KfakeLauncherTest {

    private static final ClusterRequest ONE_BROKER = ClusterRequest.of(
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)));

    private final String executable = System.getProperty("kestrel.sidecar");
    private final List<BackendRegistry> registries = new ArrayList<>();
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void closeEverything() {
        threads.shutdownNow();
        for (BackendRegistry registry : registries) {
            registry.close();
        }
    }

    private BackendRegistry registry() {
        BackendRegistry registry = BackendRegistry.of(List.of(new KfakeBackendProvider()), Duration.ofSeconds(20));
        registries.add(registry);
        return registry;
    }

    private Map<String, String> launching() {
        return Map.of("executable", executable);
    }

    private OpenCluster opener(BackendRegistry registry, Map<String, String> config) {
        return KestrelBootstrap.openCluster(registry, "kfake", config);
    }

    private static ClusterHandle opened(OpenCluster opener) {
        ClusterOpening opening = opener.open(ONE_BROKER);
        return opening.opened().orElseThrow(() -> new AssertionError("the cluster did not open: " + opening));
    }

    /** The sidecars this JVM has started, as the operating system sees them. */
    private static Set<Long> sidecars() {
        return ProcessHandle.current()
                .children()
                .filter(child -> child.info().command().map(c -> c.contains("kestrel-kfake")).orElse(false))
                .map(ProcessHandle::pid)
                .collect(Collectors.toSet());
    }

    private static Set<Long> started(Set<Long> before) {
        Set<Long> now = sidecars();
        now.removeAll(before);
        return now;
    }

    private static void awaitGone(Set<Long> pids) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (pids.stream().anyMatch(pid -> ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false))) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("still running: " + pids);
            }
            Thread.sleep(50);
        }
    }

    private static int brokersSeenBy(ClusterHandle handle) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, handle.bootstrapEndpoints().asBootstrapServers());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        try (Admin admin = Admin.create(props)) {
            return admin.describeCluster().nodes().get(30, TimeUnit.SECONDS).size();
        }
    }

    // --- launching and stopping ---

    @Test
    void aRegistryLaunchesTheSidecarOnFirstUseAndAKafkaClientUsesTheCluster() throws Exception {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();
        OpenCluster open = opener(registry, launching());
        assertThat(started(before)).as("nothing is launched until a cluster is asked for").isEmpty();

        ClusterHandle handle = opened(open);

        assertThat(started(before)).hasSize(1);
        assertThat(brokersSeenBy(handle)).isEqualTo(1);
    }

    @Test
    void shuttingTheRegistryDownStopsTheProcessItLaunchedAndClosesTheHandle() throws Exception {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();
        ClusterHandle handle = opened(opener(registry, launching()));
        Set<Long> launched = started(before);

        registry.close();

        awaitGone(launched);
        assertThatThrownBy(handle::faults).isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.Closed.class);
    }

    @Test
    void closingTheLastHandleDoesNotStopTheProcessSoTheNextOpeningIsFast() throws Exception {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();
        OpenCluster open = opener(registry, launching());
        opened(open).close();
        Set<Long> launched = started(before);

        ClusterHandle again = opened(open);

        assertThat(started(before)).as("the same process serves the next cluster").isEqualTo(launched);
        assertThat(brokersSeenBy(again)).isEqualTo(1);
    }

    // --- sharing is decided by what makes a process different, within one registry ---

    @Test
    void backendsOfOneRegistryWithTheSameSettingsShareOneProcess() {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();

        opened(opener(registry, launching()));
        opened(opener(registry, launching()));

        assertThat(started(before)).hasSize(1);
    }

    @Test
    void settingsThatChangeHowTheProcessRunsGetTheirOwnProcess() {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();

        opened(opener(registry, launching()));
        opened(opener(registry, Map.of("executable", executable, "retention", "500")));

        assertThat(started(before)).hasSize(2);
    }

    @Test
    void settingsThatOnlyChangeTheClientDoNotLaunchAnotherProcess() {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();

        opened(opener(registry, launching()));
        opened(opener(registry, Map.of("executable", executable, "call-timeout", "PT45S")));

        assertThat(started(before)).hasSize(1);
    }

    @Test
    void concurrentFirstOpeningsStartOneProcessNotSeveral() throws Exception {
        Set<Long> before = sidecars();
        BackendRegistry registry = registry();
        OpenCluster open = opener(registry, launching());
        int callers = 6;
        CountDownLatch go = new CountDownLatch(1);
        List<Future<ClusterOpening>> openings = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
            openings.add(threads.submit(() -> {
                go.await();
                return open.open(ONE_BROKER);
            }));
        }
        go.countDown();

        for (Future<ClusterOpening> opening : openings) {
            assertThat(opening.get(120, TimeUnit.SECONDS).opened()).isPresent();
        }
        assertThat(started(before)).hasSize(1);
    }

    // --- registries own nothing in common ---

    @Test
    void twoRegistriesLaunchTheirOwnProcessesAndClosingOneLeavesTheOtherServing() throws Exception {
        Set<Long> before = sidecars();
        BackendRegistry first = registry();
        BackendRegistry second = registry();
        opened(opener(first, launching()));
        ClusterHandle theirs = opened(opener(second, launching()));
        Set<Long> both = started(before);
        assertThat(both).hasSize(2);

        first.close();

        Set<Long> remaining = started(before);
        assertThat(remaining).as("only the first registry's process went").hasSize(1);
        assertThat(brokersSeenBy(theirs)).isEqualTo(1);
    }

    // --- a sidecar that is already running is never launched, stopped or shared ---

    @Test
    void aSidecarGivenByAddressIsUsedAsItIsAndLeftRunningAfterShutdown() throws Exception {
        try (SidecarProcess running = new SidecarProcess(0)) {
            Set<Long> before = sidecars();
            BackendRegistry registry = registry();
            ClusterHandle handle = opened(opener(registry, Map.of("address", running.address())));

            assertThat(started(before)).as("nothing was launched").isEmpty();
            assertThat(brokersSeenBy(handle)).isEqualTo(1);
            registry.close();

            assertThat(sidecars()).as("what the launcher did not start, it does not stop").containsAll(before);
            assertThat(running.output()).doesNotContain("exited");
        }
    }

    // --- a launch that fails leaves nothing behind and says why ---

    @Test
    void aLaunchThatFailsIsAnInfrastructureErrorAndLeavesNoProcess() throws Exception {
        Set<Long> before = sidecars();
        // The JVM is a real executable that exits at once when given the sidecar's flags.
        boolean windows = System.getProperty("os.name").toLowerCase().contains("win");
        String notASidecar = Path.of(System.getProperty("java.home"), "bin", windows ? "java.exe" : "java").toString();
        BackendRegistry registry = registry();

        ClusterOpening opening = opener(registry, Map.of("executable", notASidecar)).open(ONE_BROKER);

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("could not be reached").contains("before it was ready"));
        assertThat(started(before)).isEmpty();
        registry.close();
    }

    @Test
    void aMissingExecutableIsAnInfrastructureErrorNamingIt() {
        BackendRegistry registry = registry();

        ClusterOpening opening =
                opener(registry, Map.of("executable", "no/such/kestrel-kfake")).open(ONE_BROKER);

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("does not exist"));
    }

    @Test
    void withNoExecutableAndNothingPackagedTheErrorNamesThePlatform() {
        BackendRegistry registry = registry();

        ClusterOpening opening = opener(registry, Map.of()).open(ONE_BROKER);

        // This test classpath carries no kestrel-backend-kfake artifact, so nothing is packaged.
        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("no sidecar is packaged"));
    }

    // --- the control plane is loopback only, and the launcher cannot widen it ---

    @Test
    void anAddressBeyondLoopbackIsRejectedWhereTheBackendIsCreated() {
        BackendRegistry registry = registry();

        assertThatThrownBy(() -> registry.create("kfake", Map.of("address", "10.0.0.7:5000")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not a loopback address");
    }

    @Test
    void thereIsNoOptionToWidenTheControlPlaneAndATypoIsNotIgnored() {
        BackendRegistry registry = registry();

        assertThatThrownBy(() -> registry.create("kfake", Map.of("listen", "0.0.0.0:0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown kfake option 'listen'");
        assertThatThrownBy(() -> registry.create("kfake", Map.of("address", "127.0.0.1:5000", "executable", executable)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aBackendThatWouldLaunchAProcessCannotBeCreatedWithoutAnOwnerToStopIt() {
        assertThatThrownBy(() -> new KfakeBackendProvider().create(launching()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("BackendRegistry");
    }

    // --- an owner that dies leaves no process ---

    @Test
    void aSidecarWhoseOwnerIsKilledTheHardWayExitsOnItsOwn() throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process owner = new ProcessBuilder(
                        java, "-cp", System.getProperty("java.class.path"), OwnerMain.class.getName(), executable)
                .redirectErrorStream(true)
                .start();
        long sidecar;
        try {
            BufferedReader out = new BufferedReader(new InputStreamReader(owner.getInputStream()));
            String line;
            long ready = -1;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
            while (ready < 0 && System.nanoTime() < deadline && (line = out.readLine()) != null) {
                if (line.startsWith("READY ")) {
                    ready = Long.parseLong(line.substring("READY ".length()));
                } else if (line.startsWith("FAILED")) {
                    throw new AssertionError("the owner could not open a cluster: " + line);
                }
            }
            assertThat(ready).as("the owner opened a cluster and reported its sidecar").isPositive();
            sidecar = ready;
            assertThat(ProcessHandle.of(sidecar).map(ProcessHandle::isAlive).orElse(false)).isTrue();

            // No shutdown hook, no close, no signal the owner could handle.
            owner.destroyForcibly();
            assertThat(owner.waitFor(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            owner.destroyForcibly();
        }

        awaitGone(new HashSet<>(Set.of(sidecar)));
    }
}
