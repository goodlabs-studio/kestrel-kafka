// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.io.BufferedReader;
import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/**
 * The host in child mode (ADR-0017 section 2): the consumer that launches it is its single implicit principal.
 *
 * <ol>
 *   <li>The first line of standard input is the principal's credential verifier, {@code sha-256:<64 hex digits>}. The
 *       secret is the bearer value of the principal's calls and is never given to the host.
 *   <li>The host listens on loopback and prints one line on standard output once it is ready:
 *       {@code kestrel-host-ready address=<host:port> instance=<id> protocol=kestrel.remote.v1}.
 *   <li>It exits when standard input ends, within a bounded grace, after releasing every cluster it holds, however its
 *       owner went. A JVM that is hung but alive does not close the pipe: a stated limit.
 * </ol>
 *
 * <p>Options: {@code --max-sessions N}, {@code --max-records N} and {@code --max-finish-events N} lower the advertised
 * limits (provisional benchmarks) so an acceptance suite can reach them. {@code --no-witnesses} starts a host of the B1
 * surface only (no state witness API), which is what a consumer of an older host sees; {@code --no-faults} starts a host
 * without the fault API, which is the surface before B5; {@code --no-holds} starts a host with the fault API but without the
 * hold actions, the release of a hold and the wait for its resolution, which is the fault surface before C2b.
 * {@code --no-scenarios} starts a host without the scenario-run service (D9), which is the surface before it;
 * {@code --managed-executor CLASS} (repeatable) installs a locally available {@code ActorExecutorProvider} for managed
 * execution (feature {@code scenario.managed-execution.v1}); without it no provider exists and the feature is not advertised.
 * {@code --max-runs N}, {@code --max-concurrent-runs N} and {@code --max-definition-bytes N}, {@code --max-run-events N} and {@code --max-run-streams N} lower its advertised limits.
 * {@code --binding-attach-millis N}, {@code --binding-reattach-millis N}, {@code --binding-heartbeat-millis N}, {@code --binding-miss-budget N}, {@code --binding-open-millis N},
 * {@code --binding-cleanup-millis N} and {@code --binding-action-millis N} set the bounds of a binding session (a remote consumer's registered operations, feature
 * {@code scenario.binding-session.v1}): how long a run waits for its consumer, how long a lost session may take to reattach, the heartbeat, and how long the consumer may take.
 */
public final class HostMain {

    private HostMain() {}

    public static void main(String[] args) throws IOException {
        HostLimits limits = HostLimits.defaults();
        boolean witnesses = true;
        boolean faults = true;
        boolean holds = true;
        boolean scenarios = true;
        RunLimits runLimits = RunLimits.defaults();
        List<String> managedExecutors = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--managed-executor")) {
                if (i + 1 >= args.length) usage("option --managed-executor needs a class name");
                managedExecutors.add(args[++i]);
                continue;
            }
            if (args[i].equals("--no-scenarios")) {
                scenarios = false;
                continue;
            }
            if (args[i].equals("--no-faults")) {
                faults = false;
                continue;
            }
            if (args[i].equals("--no-holds")) {
                holds = false;
                continue;
            }
            if (args[i].equals("--no-witnesses")) {
                witnesses = false;
                continue;
            }
            if (i + 1 >= args.length) {
                usage("option " + args[i] + " needs a value");
            }
            int value = Integer.parseInt(args[i + 1]);
            switch (args[i]) {
                case "--max-sessions":
                    limits = limits.withMaxSessionsCreatedPerPrincipal(value);
                    break;
                case "--max-records":
                    limits = limits.withMaxOperationRecordsPerSession(value);
                    break;
                case "--max-finish-bytes":
                    limits = limits.withMaxFinishBytes(value);
                    break;
                case "--max-finish-events":
                    limits = limits.withMaxFinishEvents(value);
                    break;
                case "--max-runs":
                    runLimits = runLimits.withMaxRunsPerPrincipal(value);
                    break;
                case "--max-concurrent-runs":
                    runLimits = runLimits.withMaxConcurrentRuns(value);
                    break;
                case "--max-definition-bytes":
                    runLimits = runLimits.withMaxDefinitionBytes(value);
                    break;
                case "--max-run-events":
                    runLimits = runLimits.withMaxRunEvents(value);
                    break;
                case "--max-run-streams":
                    runLimits = runLimits.withMaxStreamsPerRun(value);
                    break;
                case "--binding-attach-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withAttachMillis(value));
                    break;
                case "--binding-reattach-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withReattachMillis(value));
                    break;
                case "--binding-heartbeat-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withHeartbeat(value, runLimits.binding().missBudget()));
                    break;
                case "--binding-miss-budget":
                    runLimits = runLimits.withBinding(runLimits.binding().withHeartbeat(runLimits.binding().heartbeatMillis(), value));
                    break;
                case "--binding-open-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withOpenMillis(value));
                    break;
                case "--binding-cleanup-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withCleanupMillis(value));
                    break;
                case "--binding-action-millis":
                    runLimits = runLimits.withBinding(runLimits.binding().withActionMillis(value));
                    break;
                default:
                    usage("unknown option " + args[i]);
            }
            i++;
        }
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String verifier = in.readLine();
        if (verifier == null || verifier.isBlank()) {
            System.err.println("kestrel-host: the first line of standard input must be the principal's credential verifier (sha-256:<hex>)");
            System.exit(2);
        }
        // The operator's own launch command is the allowlist: a provider is loaded only from the class names this process was
        // started with, never from anything a remote caller sends and never by classpath scanning.
        List<ActorExecutorProvider> providers = new ArrayList<>();
        for (String name : managedExecutors) {
            try {
                providers.add((ActorExecutorProvider) Class.forName(name).getDeclaredConstructor().newInstance());
            } catch (ReflectiveOperationException | ClassCastException | LinkageError bad) {
                System.err.println("kestrel-host: cannot install managed executor " + name + ": " + bad);
                System.exit(2);
            }
        }
        BackendRegistry registry = BackendRegistry.discover();
        int status = 0;
        try (KestrelHost host = KestrelHost.start(HostOptions.of(registry, verifier.trim()).withLimits(limits).withWitnesses(witnesses).withFaults(faults).withHolds(holds)
                .withScenarios(scenarios).withRunLimits(runLimits), providers)) {
            System.out.println("kestrel-host-ready address=" + host.address() + " instance=" + host.hostInstanceId()
                    + " protocol=kestrel.remote.v1");
            System.out.flush();
            while (in.read() != -1) {
                // the owner's pipe is the host's lifetime: drain it until it ends
            }
        } catch (IllegalArgumentException bad) {
            System.err.println("kestrel-host: " + bad.getMessage());
            status = 2;
        } finally {
            try {
                registry.close();
            } catch (RuntimeException e) {
                // The suppressed exceptions are what could not be released; a one-line message would drop them.
                System.err.println("kestrel-host: the registry could not release everything: " + e);
                e.printStackTrace();
                status = 1;
            }
        }
        System.exit(status);
    }

    private static void usage(String problem) {
        System.err.println("kestrel-host: " + problem + "\nusage: HostMain [--max-sessions N] [--max-records N] [--max-finish-events N] [--max-finish-bytes N] [--no-witnesses] [--no-faults] [--no-holds] [--no-scenarios] [--max-runs N] [--max-concurrent-runs N] [--max-definition-bytes N] [--max-run-events N] [--max-run-streams N] [--binding-attach-millis N] [--binding-reattach-millis N] [--binding-heartbeat-millis N] [--binding-miss-budget N] [--binding-open-millis N] [--binding-cleanup-millis N] [--binding-action-millis N] [--managed-executor CLASS]...");
        System.exit(2);
    }
}
