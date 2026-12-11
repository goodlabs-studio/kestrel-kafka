// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Documentation-only tool, compiled with the domain and the real backend's capability declaration.
// Same package so the package-private declaration need not become public API.
package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorRouteOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupTrafficOracle;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorObligations;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

public final class GenerateInventory {
    private GenerateInventory() {}

    public static void main(String[] args) throws Exception {
        Path output = Path.of(args[1]);
        Files.createDirectories(output);
        Set<String> kfake = new TreeSet<>(Files.readAllLines(Path.of(args[0])));
        Set<String> kafka = RealKafkaCapabilities.ADVERTISED.supported().stream()
                .map(CapabilityId::value).collect(Collectors.toSet());
        if (kfake.isEmpty() || kfake.contains("") || kafka.isEmpty()) {
            throw new IllegalStateException("empty or malformed capability advertisement");
        }
        var all = new TreeSet<>(kfake);
        all.addAll(kafka);
        var matrix = new StringBuilder("""
                # Backend capability matrix

                Generated from kfake's `Advertised()` and the real Kafka backend's static advertisement.
                This is a vocabulary inventory, not an interoperability or fidelity test. A particular
                session can support fewer capabilities; preflight and compatibility negotiation remain required.
                A dash means not advertised. See [capabilities and fidelity](../../guide/concepts/capabilities.md).

                | Capability ID | kfake | kafka |
                |---|---|---|
                """);
        for (String id : all) {
            matrix.append("| `").append(id).append("` | ").append(kfake.contains(id) ? "Advertised" : "—")
                    .append(" | ").append(kafka.contains(id) ? "Advertised" : "—").append(" |\n");
        }
        Files.writeString(output.resolve("capabilities.md"), matrix);

        List<Catalogue.Entry> entries = Catalogue.list().stream()
                .sorted(Comparator.comparing(Catalogue.Entry::id).thenComparing(Catalogue.Entry::revision)).toList();
        var catalogue = new StringBuilder("""
                # Scenario catalogue reference

                !!! warning "An inventory of definitions, not a certification of their execution"
                    This page lists the versioned definitions present in the runtime catalogue. A listing here does not
                    establish that a backend can run a definition, that a workload executor can perform its operations,
                    that its behavior has been qualified or that it has been compared with real Apache Kafka.
                    See [what a listing does not establish](#what-a-listing-does-not-establish).

                Generated from `Catalogue.list()` (default bound definitions, not arbitrary argument combinations).
                The live remote validator additionally supplies canonical definition digests and required feature IDs.
                The actor tables summarize the declared vocabulary and order; inspect the bound definition for complete
                action parameters, profiles and receipt obligations. See [catalogue usage](../../guide/using/catalogue.md).

                ## Index of definitions { #index-of-definitions }

                Grouped by the namespace of the scenario identifier (the text before its first dot), each with the behavioral
                objective that namespace covers. Each row links to the detailed entry of that exact revision.

                """);
        var namespaces = new TreeMap<String, List<Catalogue.Entry>>();
        for (Catalogue.Entry entry : entries) {
            namespaces.computeIfAbsent(namespace(entry.id()), key -> new ArrayList<>()).add(entry);
        }
        var anchors = new HashSet<String>();
        for (Catalogue.Entry entry : entries) {
            if (!anchors.add(anchor(entry))) {
                throw new IllegalStateException("duplicate catalogue anchor " + anchor(entry));
            }
        }
        for (var group : namespaces.entrySet()) {
            catalogue.append("**`").append(group.getKey()).append("`** (").append(group.getValue().size())
                    .append(group.getValue().size() == 1 ? " definition)" : " definitions)")
                    .append("\n\n*").append(objective(group.getKey())).append("*\n")
                    .append("\n| Definition | Revision | Purpose |\n|---|---|---|\n");
            for (Catalogue.Entry entry : group.getValue()) {
                catalogue.append("| [`").append(entry.id()).append("`](#").append(anchor(entry)).append(") | ")
                        .append(cell(entry.revision())).append(" | ").append(cell(entry.description())).append(" |\n");
            }
            catalogue.append('\n');
        }
        catalogue.append("""
                ## What a listing does not establish { #what-a-listing-does-not-establish }

                These are five different properties. Being discoverable establishes none of the last four.

                | Property | Established by |
                |---|---|
                | **Availability** | The definition is present in the runtime catalogue, as listed on this page. |
                | **Backend eligibility** | The backend satisfies the definition's required capabilities (see the required capabilities of each entry and the [backend capability matrix](capabilities.md)). |
                | **Workload executor eligibility** | The workload executor supports the operations the definition requires (see its actor plan or phases and the [managed actors guide](../../guide/using/managed-actors.md)). |
                | **Behavioral qualification** | Recorded execution evidence for the relevant configuration. |
                | **Real-Kafka conformance** | Separately recorded comparisons against Apache Kafka, kept in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv). |

                ## Qualification evidence { #qualification-evidence }

                A definition's availability is not a record of its qualification. This page is generated from the
                runtime catalogue and describes available definitions, not their execution history. No per-definition
                qualification status is presented here.

                Behavioral qualification applies only to the definitions, revisions, variants and execution
                configurations identified by the supporting evidence. Real-Kafka conformance is a separate property
                recorded in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv).

                Neither structural admission, the presence of tests nor qualification of another revision or variant
                establishes qualification of a listed definition. See
                [what can I test?](../../guide/what-can-i-test.md) for example experiments and runtime support checks and the
                [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) for recorded Apache Kafka comparisons.

                """);
        for (Catalogue.Entry entry : entries) {
            catalogue.append("## ").append(entry.id()).append(" — revision ").append(entry.revision())
                    .append(" { #").append(anchor(entry)).append(" }\n\n")
                    .append(entry.description()).append("\n\n");
            if (entry.parameters().isEmpty()) {
                catalogue.append("No parameters.\n\n");
            } else {
                catalogue.append("| Parameter | Type | Default | Constraint |\n|---|---|---|---|\n");
                for (var p : entry.parameters()) {
                    String constraint = p.pattern().map(pattern -> pattern.pattern()).orElseGet(() ->
                            p.min().isPresent() && p.max().isPresent()
                                    ? p.min().getAsLong() + " to " + p.max().getAsLong() : "—");
                    catalogue.append("| ").append(cell(p.name())).append(" | ").append(p.type())
                            .append(" | ").append(cell(p.defaultValue().map(v -> v.isEmpty() ? "(empty string)" : v).orElse("(required)")))
                            .append(" | ").append(cell(constraint)).append(" |\n");
                }
                catalogue.append('\n');
            }
            if (entry.actorWorkload().isPresent()) {
                ActorWorkload workload = entry.actorWorkload().orElseThrow();
                var obligations = ActorObligations.of(workload);
                catalogue.append("### Default actor workload\n\nExecution obligations: ")
                        .append(obligations.stream().map(k -> k.name().toLowerCase(Locale.ROOT).replace('_', '-')).sorted().collect(Collectors.joining(", ")))
                        .append(ActorObligations.mixed(obligations) ? " (mixed)" : "")
                        .append(". These describe what executing the plan requires, not which executor exists.\n\n| Actor | Role |\n|---|---|\n");
                for (var actor : workload.actors()) {
                    catalogue.append("| ").append(cell(actor.id())).append(" | ").append(actor.role()).append(" |\n");
                }
                catalogue.append("\n| Action id | Operation | Checkpoint |\n|---|---|---|\n");
                for (var planned : workload.actions()) {
                    var action = planned.action();
                    catalogue.append("| ").append(cell(planned.id().value())).append(" | ").append(action.getClass().getSimpleName())
                            .append(" | ").append(action instanceof ActorWorkload.Checkpoint checkpoint
                                    ? cell(checkpoint.name()) : "—").append(" |\n");
                }
                catalogue.append("\nIntervention checkpoints: ");
                if (workload.interventionCheckpoints().isEmpty()) {
                    catalogue.append("none");
                } else {
                    catalogue.append(workload.interventionCheckpoints().stream().map(GenerateInventory::cell)
                            .collect(Collectors.joining(", ")));
                }
                catalogue.append(".\n");
            } else {
                catalogue.append("### Default workload phases\n\n| Operation | Checkpoint | Readback |\n|---|---|---|\n");
                for (var phase : entry.phases()) {
                    catalogue.append("| ").append(phase.operation()).append(" | ").append(cell(phase.checkpoint()))
                            .append(" | ").append(phase.readback().map(r -> r.isolation() + ": " + r.records().size() + " record(s)").orElse("—"))
                            .append(" |\n");
                }
            }
            catalogue.append("\n### Workload instructions\n\n");
            for (String instruction : entry.instructions()) {
                catalogue.append("- ").append(instruction.replace('\n', ' ')).append('\n');
            }
            catalogue.append("\n### Assertions\n\n");
            entry.scenario().assertions().forEach(a -> catalogue.append("- ").append(assertionName(a).replace('\n', ' ')).append('\n'));
            catalogue.append("\n### Required capabilities (default definition)\n\n");
            List<String> required = entry.scenario().requiredCapabilities().stream().map(r -> r.id().value()).sorted().toList();
            for (String id : required) {
                catalogue.append("- `").append(id).append("`\n");
            }
            catalogue.append('\n');
        }
        Files.writeString(output.resolve("catalogue.md"), catalogue);
    }

    // Assertion names can contain unordered sets. Render those sets deterministically here,
    // without modifying the semantic assertion, its runtime name or its definition digest.
    private static String assertionName(Assertion assertion) {
        if (assertion instanceof CoordinatorRouteOracle route) {
            return "coordinator route " + route.key() + " " + new TreeSet<>(route.apis());
        }
        if (assertion instanceof GroupTrafficOracle traffic) {
            var expectations = traffic.expectations().stream().map(e ->
                    "Expected[api=" + e.api() + ", minimum=" + e.minimum() + ", maximum=" + e.maximum()
                            + ", coordinatorWitness=" + e.coordinatorWitness() + ", errors=" + new TreeSet<>(e.errors())
                            + ", selectCoordinator=" + e.selectCoordinator() + "]").toList();
            return "group " + traffic.group() + " traffic " + traffic.from() + ".." + traffic.to() + " " + expectations;
        }
        return assertion.name();
    }

    /**
     * What the definitions of a namespace are about, in the words of a consumer choosing an experiment. The catalogue
     * descriptor carries no category, so the identifier namespace is the one authoritative grouping, and this only names it.
     * A namespace without a name here fails the build rather than appearing unlabelled.
     */
    private static String objective(String namespace) {
        return switch (namespace) {
            case "admin" -> "Topic and configuration administration through a native admin client.";
            case "authorization" -> "Per-topic authorization outcomes under a limited principal.";
            case "client" -> "Client recovery across broker movement, replacement, discovery and protocol-version changes.";
            case "consumer" -> "Consumer groups, committed offsets, coordination and consumer correctness.";
            case "coordinator" -> "Group, transaction and share coordinator discovery and placement.";
            case "fetch" -> "Fetch behavior, ordering and continuity across disruption.";
            case "metadata" -> "Metadata, topic lifecycle and broker discovery.";
            case "produce" -> "Producer delivery, retries, idempotence and recovery after faults.";
            case "protocol" -> "Protocol-level behavior, such as how unknown fields are handled.";
            case "transaction" -> "Transaction commit, abort, recovery and record visibility.";
            default -> throw new IllegalStateException("no behavioral objective is named for the catalogue namespace '" + namespace
                    + "'; add one in GenerateInventory.objective");
        };
    }

    private static String namespace(String id) {
        int dot = id.indexOf('.');
        return dot < 0 ? id : id.substring(0, dot);
    }

    // A stable, explicit anchor: it does not depend on the heading text or on the Markdown renderer's slug rules.
    private static String anchor(Catalogue.Entry entry) {
        return (entry.id() + "-r" + entry.revision()).toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "-");
    }

    private static String cell(String value) {
        return value.isEmpty() ? "—" : value.replace("|", "\\|").replace('\n', ' ');
    }
}
