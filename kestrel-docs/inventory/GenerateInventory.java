// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Documentation-only tool, compiled with the domain and the real backend's capability declaration.
// Same package so the package-private declaration need not become public API.
package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorRouteOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupTrafficOracle;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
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

        var catalogue = new StringBuilder("""
                # Scenario catalogue reference

                Generated from `Catalogue.list()` (default bound definitions, not arbitrary argument combinations).
                The live remote validator additionally supplies canonical definition digests and required feature IDs.
                The actor tables summarize the declared vocabulary and order; inspect the bound definition for complete
                action parameters, profiles and receipt obligations. Neither structural admission nor a listing here
                establishes executor support, backend fidelity or behavioral qualification. See [catalogue usage](../../guide/using/catalogue.md).

                """);
        for (Catalogue.Entry entry : Catalogue.list().stream()
                .sorted(Comparator.comparing(Catalogue.Entry::id).thenComparing(Catalogue.Entry::revision)).toList()) {
            catalogue.append("## ").append(entry.id()).append(" — revision ").append(entry.revision()).append("\n\n")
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
                catalogue.append("### Default actor workload\n\n| Actor | Role |\n|---|---|\n");
                for (var actor : workload.actors()) {
                    catalogue.append("| ").append(cell(actor.id())).append(" | ").append(actor.role()).append(" |\n");
                }
                catalogue.append("\n| Action ordinal | Operation | Checkpoint |\n|---|---|---|\n");
                int ordinal = 0;
                for (var action : workload.actions()) {
                    catalogue.append("| ").append(++ordinal).append(" | ").append(action.getClass().getSimpleName())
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

    private static String cell(String value) {
        return value.isEmpty() ? "—" : value.replace("|", "\\|").replace('\n', ' ');
    }
}
