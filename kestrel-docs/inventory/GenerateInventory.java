// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Documentation-only tool, compiled with the domain and the real backend's capability declaration.
// Same package so the package-private declaration need not become public API.
package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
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
                The live remote validator additionally supplies canonical definition digests. This inventory is not a
                claim that every definition runs on every backend. See [catalogue usage](../../guide/using/catalogue.md).

                """);
        for (Catalogue.Entry entry : Catalogue.list()) {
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
            catalogue.append("### Default workload phases\n\n| Operation | Checkpoint | Readback |\n|---|---|---|\n");
            for (var phase : entry.phases()) {
                catalogue.append("| ").append(phase.operation()).append(" | ").append(cell(phase.checkpoint()))
                        .append(" | ").append(phase.readback().map(r -> r.isolation() + ": " + r.records().size() + " record(s)").orElse("—"))
                        .append(" |\n");
            }
            catalogue.append("\n### Workload instructions\n\n");
            for (String instruction : entry.instructions()) {
                catalogue.append("- ").append(instruction.replace('\n', ' ')).append('\n');
            }
            catalogue.append("\n### Assertions\n\n");
            entry.scenario().assertions().forEach(a -> catalogue.append("- ").append(a.name().replace('\n', ' ')).append('\n'));
            catalogue.append("\n### Required capabilities (default definition)\n\n");
            List<String> required = entry.scenario().requiredCapabilities().stream().map(r -> r.id().value()).sorted().toList();
            for (String id : required) {
                catalogue.append("- `").append(id).append("`\n");
            }
            catalogue.append('\n');
        }
        Files.writeString(output.resolve("catalogue.md"), catalogue);
    }

    private static String cell(String value) {
        return value.isEmpty() ? "—" : value.replace("|", "\\|").replace('\n', ' ');
    }
}
