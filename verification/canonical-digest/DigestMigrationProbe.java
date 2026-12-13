// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** One-off probe: dumps key TAB digest for the registered definitions, derived ones and single-field perturbations. */
class DigestMigrationProbe {
    private static final int PERTURBATIONS_PER_DEFINITION = 40;

    @Test
    void dump() throws Exception {
        String out = System.getenv("KESTREL_PROBE_OUT");
        Assumptions.assumeTrue(out != null && !out.isBlank());
        Map<String, RemoteProto.ScenarioDefinition> all = new LinkedHashMap<>();
        for (Catalogue.Entry entry : Catalogue.list()) {
            String key = "catalogue " + entry.id() + " " + entry.revision();
            var definition = DefinitionEncoder.definition(entry);
            all.put(key, definition);
            try {
                var plan = entry.definition().actorPlan();
                if (plan.isPresent()) {
                    var first = plan.get().ids().get(0);
                    var derivation = Derivation.from(entry).renamed(entry.id() + "-derived-" + entry.revision()).restateAll()
                            .insertActions(new ActionRef(first), ScenarioExtension.Position.AFTER,
                                    new PlannedAction(ActionId.named("probe-pause"), new ActorWorkload.WaitInterval(10))).build();
                    var composed = ScenarioComposition.derive(derivation, "sha-256:" + "a".repeat(64));
                    all.put("derived " + entry.id() + " " + entry.revision(), DefinitionEncoder.authored(composed));
                }
            } catch (RuntimeException refused) {
                // not every definition can take the insertion; the others are still covered
            }
        }
        DefinitionDigestGoldenTest.handBuilt().forEach((name, definition) -> all.put("hand-built " + name, definition));
        StringBuilder text = new StringBuilder();
        for (var entry : all.entrySet()) {
            text.append(entry.getKey()).append('\t').append(digest(entry.getValue())).append('\n');
            int index = 0;
            for (Message variant : perturbations(entry.getValue(), PERTURBATIONS_PER_DEFINITION)) {
                text.append(entry.getKey()).append(" #").append(index++).append('\t').append(digest((RemoteProto.ScenarioDefinition) variant)).append('\n');
            }
        }
        Files.writeString(Path.of(out), text.toString(), StandardCharsets.UTF_8);
    }

    private static String digest(RemoteProto.ScenarioDefinition definition) {
        try {
            return Fingerprint.ofDefinition(definition);
        } catch (RuntimeException refused) {
            return "ERROR";
        }
    }

    /** Evenly spread single-leaf changes of a message (a changed string, number, flag or enum), deterministic. */
    static List<Message> perturbations(Message message, int limit) {
        List<Supplier<Message>> all = new ArrayList<>();
        single(message, all);
        List<Message> picked = new ArrayList<>();
        if (all.size() <= limit) { all.forEach(s -> picked.add(s.get())); return picked; }
        for (int i = 0; i < limit; i++) picked.add(all.get((int) ((long) i * all.size() / limit)).get());
        return picked;
    }

    private static void single(Message m, List<Supplier<Message>> out) {
        for (var entry : m.getAllFields().entrySet()) {
            FieldDescriptor f = entry.getKey();
            if (f.isMapField() || f.getFullName().equals("kestrel.remote.v1.ActorAction.id")) continue;
            if (f.isRepeated()) {
                int n = m.getRepeatedFieldCount(f);
                for (int i = 0; i < n; i++) {
                    final int index = i;
                    for (Supplier<Object> changed : changes(f, m.getRepeatedField(f, i))) out.add(() -> m.toBuilder().setRepeatedField(f, index, changed.get()).build());
                }
            } else {
                for (Supplier<Object> changed : changes(f, entry.getValue())) out.add(() -> m.toBuilder().setField(f, changed.get()).build());
            }
        }
    }

    private static List<Supplier<Object>> changes(FieldDescriptor f, Object v) {
        List<Supplier<Object>> result = new ArrayList<>();
        switch (f.getJavaType()) {
            case STRING -> {
                String text = (String) v;
                if (f.getContainingType().getFullName().equals("kestrel.remote.v1.ActionRef") && text.startsWith("#")) result.add(() -> "#" + (Integer.parseInt(text.substring(1)) + 1));
                else result.add(() -> text + "x");
            }
            case INT -> result.add(() -> (Integer) v + 1);
            case LONG -> result.add(() -> (Long) v + 1);
            case BOOLEAN -> result.add(() -> !(Boolean) v);
            case ENUM -> {
                var type = f.getEnumType();
                var current = (com.google.protobuf.Descriptors.EnumValueDescriptor) v;
                result.add(() -> type.getValues().get((current.getIndex() + 1) % type.getValues().size()));
            }
            case BYTE_STRING -> result.add(() -> ((com.google.protobuf.ByteString) v).concat(com.google.protobuf.ByteString.copyFromUtf8("x")));
            case MESSAGE -> {
                List<Supplier<Message>> nested = new ArrayList<>();
                single((Message) v, nested);
                nested.forEach(n -> result.add(() -> n.get()));
            }
            default -> { }
        }
        return result;
    }
}
