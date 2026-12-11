// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.TextFormat;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The legacy digest projection (consolidation design 5.4, constraint C4): the text the definition digest hashed for a message
 * before action ids existed, reproduced from the message of the portable model revision.
 *
 * <p>The digest of a definition is a published identity, so the bytes hashed for a plan in the legacy-ordinal form must be the ones
 * the encoder hashed for it before this revision. Those bytes were the protobuf text form of the plan and of every assertion that
 * names an action, with each reference a plain unsigned integer under its original name and at its original place in the field order.
 * This projection prints a message the same way, except that a field that now holds an {@code ActionRef} (and records, in its
 * {@code legacy_ordinal} option, the field it replaced) is printed as that original scalar field. It never prints an id: a plan with
 * ids is not in the legacy form, and projecting it is a programming error. Leaf values are printed by the protobuf text printer itself.
 */
final class LegacyDigestText {
    private LegacyDigestText() {}

    private static final Map<Descriptor, Boolean> CONTAINS = new HashMap<>();

    /** The text of a message as it was before the references became {@code ActionRef}. */
    static String print(Message message) {
        var out = new StringBuilder();
        print(message, 0, out);
        return out.toString();
    }

    /** The legacy text when the message can hold an action reference, otherwise the ordinary text form (they are identical there). */
    static String text(Message message, boolean legacy) {
        return legacy && containsReferences(message.getDescriptorForType()) ? print(message) : message.toString();
    }

    private static synchronized boolean containsReferences(Descriptor type) {
        var known = CONTAINS.get(type);
        if (known != null) return known;
        CONTAINS.put(type, false); // a cycle contributes nothing by itself
        boolean found = false;
        for (FieldDescriptor field : type.getFields()) {
            if (legacyOf(field) != null || field.getJavaType() == FieldDescriptor.JavaType.MESSAGE && containsReferences(field.getMessageType())) {
                found = true;
                break;
            }
        }
        CONTAINS.put(type, found);
        return found;
    }

    private static RemoteProto.LegacyOrdinalField legacyOf(FieldDescriptor field) {
        var options = field.getOptions();
        return options.hasExtension(RemoteProto.legacyOrdinal) ? options.getExtension(RemoteProto.legacyOrdinal) : null;
    }

    private record Item(int number, FieldDescriptor field, Object value) {}

    private static void print(Message message, int indent, StringBuilder out) {
        var items = new ArrayList<Item>();
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            var legacy = legacyOf(field);
            if (legacy == null && field.getContainingType().getFullName().equals("kestrel.remote.v1.ActorAction") && field.getName().equals("id"))
                throw new IllegalStateException("an action with an id is not in the legacy-ordinal form");
            int number = legacy != null ? legacy.getNumber() : field.getNumber();
            if (field.isMapField()) items.add(new Item(number, field, entry.getValue())); // the whole field: the protobuf printer orders its entries
            else if (field.isRepeated()) for (Object value : (List<?>) entry.getValue()) items.add(new Item(number, field, value));
            else items.add(new Item(number, field, entry.getValue()));
        }
        items.sort(Comparator.comparingInt(Item::number)); // stable: repeated values keep their order
        for (var item : items) {
            var field = item.field();
            var legacy = legacyOf(field);
            if (field.isMapField()) {
                // Map entries never hold an action reference: the protobuf printer writes the whole field (it orders the entries),
                // and every line of it is indented here to the depth of the message that holds it.
                var whole = new StringBuilder();
                try {
                    TextFormat.printer().printField(field, item.value(), whole);
                } catch (IOException impossible) {
                    throw new IllegalStateException(impossible);
                }
                for (String line : whole.toString().split("\n")) {
                    spaces(out, indent);
                    out.append(line).append('\n');
                }
                continue;
            }
            spaces(out, indent);
            if (legacy != null) {
                var ref = (RemoteProto.ActionRef) item.value();
                if (ref.getRefCase() != RemoteProto.ActionRef.RefCase.ORDINAL)
                    throw new IllegalStateException("a reference with an id is not in the legacy-ordinal form");
                out.append(legacy.getName()).append(": ").append(ref.getOrdinal()).append('\n');
            } else if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                out.append(field.getName()).append(" {\n");
                print((Message) item.value(), indent + 2, out);
                spaces(out, indent);
                out.append("}\n");
            } else {
                out.append(field.getName()).append(": ");
                try {
                    TextFormat.printer().printFieldValue(field, item.value(), out);
                } catch (IOException impossible) {
                    throw new IllegalStateException(impossible);
                }
                out.append('\n');
            }
        }
    }

    private static void spaces(StringBuilder out, int n) { for (int i = 0; i < n; i++) out.append(' '); }
}
