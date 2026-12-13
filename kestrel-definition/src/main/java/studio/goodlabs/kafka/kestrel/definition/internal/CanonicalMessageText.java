// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The one canonical text of a protobuf message inside a definition digest: deterministic, independent of the protobuf library's own
 * text printer, of the language that built the message, of the order the message was built in, and of the wire form of an action
 * reference. A definition is hashed through this text only; there is no second projection.
 *
 * <p>Grammar, one entry per line, entries in ascending field number (a repeated field in its own order, its elements one entry each,
 * because the order of a list is meaning):
 *
 * <pre>
 * message  := entry*
 * entry    := number "{" LF message "}" LF          a nested message
 *           | number "=" tag value LF               a field with a scalar value
 * tag      := "i" signed integer | "u" unsigned integer | "b" bool (true or false) | "e" enum NUMBER
 *           | "s" string, as its UTF-8 byte length, ":" and the text | "x" bytes, base64 | "r" action reference, as a string
 * </pre>
 *
 * <p>Rules that make it canonical: a field is named by its number, never its name (a rename changes no meaning); only the fields the
 * message states appear (presence is meaning, a default stated explicitly differs from an absent one, exactly as the schema says);
 * the entries of a map are sorted by key; unknown fields are not part of a definition and never appear; an {@code ActionRef} is printed
 * as the id it names ({@code #<n>} for the position of a plan of frozen ids), so one definition has one text however its references
 * were carried on the wire; no field of a definition is a floating-point number and one that is added must state its encoding first.
 */
final class CanonicalMessageText {
    private CanonicalMessageText() {}

    /** The canonical text of a message. */
    static String of(Message message) {
        var out = new StringBuilder();
        print(message, out);
        return out.toString();
    }

    private static void print(Message message, StringBuilder out) {
        List<FieldDescriptor> fields = new ArrayList<>(message.getAllFields().keySet());
        fields.sort(Comparator.comparingInt(FieldDescriptor::getNumber));
        for (FieldDescriptor field : fields) {
            Object value = message.getField(field);
            if (field.isMapField()) {
                for (Message entry : sortedEntries(field, value)) value(field, entry, out);
            } else if (field.isRepeated()) {
                for (Object element : (List<?>) value) value(field, element, out);
            } else {
                value(field, value, out);
            }
        }
    }

    private static List<Message> sortedEntries(FieldDescriptor field, Object value) {
        FieldDescriptor key = field.getMessageType().findFieldByNumber(1);
        List<Message> entries = new ArrayList<>();
        for (Object entry : (List<?>) value) entries.add((Message) entry);
        entries.sort((x, y) -> compare(keyText(key, x.getField(key)), keyText(key, y.getField(key))));
        return entries;
    }

    /** Orders keys of a map: numbers by value, everything else by its canonical scalar text. */
    @SuppressWarnings("unchecked")
    private static int compare(Comparable<?> x, Comparable<?> y) { return ((Comparable<Object>) x).compareTo(y); }

    private static Comparable<?> keyText(FieldDescriptor key, Object value) {
        return switch (key.getJavaType()) {
            case INT -> unsigned(key) ? (Long) Integer.toUnsignedLong((Integer) value) : (Long) ((Integer) value).longValue();
            case LONG -> (Long) value;
            case BOOLEAN -> (Boolean) value;
            case STRING -> (String) value;
            default -> throw new IllegalStateException("a map key of " + key.getJavaType() + " has no canonical order");
        };
    }

    private static void value(FieldDescriptor field, Object value, StringBuilder out) {
        int number = field.getNumber();
        switch (field.getJavaType()) {
            case MESSAGE -> {
                Message nested = (Message) value;
                if (nested instanceof RemoteProto.ActionRef ref) {
                    string(number, 'r', ActionRefs.nameOf(ref), out);
                } else {
                    out.append(number).append("{\n");
                    print(nested, out);
                    out.append("}\n");
                }
            }
            case STRING -> string(number, 's', (String) value, out);
            case BYTE_STRING -> out.append(number).append("=x").append(Base64.getEncoder().encodeToString(((ByteString) value).toByteArray())).append('\n');
            case BOOLEAN -> out.append(number).append("=b").append(value).append('\n');
            case ENUM -> out.append(number).append("=e").append(((com.google.protobuf.Descriptors.EnumValueDescriptor) value).getNumber()).append('\n');
            case INT -> out.append(number).append(unsigned(field) ? "=u" : "=i")
                    .append(unsigned(field) ? Integer.toUnsignedString((Integer) value) : value.toString()).append('\n');
            case LONG -> out.append(number).append(unsigned(field) ? "=u" : "=i")
                    .append(unsigned(field) ? Long.toUnsignedString((Long) value) : value.toString()).append('\n');
            default -> throw new IllegalStateException("field " + field.getFullName() + " is a " + field.getJavaType()
                    + ": the canonical text states no encoding for it");
        }
    }

    private static boolean unsigned(FieldDescriptor field) {
        return switch (field.getType()) {
            case UINT32, UINT64, FIXED32, FIXED64 -> true;
            default -> false;
        };
    }

    private static void string(int number, char tag, String text, StringBuilder out) {
        out.append(number).append('=').append(tag).append(text.getBytes(StandardCharsets.UTF_8).length).append(':').append(text).append('\n');
    }
}
