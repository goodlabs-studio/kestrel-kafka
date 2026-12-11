// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The values a catalogue entry or a fragment is bound with, typed on the way in: a string stays a string and an integer is an integer,
 * and both are rendered the way the wire states them ({@code map<string,string>}). They are validated against the declared parameters
 * when the entry is instantiated (an undeclared name, a missing required one or a value that breaks its type or constraint is an
 * {@link IllegalArgumentException}), never on the wire alone.
 */
public final class Arguments {
    private static final Arguments NONE = new Arguments(Map.of());
    private final Map<String, String> values;

    private Arguments(Map<String, String> values) { this.values = Map.copyOf(values); }

    public static Arguments none() { return NONE; }

    /** Alternating names and values; a value is a {@link String}, an {@link Integer} or a {@link Long}. */
    public static Arguments of(Object... namesAndValues) {
        if (namesAndValues.length % 2 != 0) throw new IllegalArgumentException("arguments are name and value pairs");
        var all = new LinkedHashMap<String, String>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            if (!(namesAndValues[i] instanceof String name)) throw new IllegalArgumentException("an argument name is a string");
            Object value = Objects.requireNonNull(namesAndValues[i + 1], "argument " + name);
            if (!(value instanceof String || value instanceof Integer || value instanceof Long))
                throw new IllegalArgumentException("argument '" + name + "' must be a string or an integer, not " + value.getClass().getSimpleName());
            if (all.put(name, value.toString()) != null) throw new IllegalArgumentException("argument '" + name + "' is given twice");
        }
        return new Arguments(all);
    }

    /** The wire form. */
    public Map<String, String> asMap() { return values; }

    /** Binds these values to the declared parameters (defaults included); the same binding a catalogue entry applies. */
    public Map<String, String> bind(List<Fragment.Parameter> declared) {
        var bound = new LinkedHashMap<String, String>();
        var apply = Fragment.binding(declared, values);
        for (var parameter : declared) bound.put(parameter.name(), apply.apply("${" + parameter.name() + "}"));
        return Map.copyOf(bound);
    }

    @Override public boolean equals(Object other) { return other instanceof Arguments a && values.equals(a.values); }

    @Override public int hashCode() { return values.hashCode(); }

    @Override public String toString() { return "Arguments" + values; }
}
