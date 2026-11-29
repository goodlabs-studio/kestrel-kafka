// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A named, reusable list of steps with a typed interface (D8-03, D8-13): parameters declared with a type, a constraint and
 * an optional default, and a body that refers to them as {@code ${name}} in the places a step carries text (names of
 * steps, witnesses, barriers and signals, rule ids, and the topics and groups of selectors and queries). Expanding it
 * binds every parameter and returns plain steps: the engine runs no fragment and has no variable, so what runs is what the
 * expansion shows. A fragment is expanded where it is invoked, and what it arms or names stays unique through the arguments
 * its invoker gives it (two invocations of one fragment name their rules differently, or the composition rules refuse them).
 *
 * <p>Only text is parameterised: an offset, a partition number, an iteration bound or an error code is written in the body.
 * An integer parameter is rendered as a decimal number into text.
 */
public record Fragment(String name, List<Parameter> parameters, List<Step> body) {

    private static final Pattern REFERENCE = Pattern.compile("\\$\\{([^}]*)}");

    public Fragment {
        Steps.segment("a fragment", name);
        parameters = List.copyOf(parameters);
        body = List.copyOf(body);
        if (body.isEmpty()) {
            throw new IllegalArgumentException("fragment " + name + " has no steps");
        }
        Set<String> declared = new HashSet<>();
        for (Parameter parameter : parameters) {
            if (!declared.add(parameter.name())) {
                throw new IllegalArgumentException("fragment " + name + " declares parameter " + parameter.name() + " twice");
            }
        }
        // Every reference in the body must be to a declared parameter, found by expanding with a probe.
        Steps.map(body, text -> {
            Matcher matcher = REFERENCE.matcher(text);
            while (matcher.find()) {
                if (!declared.contains(matcher.group(1))) {
                    throw new IllegalArgumentException("fragment " + name + " refers to ${" + matcher.group(1) + "}, which is not declared");
                }
            }
            return text;
        });
    }

    /** The type of a parameter. */
    public enum Type {
        STRING,
        INTEGER
    }

    /**
     * A declared parameter: a name, a type, a constraint (a regular expression the whole value must match, or an inclusive
     * range) and an optional default that satisfies it.
     */
    public record Parameter(String name, Type type, Optional<Pattern> pattern, OptionalLong min, OptionalLong max, Optional<String> defaultValue) {
        public Parameter {
            Objects.requireNonNull(name, "name");
            if (!name.matches("[A-Za-z][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("a parameter name is a letter followed by letters, digits or '_': '" + name + "'");
            }
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(pattern, "pattern");
            Objects.requireNonNull(min, "min");
            Objects.requireNonNull(max, "max");
            Objects.requireNonNull(defaultValue, "defaultValue");
            if (type == Type.INTEGER && (min.isEmpty() || max.isEmpty() || min.getAsLong() > max.getAsLong())) {
                throw new IllegalArgumentException("integer parameter " + name + " states a range");
            }
            if (type == Type.STRING && pattern.isEmpty()) {
                throw new IllegalArgumentException("string parameter " + name + " states the pattern its value must match");
            }
            defaultValue.ifPresent(value -> validate(name, type, pattern, min, max, value));
        }

        /** A string parameter whose value must match {@code regex} entirely. */
        public static Parameter string(String name, String regex, Optional<String> defaultValue) {
            return new Parameter(name, Type.STRING, Optional.of(Pattern.compile(regex)), OptionalLong.empty(), OptionalLong.empty(), defaultValue);
        }

        /** An integer parameter in {@code [min, max]}. */
        public static Parameter integer(String name, long min, long max, Optional<Integer> defaultValue) {
            return new Parameter(name, Type.INTEGER, Optional.empty(), OptionalLong.of(min), OptionalLong.of(max),
                    defaultValue.map(String::valueOf));
        }

        /** The value, if it satisfies the type and the constraint; otherwise an {@link IllegalArgumentException} naming both. */
        public String check(String value) {
            return validate(name, type, pattern, min, max, value);
        }

        private static String validate(String name, Type type, Optional<Pattern> pattern, OptionalLong min, OptionalLong max, String value) {
            Objects.requireNonNull(value, "value");
            if (type == Type.INTEGER) {
                long number;
                try {
                    number = Long.parseLong(value);
                } catch (NumberFormatException notANumber) {
                    throw new IllegalArgumentException("parameter " + name + " is an integer, not '" + value + "'");
                }
                if (number < min.getAsLong() || number > max.getAsLong()) {
                    throw new IllegalArgumentException("parameter " + name + " must be between " + min.getAsLong() + " and "
                            + max.getAsLong() + ", not " + number);
                }
                return Long.toString(number);
            }
            if (!pattern.orElseThrow().matcher(value).matches()) {
                throw new IllegalArgumentException("parameter " + name + " must match " + pattern.orElseThrow().pattern() + ", not '" + value + "'");
            }
            return value;
        }
    }

    /**
     * The plain steps of this fragment with {@code arguments} bound. A parameter with no argument takes its default and is
     * otherwise required; an argument that is not a parameter, or breaks its parameter's type or constraint, refuses the
     * expansion. Nothing is defaulted silently and nothing is left unbound.
     */
    public List<Step> expand(Map<String, String> arguments) {
        return Steps.map(body, binding(parameters, arguments));
    }

    /** The substitution a set of declared parameters and arguments define. Shared with scenario-level parameters. */
    public static UnaryOperator<String> binding(List<Parameter> parameters, Map<String, String> arguments) {
        Map<String, Parameter> byName = new LinkedHashMap<>();
        parameters.forEach(parameter -> byName.put(parameter.name(), parameter));
        for (String given : arguments.keySet()) {
            if (!byName.containsKey(given)) {
                throw new IllegalArgumentException(given + " is not a parameter (declared: " + byName.keySet() + ")");
            }
        }
        Map<String, String> values = new LinkedHashMap<>();
        for (Parameter parameter : parameters) {
            String given = arguments.get(parameter.name());
            if (given == null) {
                given = parameter.defaultValue()
                        .orElseThrow(() -> new IllegalArgumentException("parameter " + parameter.name() + " is required and has no default"));
            }
            values.put(parameter.name(), parameter.check(given));
        }
        return text -> {
            Matcher matcher = REFERENCE.matcher(text);
            StringBuilder out = new StringBuilder();
            while (matcher.find()) {
                String value = values.get(matcher.group(1));
                if (value == null) {
                    throw new IllegalArgumentException("${" + matcher.group(1) + "} is not a declared parameter");
                }
                matcher.appendReplacement(out, Matcher.quoteReplacement(value));
            }
            matcher.appendTail(out);
            return out.toString();
        };
    }
}
