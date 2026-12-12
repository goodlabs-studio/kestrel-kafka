// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import com.tngtech.archunit.core.domain.PackageMatcher;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The classification of Java packages (ADR-0008, #114), read from {@code kestrel-dist/package-classification.txt},
 * the one home of the designated public-package list. {@code :kestrel-dist:verifyDistribution} reads the same file.
 * Internal wins over public; a package that matches neither is unclassified. A public package has one of three levels
 * (consolidation design 4, #525 S9): {@code public-consumer}, {@code public-authoring} or {@code public-spi}.
 */
final class PackageClassification {

    enum Kind {
        PUBLIC,
        INTERNAL,
        UNCLASSIFIED
    }

    /** Who a public package is for: the audience, and with it the stability promise. */
    enum Level {
        CONSUMER,
        AUTHORING,
        SPI
    }

    /** {@code level} is absent for an internal entry. */
    private record Entry(Kind kind, Optional<Level> level, String pattern, PackageMatcher matcher) {}

    static final String FILE = "kestrel-dist/package-classification.txt";

    private final List<Entry> entries;

    private PackageClassification(List<Entry> entries) {
        this.entries = entries;
    }

    /** The file of the repository the build is running in ({@code kestrel.repositoryRoot}, set by the build). */
    static PackageClassification ofRepository() {
        String root = System.getProperty("kestrel.repositoryRoot");
        if (root == null) {
            throw new IllegalStateException("kestrel.repositoryRoot is not set: the build sets it");
        }
        try {
            return parse(Files.readAllLines(Path.of(root).resolve(FILE)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static PackageClassification parse(List<String> lines) {
        List<Entry> entries = new ArrayList<>();
        for (String raw : lines) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] parts = line.split("\\s+");
            if (parts.length != 2) {
                throw new IllegalArgumentException("not '<kind> <pattern>': " + raw);
            }
            Kind kind = Kind.PUBLIC;
            Optional<Level> level;
            switch (parts[0]) {
                case "public-consumer":
                    level = Optional.of(Level.CONSUMER);
                    break;
                case "public-authoring":
                    level = Optional.of(Level.AUTHORING);
                    break;
                case "public-spi":
                    level = Optional.of(Level.SPI);
                    break;
                case "internal":
                    kind = Kind.INTERNAL;
                    level = Optional.empty();
                    break;
                default:
                    throw new IllegalArgumentException(
                            "the kind is public-consumer, public-authoring, public-spi or internal: " + raw);
            }
            if (parts[1].contains("*")) {
                throw new IllegalArgumentException("only a name, x.., ..x.. and a..b are supported (verifyDistribution reads this file too): " + raw);
            }
            entries.add(new Entry(kind, level, parts[1], PackageMatcher.of(parts[1])));
        }
        return new PackageClassification(entries);
    }

    Kind classify(String packageName) {
        boolean isPublic = false;
        for (Entry e : entries) {
            if (e.matcher().matches(packageName)) {
                if (e.kind() == Kind.INTERNAL) {
                    return Kind.INTERNAL;
                }
                isPublic = true;
            }
        }
        return isPublic ? Kind.PUBLIC : Kind.UNCLASSIFIED;
    }

    /**
     * The level of a public package, empty for an internal or unclassified one.
     *
     * @throws IllegalStateException when the package matches entries of two levels: a package has one audience
     */
    Optional<Level> level(String packageName) {
        if (classify(packageName) != Kind.PUBLIC) {
            return Optional.empty();
        }
        Set<Level> levels = EnumSet.noneOf(Level.class);
        for (Entry e : entries) {
            if (e.kind() == Kind.PUBLIC && e.matcher().matches(packageName)) {
                levels.add(e.level().orElseThrow());
            }
        }
        if (levels.size() > 1) {
            throw new IllegalStateException(packageName + " is classified at two levels: " + levels);
        }
        return levels.stream().findFirst();
    }

    String[] patterns(Kind kind) {
        return entries.stream().filter(e -> e.kind() == kind).map(Entry::pattern).toArray(String[]::new);
    }
}
