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
import java.util.List;

/**
 * The classification of Java packages (ADR-0008, #114), read from {@code kestrel-dist/package-classification.txt},
 * the one home of the designated public-package list. {@code :kestrel-dist:verifyDistribution} reads the same file.
 * Internal wins over public; a package that matches neither is unclassified.
 */
final class PackageClassification {

    enum Kind {
        PUBLIC,
        INTERNAL,
        UNCLASSIFIED
    }

    private record Entry(Kind kind, String pattern, PackageMatcher matcher) {}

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
            Kind kind;
            switch (parts[0]) {
                case "public":
                    kind = Kind.PUBLIC;
                    break;
                case "internal":
                    kind = Kind.INTERNAL;
                    break;
                default:
                    throw new IllegalArgumentException("the kind is public or internal: " + raw);
            }
            if (parts[1].contains("*")) {
                throw new IllegalArgumentException("only a name, x.., ..x.. and a..b are supported (verifyDistribution reads this file too): " + raw);
            }
            entries.add(new Entry(kind, parts[1], PackageMatcher.of(parts[1])));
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

    String[] patterns(Kind kind) {
        return entries.stream().filter(e -> e.kind() == kind).map(Entry::pattern).toArray(String[]::new);
    }
}
