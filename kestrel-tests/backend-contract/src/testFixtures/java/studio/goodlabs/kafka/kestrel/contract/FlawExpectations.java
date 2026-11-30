// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * Which contract methods must detect which deliberate flaw. One file per contract, {@code flaw-expectations/<Contract>.properties}
 * on the test classpath: {@code methods} is the number of {@code @Test} methods the contract declares (so a method cannot be
 * dropped from the matrix unnoticed) and each other key is a flaw label, whose value lists the methods that must fail. An absent
 * key is an unexpected flaw and fails: a new flaw needs its intended detector stated.
 */
final class FlawExpectations {

    private static final String RECORD_DIR = System.getProperty("kestrel.flaw.record");

    private FlawExpectations() {}

    static Set<String> expected(String contract, String label) {
        Properties properties = load(contract);
        String value = properties.getProperty(label);
        if (value == null) {
            throw new AssertionError("no expectation for '" + label + "' in flaw-expectations/" + contract + ".properties: state which"
                    + " contract test methods must detect it (record with -Dkestrel.flaw.record=<dir> after review)");
        }
        Set<String> names = new TreeSet<>();
        Arrays.stream(value.split(",")).map(String::trim).filter(s -> !s.isEmpty()).forEach(names::add);
        return names;
    }

    /**
     * The contract methods that are expected to be skipped for this flaw (an assumption that a capability is advertised did not hold).
     * Stated for every flaw, empty when none is: a method that is applicable must run, so one that starts to skip is a change of the
     * contract's meaning for that double and is reported, not accepted because a skip is not a failure.
     */
    static Set<String> expectedSkipped(String contract, String label) {
        String value = load(contract).getProperty(label + ".skipped");
        if (value == null) {
            throw new AssertionError("no skip expectation for '" + label + "' in flaw-expectations/" + contract + ".properties: state which"
                    + " contract test methods are skipped for it (an empty value if none; record with -Dkestrel.flaw.record=<dir> after review)");
        }
        Set<String> names = new TreeSet<>();
        Arrays.stream(value.split(",")).map(String::trim).filter(x -> !x.isEmpty()).forEach(names::add);
        return names;
    }

    /** The {@code method:Exception} pairs that are expected to end in a plain exception for this flaw (never counted as detection). */
    static Set<String> expectedErrors(String contract, String label) {
        String value = load(contract).getProperty(label + ".errored");
        Set<String> names = new TreeSet<>();
        if (value != null) {
            Arrays.stream(value.split(",")).map(String::trim).filter(x -> !x.isEmpty()).forEach(names::add);
        }
        return names;
    }

    /**
     * The contract's methods whose outcome depends on an interleaving that the method itself creates between threads (a release
     * racing a close). Which flaws they detect can vary from run to run, so they neither must detect a flaw they are not listed
     * for nor may fail one they are listed for; every other method is exact.
     */
    static Set<String> racy(String contract) {
        String value = load(contract).getProperty("racy");
        Set<String> names = new TreeSet<>();
        if (value != null) {
            Arrays.stream(value.split(",")).map(String::trim).filter(x -> !x.isEmpty()).forEach(names::add);
        }
        return names;
    }

    static void requireMatrix(String contract, int methods) {
        String value = load(contract).getProperty("methods");
        if (value == null || Integer.parseInt(value.trim()) != methods) {
            throw new AssertionError(contract + " declares " + methods + " @Test methods and the matrix expects " + value
                    + ": a contract test was added or removed, the expectations must be reviewed");
        }
    }

    private static Properties load(String contract) {
        String resource = "flaw-expectations/" + contract + ".properties";
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        try (InputStream in = loader.getResourceAsStream(resource)) {
            if (in == null) {
                throw new AssertionError("missing " + resource);
            }
            Properties properties = new Properties();
            properties.load(new java.io.InputStreamReader(in, StandardCharsets.UTF_8));
            return properties;
        } catch (IOException e) {
            throw new IllegalStateException(resource, e);
        }
    }

    static boolean recording(String contract, String label, Set<String> detected, Set<String> errors, Set<String> skipped, int methods) {
        if (RECORD_DIR == null || contract.startsWith("RunnerFake")) { // the fakes of the runner's own test have hand-written expectations
            return false;
        }
        synchronized (FlawExpectations.class) {
            try {
                Path file = Path.of(RECORD_DIR, contract + ".properties");
                Files.createDirectories(file.getParent());
                if (!Files.exists(file)) {
                    Files.writeString(file, "methods=" + methods + "\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE);
                }
                String existing = Files.readString(file);
                StringBuilder add = new StringBuilder();
                if (!existing.contains("\n" + label + "=")) {
                    add.append(label).append('=').append(String.join(",", detected)).append('\n');
                    if (!errors.isEmpty()) {
                        add.append(label).append(".errored=").append(String.join(",", errors)).append('\n');
                    }
                }
                if (!existing.contains("\n" + label + ".skipped=")) {
                    add.append(label).append(".skipped=").append(String.join(",", skipped)).append('\n');
                }
                if (add.length() > 0) {
                    Files.writeString(file, add.toString(), StandardCharsets.UTF_8, StandardOpenOption.APPEND);
                }
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
        return true;
    }
}
