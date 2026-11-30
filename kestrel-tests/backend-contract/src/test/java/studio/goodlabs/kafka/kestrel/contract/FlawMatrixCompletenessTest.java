// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * The flaw matrix of the bites tests is still whole: every deliberate flaw of every double has a stated detector in the
 * expectations (so none can be dropped, or added without saying which contract test must detect it), each expectation file
 * counts the contract's {@code @Test} methods, and every method named as a detector is a method the contract
 * declares. {@code ContractRunner} runs every method against every flaw and compares the methods that detect it with these
 * expectations, exactly (see the bites tests); this test holds the other side, that nothing fell out of the table.
 */
class FlawMatrixCompletenessTest {

    private record Table(Class<?> contract, String prefix, Class<? extends Enum<?>> flaws, Set<String> notRun) {
        static Table of(Class<?> contract, String prefix, Class<? extends Enum<?>> flaws, String... notRun) {
            return new Table(contract, prefix, flaws, Set.of(notRun));
        }
    }

    private static final String[] FIELD_PATCH_ONLY = {
        "NONE", "TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST", "PATCH_CHANGES_THE_CLUSTER", "PERSISTENT_RULE_FIRES_ONCE",
        "DISARMED_RULE_GOES_ON_PATCHING"
    };

    /** Each flaw enum a bites class runs, with the flaws it documents as proven elsewhere (they have no row here). */
    private static List<Table> tables() {
        return List.of(
                Table.of(ResponsePatchContract.class, "patch.", ObservingBackend.PatchFlaw.class, "NONE"),
                Table.of(FrameCorruptionContract.class, "patch.", ObservingBackend.PatchFlaw.class, FIELD_PATCH_ONLY),
                Table.of(FrameCorruptionContract.class, "corruption.", ObservingBackend.CorruptionFlaw.class, "NONE"),
                Table.of(ResponseSnapshotContract.class, "patch.", ObservingBackend.PatchFlaw.class, FIELD_PATCH_ONLY),
                Table.of(ResponseSnapshotContract.class, "snapshot.", ObservingBackend.SnapshotFlaw.class, "NONE"),
                Table.of(BrokerAvailabilityContract.class, "flaw.", ObservingBackend.AvailabilityFlaw.class, "NONE"),
                Table.of(CloseBrokerConnectionsContract.class, "flaw.", ObservingBackend.CloseFlaw.class, "NONE"),
                Table.of(MutationTriggerContract.class, "flaw.", ObservingBackend.TriggerFlaw.class, "NONE"),
                Table.of(MutationTriggerContract.class, "trail.", ObservingBackend.TriggerFlaw.class, "NONE"),
                Table.of(RetainedResponseContract.class, "flaw.", ObservingBackend.RetentionFlaw.class, "NONE"),
                Table.of(ObservationContract.class, "flaw.", ObservingBackend.Flaw.class, "NONE",
                        "CONNECTION_NAMED_WITHOUT_CAPABILITY", "ACKS_NAMED_WITHOUT_CAPABILITY")); // their own tests
    }

    private static Properties load(String contract) throws Exception {
        try (InputStream in = FlawMatrixCompletenessTest.class.getResourceAsStream("/flaw-expectations/" + contract + ".properties")) {
            assertThat(in).as("the expectations of %s", contract).isNotNull();
            Properties properties = new Properties();
            properties.load(new java.io.InputStreamReader(in, StandardCharsets.UTF_8));
            return properties;
        }
    }

    @Test
    void everyFlawOfEveryBitesClassHasAStatedDetector() throws Exception {
        List<String> missing = new ArrayList<>();
        for (Table table : tables()) {
            Properties expectations = load(table.contract().getSimpleName());
            for (Enum<?> flaw : table.flaws().getEnumConstants()) {
                if (!table.notRun().contains(flaw.name()) && expectations.getProperty(table.prefix() + flaw.name()) == null) {
                    missing.add(table.contract().getSimpleName() + ": " + table.prefix() + flaw.name());
                }
            }
        }
        assertThat(missing).as("flaws that no expectation says which contract test must detect").isEmpty();
    }

    @Test
    void everyDeliberateFlawNamesAtLeastOneDetector() throws Exception {
        List<String> undetected = new ArrayList<>();
        for (Table table : tables()) {
            Properties expectations = load(table.contract().getSimpleName());
            for (Enum<?> flaw : table.flaws().getEnumConstants()) {
                if (table.notRun().contains(flaw.name())) {
                    continue;
                }
                String detectors = expectations.getProperty(table.prefix() + flaw.name(), "");
                if (Arrays.stream(detectors.split(",")).map(String::trim).noneMatch(s -> !s.isEmpty())) {
                    undetected.add(table.contract().getSimpleName() + ": " + table.prefix() + flaw.name());
                }
            }
        }
        assertThat(undetected).as("a flaw with no contract test that must catch it is not proven").isEmpty();
    }

    @Test
    void theExpectationsCountTheMethodsTheContractsDeclareAndNameOnlyMethodsThatExist() throws Exception {
        List<String> problems = new ArrayList<>();
        for (Table table : tables()) {
            String name = table.contract().getSimpleName();
            Properties expectations = load(name);
            Set<String> declared = new TreeSet<>();
            ContractRunner.testMethods(table.contract()).forEach(m -> declared.add(m.getName()));
            if (name.equals("ObservationContract")) {
                declared.clear(); // the observation contracts are run together: their methods are named Contract.method
                for (Class<?> type : ObservationContractBitesTest.contractsRun()) {
                    ContractRunner.testMethods(type).forEach(m -> declared.add(type.getSimpleName() + "." + m.getName()));
                }
            }
            if (Integer.parseInt(expectations.getProperty("methods").trim()) != declared.size()) {
                problems.add(name + " expects " + expectations.getProperty("methods") + " methods but declares " + declared.size());
            }
            for (String key : expectations.stringPropertyNames()) {
                if (key.equals("racy")) {
                    problems.add(name + ": race exemptions are forbidden");
                    continue;
                }
                if (key.equals("methods")) {
                    continue;
                }
                for (String entry : expectations.getProperty(key).split(",")) {
                    String method = entry.trim().split(":")[0];
                    if (!method.isEmpty() && !declared.contains(method)) {
                        problems.add(name + ": " + key + " names " + method + ", which the contract does not declare");
                    }
                }
            }
        }
        assertThat(problems).isEmpty();
    }
}
