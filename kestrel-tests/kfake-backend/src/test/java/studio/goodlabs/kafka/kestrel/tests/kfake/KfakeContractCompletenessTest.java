// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.contract.BackendContractFixture;
import studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.EndpointsContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;

/**
 * The split of the kfake backend contract suite into parallel partitions (#303) must not let a contract escape. This holds
 * the real partitions to the real contract set, and proves with synthetic partition sets that each way of escaping fails:
 * a check that has never been seen to fail says nothing. It starts no sidecar.
 */
class KfakeContractCompletenessTest {

    private static final List<Class<?>> PARTITIONS = new ArrayList<>(KfakeContractPartitions.ALL);

    // -- the real suite ------------------------------------------------------

    @Test
    void theContractSetIsFoundAndIsNotTrivial() {
        assertThat(KfakeContractPartitions.contractUniverse())
                .as("the scan of the backend-contract module's contract package found the fixtures")
                .contains(HoldContract.class, EndpointsContract.class, BrokerLifecycleContract.class)
                .hasSizeGreaterThan(60);
    }

    @Test
    void everyContractIsImplementedByExactlyOnePartitionOrExcludedWithAReason() {
        assertThat(KfakeContractPartitions.problems(
                        PARTITIONS, KfakeContractPartitions.contractUniverse(), KfakeContractPartitions.EXCLUDED))
                .isEmpty();
    }

    @Test
    void theRegisteredPartitionsAreExactlyThePartitionClassesOfThePackage() {
        assertThat(Set.<Class<?>>copyOf(KfakeContractPartitions.ALL))
                .as("a partition class that is not registered would run its contracts but escape the completeness and honesty checks, "
                        + "and a registered class that no longer exists would hide a contract")
                .isEqualTo(KfakeContractPartitions.partitionsOnDisk());
    }

    @Test
    void theContractsThatPinBrokerPortsShareOnePartition() {
        assertThat(KfakeContractPartitions.pinnedPortProblems(PARTITIONS, KfakeContractPartitions.PINNED_PORTS)).isEmpty();
    }

    @Test
    void everySupplierOfTheSharedFixtureOverridesAContractMethod() {
        assertThat(KfakeContractPartitions.orphanSuppliers(KfakeContractPartition.class,
                        KfakeContractPartitions.contractUniverse()))
                .isEmpty();
    }

    // -- negative controls: each way of escaping is seen ---------------------

    interface ContractA extends BackendContractFixture {
        @Test
        default void a() {}
    }

    interface ContractB extends BackendContractFixture {
        @Test
        default void b() {}
    }

    interface ContractBOnTop extends ContractB {}

    abstract static class PartitionOfA implements ContractA {}

    abstract static class PartitionOfB implements ContractB {}

    abstract static class PartitionOfBoth implements ContractA, ContractB {}

    abstract static class PartitionOfBOnTop implements ContractBOnTop {}

    private static final Set<Class<?>> SYNTHETIC = Set.of(ContractA.class, ContractB.class, ContractBOnTop.class);

    @Test
    void aSyntheticSetThatCoversEveryContractOnceIsAccepted() {
        assertThat(KfakeContractPartitions.problems(List.of(PartitionOfA.class, PartitionOfBOnTop.class), SYNTHETIC, Map.of()))
                .isEmpty();
    }

    @Test
    void aContractNoPartitionImplementsIsReported() {
        assertThat(KfakeContractPartitions.problems(List.of(PartitionOfA.class), SYNTHETIC, Map.of()))
                .anyMatch(problem -> problem.startsWith("ContractB is implemented by no partition"));
    }

    @Test
    void theRealPartitionsWithOneOfThemOmittedAreReportedAsMissingContracts() {
        for (Class<?> omitted : PARTITIONS) {
            List<Class<?>> rest = new ArrayList<>(PARTITIONS);
            rest.remove(omitted);
            assertThat(KfakeContractPartitions.problems(
                            rest, KfakeContractPartitions.contractUniverse(), KfakeContractPartitions.EXCLUDED))
                    .as("without %s", omitted.getSimpleName())
                    .isNotEmpty()
                    .allMatch(problem -> problem.contains("implemented by no partition"));
        }
    }

    @Test
    void aContractThatTwoPartitionsBothImplementIsReportedBecauseItWouldRunTwice() {
        assertThat(KfakeContractPartitions.problems(List.of(PartitionOfBoth.class, PartitionOfB.class), SYNTHETIC, Map.of()))
                .anyMatch(problem -> problem.startsWith("ContractB declares tests and is implemented by"));
    }

    @Test
    void anExclusionNeedsAReasonAndCannotOutliveItsContract() {
        List<Class<?>> partitions = List.of(PartitionOfA.class);
        assertThat(KfakeContractPartitions.problems(partitions, SYNTHETIC,
                        Map.of(ContractB.class, "documented", ContractBOnTop.class, "documented")))
                .as("excluded contracts with reasons are accepted")
                .isEmpty();
        assertThat(KfakeContractPartitions.problems(partitions, SYNTHETIC,
                        Map.of(ContractB.class, " ", ContractBOnTop.class, "documented")))
                .containsExactly("ContractB is excluded without a reason");
        assertThat(KfakeContractPartitions.problems(partitions, SYNTHETIC,
                        Map.of(ContractA.class, "stale", ContractB.class, "documented", ContractBOnTop.class, "documented")))
                .anyMatch(problem -> problem.startsWith("ContractA is excluded but"));
        assertThat(KfakeContractPartitions.problems(partitions, Set.of(ContractA.class),
                        Map.of(ContractB.class, "gone")))
                .containsExactly("ContractB is excluded but is not a contract of the suite: remove the exclusion");
    }

    @Test
    void pinnedPortContractsInDifferentPartitionsAreReported() {
        assertThat(KfakeContractPartitions.pinnedPortProblems(
                        List.of(PartitionOfA.class, PartitionOfB.class), Set.of(ContractA.class, ContractB.class)))
                .hasSize(1);
        assertThat(KfakeContractPartitions.pinnedPortProblems(
                        List.of(PartitionOfBoth.class, PartitionOfB.class), Set.of(ContractA.class, ContractB.class)))
                .as("a partition holding both, and another holding one of them, still spreads them")
                .hasSize(1);
        assertThat(KfakeContractPartitions.pinnedPortProblems(List.of(PartitionOfBoth.class), Set.of(ContractA.class, ContractB.class)))
                .isEmpty();
    }

    /** A fixture whose supplier a contract no longer declares: the contract would default to no traffic and skip. */
    abstract static class FixtureWithAStaleSupplier implements BackendContractFixture {
        public java.util.Optional<String> aSupplierNobodyAsksFor() {
            return java.util.Optional.empty();
        }

        public java.util.Optional<String> sampleSpecIsNotASupplier() {
            return java.util.Optional.empty();
        }
    }

    @Test
    void aSupplierThatOverridesNoContractMethodIsReported() {
        assertThat(KfakeContractPartitions.orphanSuppliers(FixtureWithAStaleSupplier.class, SYNTHETIC))
                .containsExactlyInAnyOrder(
                        "FixtureWithAStaleSupplier.aSupplierNobodyAsksFor overrides no contract method",
                        "FixtureWithAStaleSupplier.sampleSpecIsNotASupplier overrides no contract method");
    }
}
