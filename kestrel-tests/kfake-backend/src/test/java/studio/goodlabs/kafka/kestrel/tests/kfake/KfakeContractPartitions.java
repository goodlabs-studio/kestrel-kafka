// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.net.URISyntaxException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.contract.BackendContractFixture;

/**
 * How the whole backend contract suite is applied to the kfake sidecar, in several test classes that Gradle can run in
 * parallel forks (#303). The suite is one set of contract interfaces; a partition is a test class that implements some of
 * them over its own sidecar. This class is the registry of the partitions, the documented exclusions, and the checks that
 * make the split safe: together the partitions implement every contract exactly once, so a contract added to the
 * backend-contract module cannot silently escape the real backend.
 */
final class KfakeContractPartitions {

    private KfakeContractPartitions() {}

    /**
     * Every partition. {@code KfakeContractCompletenessTest} requires this to be exactly the set of concrete subclasses of
     * {@link KfakeContractPartition} in this package, and the contracts they implement to be exactly the contract set.
     */
    static final List<Class<? extends KfakeContractPartition>> ALL = List.of(
            KfakeBackendContractBrokerTest.class,
            KfakeBackendContractReadHoldTest.class,
            KfakeBackendContractGroupJoinTest.class,
            KfakeBackendContractGroupLifecycleTest.class,
            KfakeBackendContractHeartbeatTest.class,
            KfakeBackendContractTransactionTest.class,
            KfakeBackendContractCoreTest.class);

    /**
     * Contract interfaces that are deliberately not applied to kfake, each with the reason. Empty today: kfake is held to every
     * contract, and a contract that cannot apply to it is first an architectural decision (the backend must then not
     * advertise what the contract proves), never a quiet omission. An entry for a contract a partition does implement is
     * itself a failure, so the list cannot go stale.
     */
    static final Map<Class<?>, String> EXCLUDED = Map.of();

    /**
     * Contracts that name broker ports by number (they scan 21000 upwards for a free range, release it and then start the
     * cluster on it), so two of them running at once in different forks would race for the same range. They are kept in
     * one partition, which is one class in one fork.
     */
    static final Set<Class<?>> PINNED_PORTS = Set.of(
            studio.goodlabs.kafka.kestrel.contract.EndpointsContract.class,
            studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract.class);

    private static final String CONTRACT_PACKAGE = "studio.goodlabs.kafka.kestrel.contract";

    /** Every interface in the backend-contract module's contract package that extends {@link BackendContractFixture}. */
    static Set<Class<?>> contractUniverse() {
        Set<Class<?>> contracts = new TreeSet<>(java.util.Comparator.comparing(Class::getName));
        for (Class<?> candidate : classesOf(BackendContractFixture.class, CONTRACT_PACKAGE)) {
            if (candidate.isInterface() && candidate != BackendContractFixture.class
                    && BackendContractFixture.class.isAssignableFrom(candidate)) {
                contracts.add(candidate);
            }
        }
        return contracts;
    }

    /** The concrete subclasses of {@link KfakeContractPartition} in this package, found by scanning the compiled test classes. */
    static Set<Class<?>> partitionsOnDisk() {
        Set<Class<?>> found = new TreeSet<>(java.util.Comparator.comparing(Class::getName));
        for (Class<?> candidate : classesOf(KfakeContractPartitions.class, KfakeContractPartitions.class.getPackageName())) {
            if (KfakeContractPartition.class.isAssignableFrom(candidate) && !Modifier.isAbstract(candidate.getModifiers())) {
                found.add(candidate);
            }
        }
        return found;
    }

    /**
     * What is wrong with a partition set, as messages; empty when every contract of the universe is implemented by exactly
     * one partition or is excluded with a reason.
     *
     * <p>"Exactly one" is judged on the contracts that declare tests: a contract that only extends another is implemented
     * through it, and its parent is rightly seen from several partitions.
     */
    static List<String> problems(Collection<Class<?>> partitions, Set<Class<?>> universe, Map<Class<?>, String> excluded) {
        List<String> problems = new ArrayList<>();
        for (Class<?> contract : universe) {
            List<String> implementers = partitions.stream().filter(contract::isAssignableFrom).map(Class::getSimpleName).sorted().toList();
            if (excluded.containsKey(contract)) {
                if (excluded.get(contract) == null || excluded.get(contract).isBlank()) {
                    problems.add(contract.getSimpleName() + " is excluded without a reason");
                }
                if (!implementers.isEmpty()) {
                    problems.add(contract.getSimpleName() + " is excluded but " + implementers + " implement it: remove the exclusion");
                }
            } else if (implementers.isEmpty()) {
                problems.add(contract.getSimpleName() + " is implemented by no partition and is not excluded: "
                        + "the real backend would not be held to it");
            } else if (implementers.size() > 1 && declaresTests(contract)) {
                problems.add(contract.getSimpleName() + " declares tests and is implemented by " + implementers
                        + ": it would run more than once");
            }
        }
        for (Class<?> contract : excluded.keySet()) {
            if (!universe.contains(contract)) {
                problems.add(contract.getSimpleName() + " is excluded but is not a contract of the suite: remove the exclusion");
            }
        }
        return problems;
    }

    /** What is wrong with where {@code pinned} contracts sit: all in one partition, since they race for fixed ports. */
    static List<String> pinnedPortProblems(Collection<Class<?>> partitions, Set<Class<?>> pinned) {
        Set<Class<?>> homes = partitions.stream()
                .filter(partition -> pinned.stream().anyMatch(contract -> contract.isAssignableFrom(partition)))
                .collect(Collectors.toSet());
        if (homes.size() > 1) {
            return List.of("the contracts that pin broker ports " + names(pinned) + " are spread over "
                    + names(homes) + ": two forks would race for the same ports");
        }
        return List.of();
    }

    /**
     * The public methods {@code fixture} declares that override no method of any contract: a supplier a contract renamed or
     * removed, which would leave that contract on its default of "no traffic" and its tests skipped, quietly.
     */
    static List<String> orphanSuppliers(Class<?> fixture, Collection<Class<?>> contracts) {
        List<String> orphans = new ArrayList<>();
        for (Method method : fixture.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers()) || Modifier.isStatic(method.getModifiers())
                    || method.isAnnotationPresent(Test.class) || method.isSynthetic()) {
                continue;
            }
            boolean overrides = Stream.concat(contracts.stream(), Stream.of(BackendContractFixture.class))
                    .flatMap(contract -> Stream.of(contract.getMethods()))
                    .anyMatch(declared -> declared.getName().equals(method.getName())
                            && java.util.Arrays.equals(declared.getParameterTypes(), method.getParameterTypes()));
            if (!overrides) {
                orphans.add(fixture.getSimpleName() + "." + method.getName() + " overrides no contract method");
            }
        }
        return orphans;
    }

    /**
     * A class that implements every contract any of {@code partitions} implements: what {@code HonestyCheck} asks "does the
     * backend's test class implement the contract for this capability" of, so the answer is for the suite as a whole and a
     * capability whose contract sits in no partition is still reported. It is only ever used as a class object.
     */
    static Class<?> unionOf(Collection<Class<?>> partitions) {
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        interfaces.add(BackendContractFixture.class);
        for (Class<?> partition : partitions) {
            collectInterfaces(partition, interfaces);
        }
        return Proxy.newProxyInstance(KfakeContractPartitions.class.getClassLoader(), interfaces.toArray(Class<?>[]::new),
                (proxy, method, args) -> {
                    throw new UnsupportedOperationException("the union of the partitions is a class object only");
                }).getClass();
    }

    private static void collectInterfaces(Class<?> type, Set<Class<?>> into) {
        for (Class<?> implemented : type.getInterfaces()) {
            if (Modifier.isPublic(implemented.getModifiers()) && BackendContractFixture.class.isAssignableFrom(implemented)) {
                into.add(implemented);
            }
            collectInterfaces(implemented, into);
        }
        if (type.getSuperclass() != null) {
            collectInterfaces(type.getSuperclass(), into);
        }
    }

    private static boolean declaresTests(Class<?> contract) {
        return Stream.of(contract.getDeclaredMethods()).anyMatch(method -> method.isAnnotationPresent(Test.class));
    }

    private static String names(Collection<Class<?>> types) {
        return types.stream().map(Class::getSimpleName).sorted().toList().toString();
    }

    /** The top-level and member classes of {@code packageName} in the code source (a directory or a jar) that holds {@code anchor}. */
    private static List<Class<?>> classesOf(Class<?> anchor, String packageName) {
        try {
            Path source = Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI());
            String prefix = packageName.replace('.', '/');
            List<String> names;
            if (Files.isDirectory(source)) {
                Path root = source.resolve(prefix);
                try (Stream<Path> files = Files.list(root)) {
                    names = files.map(path -> prefix + "/" + path.getFileName()).toList();
                }
            } else {
                try (FileSystem jar = FileSystems.newFileSystem(source); Stream<Path> files = Files.list(jar.getPath(prefix))) {
                    names = files.map(path -> prefix + "/" + path.getFileName().toString().replaceAll("/$", "")).toList();
                }
            }
            List<Class<?>> classes = new ArrayList<>();
            for (String name : names) {
                if (name.endsWith(".class") && !name.endsWith("module-info.class") && !name.endsWith("package-info.class")) {
                    String className = name.substring(0, name.length() - ".class".length()).replace('/', '.');
                    try {
                        classes.add(Class.forName(className, false, anchor.getClassLoader()));
                    } catch (ClassNotFoundException e) {
                        throw new IllegalStateException(className + " is in the code source but cannot be loaded", e);
                    }
                }
            }
            if (classes.isEmpty()) {
                throw new IllegalStateException("no classes of " + packageName + " were found next to " + anchor.getName());
            }
            return classes;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
