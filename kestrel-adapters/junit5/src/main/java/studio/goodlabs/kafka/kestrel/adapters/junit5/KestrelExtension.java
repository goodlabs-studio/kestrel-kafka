// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.platform.commons.support.AnnotationSupport;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/**
 * Resolves {@link Kestrel}, {@link Scenarios} and {@code ClusterHandle} for tests annotated with {@link KestrelTest}. It is an
 * integration layer over the facade (consolidation design 9, #525 S9) and holds no engine of its own.
 *
 * <p>It owns two lifetimes (ADR-0014). The backend registry is one for the whole test run, found through the providers on the
 * classpath and closed when the run ends. The facade is one for each test, built over that registry with the annotation's backend as
 * its default target, and closed when the test ends on every exit path: that cancels a run still going and closes every cluster still
 * open, and a cleanup that failed fails the test and is not swallowed.
 */
public final class KestrelExtension implements ParameterResolver, BeforeEachCallback {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(KestrelExtension.class);
    private static final String REGISTRY = "registry";
    private static final String FACADE = "facade";
    private static final String CLUSTER = "cluster";

    @Override
    public boolean supportsParameter(ParameterContext parameter, ExtensionContext extension) {
        Class<?> type = parameter.getParameter().getType();
        return type == Kestrel.class || type == Scenarios.class || type == ClusterHandle.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameter, ExtensionContext extension) {
        Class<?> type = parameter.getParameter().getType();
        if (type == ClusterHandle.class) {
            // Opened in beforeEach, where an unsupported or failed opening can end the test as the mapping says: the
            // engine wraps whatever a parameter resolver throws, which would turn an abort into a failure.
            Object opened = extension.getStore(NAMESPACE).get(CLUSTER);
            if (!(opened instanceof OwnedCluster cluster)) {
                throw new ParameterResolutionException("the cluster of this test was not opened");
            }
            return cluster.handle;
        }
        KestrelTest configuration = configuration(extension)
                .orElseThrow(() -> new ParameterResolutionException(
                        type.getSimpleName() + " needs @KestrelTest(backend = \"...\") on the test class or method"));
        Kestrel facade = facade(extension, configuration);
        if (type == Kestrel.class) {
            return facade;
        }
        return new ScenarioRuns(facade, target(configuration), configuration.unsupported(), configuration.inapplicable());
    }

    /**
     * Opens the cluster of a test that declares a {@code ClusterHandle} parameter, before the test runs, through the test's facade. It
     * is released when the test ends, on every exit path, and a release that fails is reported by the engine as a failure of the test,
     * not swallowed.
     */
    @Override
    public void beforeEach(ExtensionContext extension) {
        boolean wantsCluster = extension.getTestMethod()
                .map(m -> Arrays.asList(m.getParameterTypes()).contains(ClusterHandle.class))
                .orElse(false);
        if (!wantsCluster) {
            return;
        }
        KestrelTest configuration = configuration(extension)
                .orElseThrow(() -> new ParameterResolutionException(
                        "a ClusterHandle needs @KestrelTest(backend = \"...\") on the test class or method"));
        Kestrel facade = facade(extension, configuration);
        ClusterHandle handle = new ClusterRuns(facade, configuration).open();
        extension.getStore(NAMESPACE).put(CLUSTER, new OwnedCluster(handle));
    }

    /** The test's facade, created on first use over the run's registry. The engine closes it when the test's context ends. */
    private static Kestrel facade(ExtensionContext extension, KestrelTest configuration) {
        return extension.getStore(NAMESPACE)
                .computeIfAbsent(FACADE, key -> new OwnedFacade(build(extension, configuration)), OwnedFacade.class)
                .kestrel;
    }

    private static Kestrel build(ExtensionContext extension, KestrelTest configuration) {
        BackendRegistry registry = extension.getRoot()
                .getStore(NAMESPACE)
                .computeIfAbsent(REGISTRY, key -> new OwnedRegistry(BackendRegistry.discover()), OwnedRegistry.class)
                .registry();
        Kestrel.Builder builder = Kestrel.builder().sharedRegistry(registry).defaultTarget(target(configuration));
        for (Class<? extends ActorExecutorProvider> provider : configuration.executors()) {
            builder.actorExecutor(instantiate(provider));
        }
        return builder.build();
    }

    private static ActorExecutorProvider instantiate(Class<? extends ActorExecutorProvider> provider) {
        try {
            return provider.getDeclaredConstructor().newInstance();
        } catch (NoSuchMethodException | InstantiationException | IllegalAccessException | InvocationTargetException e) {
            throw new ParameterResolutionException(
                    "@KestrelTest executor " + provider.getName() + " needs a public no-argument constructor", e);
        }
    }

    private static ExecutionTarget target(KestrelTest configuration) {
        return new ExecutionTarget(configuration.backend(), options(configuration));
    }

    private static Optional<KestrelTest> configuration(ExtensionContext extension) {
        Optional<KestrelTest> onMethod =
                extension.getElement().flatMap(e -> AnnotationSupport.findAnnotation(e, KestrelTest.class));
        if (onMethod.isPresent()) {
            return onMethod;
        }
        return extension.getTestClass()
                .flatMap(c -> AnnotationSupport.findAnnotation(c, KestrelTest.class, extension.getEnclosingTestClasses()));
    }

    private static Map<String, String> options(KestrelTest configuration) {
        Map<String, String> options = new LinkedHashMap<>();
        for (String option : configuration.options()) {
            int equals = option.indexOf('=');
            if (equals <= 0) {
                throw new ParameterResolutionException(
                        "@KestrelTest option '" + option + "' is not name=value");
            }
            String name = option.substring(0, equals);
            if (options.put(name, option.substring(equals + 1)) != null) {
                throw new ParameterResolutionException("@KestrelTest option '" + name + "' is given twice");
            }
        }
        return options;
    }

    /** A cluster opened for one test: the facade tracks it too, and releases it if the test did not. */
    private static final class OwnedCluster implements AutoCloseable {

        private final ClusterHandle handle;

        OwnedCluster(ClusterHandle handle) {
            this.handle = handle;
        }

        @Override
        public void close() {
            handle.close();
        }
    }

    /** The facade as a resource of the test's context, so the engine closes it when the test ends. */
    private static final class OwnedFacade implements AutoCloseable {

        private final Kestrel kestrel;

        OwnedFacade(Kestrel kestrel) {
            this.kestrel = kestrel;
        }

        @Override
        public void close() {
            kestrel.close();
        }
    }

    /** The registry as a resource of the root context, so the engine closes it once the run is over. */
    private static final class OwnedRegistry implements AutoCloseable {

        private final BackendRegistry registry;

        OwnedRegistry(BackendRegistry registry) {
            this.registry = registry;
        }

        BackendRegistry registry() {
            return registry;
        }

        @Override
        public void close() {
            registry.close();
        }
    }
}
