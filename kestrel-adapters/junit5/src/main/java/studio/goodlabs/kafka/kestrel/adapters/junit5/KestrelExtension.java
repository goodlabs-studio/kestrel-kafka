package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.platform.commons.support.AnnotationSupport;
import org.junit.platform.commons.support.SearchOption;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/**
 * Resolves {@link Scenarios} for tests annotated with {@link Kestrel}, and owns the backend registry (ADR-0014):
 * one for the whole test run, found through the providers on the classpath, closed when the run ends. A failure to
 * close it (a session or a process that could not be released) is reported, not swallowed.
 */
public final class KestrelExtension implements ParameterResolver {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(KestrelExtension.class);
    private static final String REGISTRY = "registry";

    @Override
    public boolean supportsParameter(ParameterContext parameter, ExtensionContext extension) {
        return parameter.getParameter().getType() == Scenarios.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameter, ExtensionContext extension) {
        Kestrel configuration = configuration(extension)
                .orElseThrow(() -> new ParameterResolutionException(
                        "Scenarios needs @Kestrel(backend = \"...\") on the test class or method"));
        BackendRegistry registry = extension.getRoot()
                .getStore(NAMESPACE)
                .getOrComputeIfAbsent(REGISTRY, key -> new OwnedRegistry(BackendRegistry.discover()), OwnedRegistry.class)
                .registry();
        return new ScenarioRuns(
                registry, configuration.backend(), options(configuration), configuration.unsupported(), configuration.inapplicable());
    }

    private static Optional<Kestrel> configuration(ExtensionContext extension) {
        Optional<Kestrel> onMethod = extension.getElement().flatMap(e -> AnnotationSupport.findAnnotation(e, Kestrel.class));
        if (onMethod.isPresent()) {
            return onMethod;
        }
        return extension.getTestClass()
                .flatMap(c -> AnnotationSupport.findAnnotation(c, Kestrel.class, SearchOption.INCLUDE_ENCLOSING_CLASSES));
    }

    private static Map<String, String> options(Kestrel configuration) {
        Map<String, String> options = new LinkedHashMap<>();
        for (String option : configuration.options()) {
            int equals = option.indexOf('=');
            if (equals <= 0) {
                throw new ParameterResolutionException(
                        "@Kestrel option '" + option + "' is not name=value");
            }
            String name = option.substring(0, equals);
            if (options.put(name, option.substring(equals + 1)) != null) {
                throw new ParameterResolutionException("@Kestrel option '" + name + "' is given twice");
            }
        }
        return options;
    }

    /** The registry as a resource of the root context, so the engine closes it once the run is over. */
    private static final class OwnedRegistry implements ExtensionContext.Store.CloseableResource {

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
