// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The core modules (domain, application) have no third-party runtime dependency, and in
 * particular none of the transport libraries: the control protocol is an adapter concern (ADR-0010).
 */
class CoreDependenciesTest {

    private static List<String> coreRuntimeClasspath() {
        String property = System.getProperty("kestrel.coreRuntimeClasspath");
        assertThat(property).as("set by the build: the resolved runtime classpath of the core modules").isNotNull();
        return Arrays.stream(property.split(java.io.File.pathSeparator)).filter(name -> !name.isBlank()).toList();
    }

    @Test
    void theCoreRuntimeClasspathHoldsOnlyKestrelModules() {
        assertThat(coreRuntimeClasspath())
                .as("the core depends on the JDK and on itself, nothing else")
                .allSatisfy(name -> assertThat(name).startsWith("kestrel-"));
    }

    @Test
    void noTransportLibraryReachesTheCore() {
        assertThat(coreRuntimeClasspath())
                .noneMatch(name -> name.contains("grpc") || name.contains("protobuf") || name.contains("protoc")
                        || name.contains("netty") || name.contains("annotations-api"));
    }

    @Test
    void theClasspathWasActuallyResolved() {
        assertThat(coreRuntimeClasspath()).anyMatch(name -> name.startsWith("kestrel-domain"));
    }
}
