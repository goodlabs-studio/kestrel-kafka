// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * An owner of a sidecar that never cleans up: it opens a cluster, says which process it started, and
 * waits to be killed. The test kills it the hard way and looks for what it left behind.
 */
public final class OwnerMain {

    private OwnerMain() {}

    public static void main(String[] args) throws Exception {
        BackendRegistry registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
        var open = KestrelBootstrap.openCluster(registry, "kfake", Map.of("executable", args[0]));
        var opening = open.open(ClusterRequest.of(
                new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7))));
        if (opening.opened().isEmpty()) {
            System.out.println("FAILED " + opening);
            System.exit(2);
        }
        long sidecar = ProcessHandle.current()
                .children()
                .filter(child -> child.info().command().map(c -> c.contains("kestrel-kfake")).orElse(false))
                .findFirst()
                .orElseThrow()
                .pid();
        System.out.println("READY " + sidecar);
        System.out.flush();
        Thread.sleep(Long.MAX_VALUE);
    }
}
