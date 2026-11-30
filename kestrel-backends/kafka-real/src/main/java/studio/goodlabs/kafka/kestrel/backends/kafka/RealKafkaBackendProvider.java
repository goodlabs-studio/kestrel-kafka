// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;

/**
 * The real Apache Kafka backend (ADR-0021), selected by the name {@code kafka} with the options below. It drives a real
 * cluster through an interposer; it does not simulate one.
 *
 * <p>Options are a closed list: an unknown key, or a combination that cannot work, is refused when the backend is
 * created, never ignored.
 *
 * <ul>
 *   <li>{@code provisioner}: {@code external} (default) or the name of another {@link KafkaClusterProvisioner} on the
 *       classpath, such as {@code managed} from the managed artifact. A name that is not on the classpath is refused with
 *       the names that are.
 *   <li>{@code interposer-listen-host} (default {@code 127.0.0.1}), {@code interposer-port} (default 0, an ephemeral
 *       port; an external cluster needs the fixed port its listener advertises), {@code interposer-advertised-host}
 *       (default the listen host): the address a workload connects to, which must be reachable from where it runs.
 *   <li>{@code startup-timeout}: seconds allowed for provisioning and topic creation (default 240).
 *   <li>{@code event-retention}: how many events a session keeps for replay (default 65536).
 *   <li>Those of the provisioner: {@code bootstrap}, {@code witness-bootstrap}, {@code broker-id}, {@code kafka-release}
 *       for {@code external}; {@code kafka-image} for {@code managed}.
 * </ul>
 */
public final class RealKafkaBackendProvider implements BackendProvider {

    /** The name a caller selects this backend by. */
    public static final String NAME = "kafka";

    private static final Set<String> OWN_OPTIONS = Set.of(
            "provisioner", "interposer-listen-host", "interposer-port", "interposer-advertised-host", "startup-timeout",
            "event-retention");

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        Map<String, KafkaClusterProvisioner> provisioners = new LinkedHashMap<>();
        KafkaClusterProvisioner external = new ExternalBootstrapProvisioner();
        provisioners.put(external.name(), external);
        for (KafkaClusterProvisioner found : ServiceLoader.load(KafkaClusterProvisioner.class)) {
            provisioners.putIfAbsent(found.name(), found);
        }
        String selected = config.getOrDefault("provisioner", ExternalBootstrapProvisioner.NAME);
        KafkaClusterProvisioner provisioner = provisioners.get(selected);
        if (provisioner == null) {
            throw new IllegalArgumentException("no provisioner named '" + selected + "'; available: " + new TreeSet<>(provisioners.keySet())
                    + (selected.equals("managed") ? " (the managed provisioner is the artifact kestrel-backend-kafka-managed)" : ""));
        }
        Set<String> allowed = new TreeSet<>(OWN_OPTIONS);
        allowed.addAll(provisioner.options());
        for (String key : config.keySet()) {
            if (!allowed.contains(key)) {
                throw new IllegalArgumentException("unknown option '" + key + "' for the kafka backend with provisioner '"
                        + selected + "'; allowed: " + allowed);
            }
        }
        int port = parse(config, "interposer-port", 0, 0, 65_535);
        if (selected.equals(ExternalBootstrapProvisioner.NAME) && port == 0) {
            throw new IllegalArgumentException("an external cluster advertises a fixed interposer address: set 'interposer-port'");
        }
        String listenHost = config.getOrDefault("interposer-listen-host", "127.0.0.1");
        return new RealKafkaBackend(
                provisioner,
                config,
                listenHost,
                port,
                config.getOrDefault("interposer-advertised-host", listenHost),
                parse(config, "startup-timeout", 240, 1, 3_600),
                parse(config, "event-retention", EventLog.DEFAULT_RETENTION, 1, 10_000_000));
    }

    /** A number within its range, refused here, before any cluster, container or port exists, and never when it is first used. */
    private static int parse(Map<String, String> config, String key, int fallback, int min, int max) {
        String value = config.get(key);
        if (value == null) {
            return fallback;
        }
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("option '" + key + "' is a number: " + value);
        }
        if (parsed < min || parsed > max) {
            throw new IllegalArgumentException("option '" + key + "' is between " + min + " and " + max + ": " + value);
        }
        return parsed;
    }
}
