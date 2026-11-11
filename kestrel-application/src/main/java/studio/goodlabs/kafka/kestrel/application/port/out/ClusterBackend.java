package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import java.util.Set;

/**
 * A handle on one kind of simulator or cluster provider. Holds no per-test state: each test
 * gets its own {@link ClusterSession} from {@link #start}, and sessions are independent.
 */
public interface ClusterBackend {

    /** What this backend can ever do, regardless of configuration. */
    BackendCapabilities capabilities();

    /**
     * Whether this backend can run {@code spec} with the {@code required} capabilities.
     * Capabilities may depend on configuration, such as the protocol version, so this is more
     * precise than {@link #capabilities()}. It must not provision anything, and a
     * {@link PreflightResult.Supported} answer must be consistent with {@link #capabilities()}.
     */
    PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required);

    /**
     * Provisions an isolated cluster for one test. The caller owns the session and must
     * close it.
     *
     * @throws BackendError if the cluster cannot be started
     */
    ClusterSession start(ClusterSpecification spec);
}
