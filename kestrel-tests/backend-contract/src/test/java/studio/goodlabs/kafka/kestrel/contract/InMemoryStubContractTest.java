package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;

/**
 * The stub advertises no capabilities, so it runs only the mandatory contracts. It
 * deliberately does not implement {@link FaultArmingContract}.
 */
class InMemoryStubContractTest implements CoreBackendContract, HonestyContract {

    @Override
    public ClusterBackend createBackend() {
        return new InMemoryBackend();
    }
}
