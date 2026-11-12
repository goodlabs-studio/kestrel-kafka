package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

/** The control-protocol versions this adapter speaks (ADR-0010). */
public final class ControlProtocol {

    /** The oldest control-protocol version this adapter can speak. */
    public static final int MIN_VERSION = 1;

    /** The newest control-protocol version this adapter can speak. */
    public static final int MAX_VERSION = 1;

    private ControlProtocol() {}
}
