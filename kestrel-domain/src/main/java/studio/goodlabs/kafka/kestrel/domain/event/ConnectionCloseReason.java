package studio.goodlabs.kafka.kestrel.domain.event;

/** Why a connection closed, as far as the backend can tell. */
public enum ConnectionCloseReason {
    /** A fault rule closed it. */
    FAULT,
    /** The peer closed it. */
    PEER,
    /** The backend shut down. */
    SHUTDOWN,
    /** The broker the connection was to was removed from the cluster. */
    BROKER_REMOVED
}
