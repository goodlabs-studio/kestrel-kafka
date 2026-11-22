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
    BROKER_REMOVED,
    /** A connection rule closed it at accept, before any byte was read (ADR-0015 amendment, D2-01). It names no request. */
    REFUSED
}
