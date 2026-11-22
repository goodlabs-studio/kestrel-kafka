package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes a client connect to the backend the way an unmodified client would, which the
 * connection fault contract needs and the suite cannot do itself (ADR-0015 amendment, D2-01). For a real backend this
 * is a TCP connection to a bootstrap address that sends an {@code ApiVersions} request and reads the answer; for a
 * double it is whatever makes the double behave as that client would.
 */
public interface ConnectionTraffic {

    /** Connects to a broker of {@code session}: the connect itself is not what a refusal rejects, the first answer is. */
    Connection connect(ClusterSession session);

    /** One client connection. */
    interface Connection extends AutoCloseable {

        /**
         * Sends one request and waits for its answer. True if the broker answered; false if the connection ended or
         * was reset before a single byte of an answer arrived (what a close at accept looks like to a client).
         */
        boolean answered();

        @Override
        void close();
    }
}
