package studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.api;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.internal.Hidden;

/** Package-private, so its signatures reach no caller. */
class NotAccessible {
    public Hidden exposesOnlyWithinThePackage() {
        return new Hidden();
    }

    /** Public, but inside a package-private class. */
    public static class Nested {
        public Hidden alsoUnreachable() {
            return new Hidden();
        }
    }
}
