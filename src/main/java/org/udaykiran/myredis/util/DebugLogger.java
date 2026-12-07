package org.udaykiran.myredis.util;

/**
 * Centralized debug trace logger controlled by the {@code myredis.trace} JVM system property.
 *
 * <p>Trace logging is disabled by default and can be enabled at startup with
 * {@code -Dmyredis.trace=true}. Actual errors and failure diagnostics should still be
 * written directly to {@link System#err} so they remain visible in normal runs.
 */
public final class DebugLogger {

    private static final boolean TRACE = Boolean.getBoolean("myredis.trace");

    private DebugLogger() {
        // Utility class
    }

    /**
     * Returns whether debug trace logging is enabled for this JVM process.
     */
    public static boolean isEnabled() {
        return TRACE;
    }

    /**
     * Prints a component-prefixed trace message to standard output when {@code myredis.trace=true}.
     *
     * @param component short uppercase subsystem label (e.g., {@code SERVER}, {@code PARSER})
     * @param message   trace message to log
     */
    public static void log(String component, String message) {
        if (TRACE) {
            System.out.println("[" + component + "] " + message);
        }
    }
}