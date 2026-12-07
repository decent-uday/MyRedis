package org.udaykiran.myredis.config;

import org.udaykiran.myredis.persistence.AofManager;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;

/**
 * Immutable server configuration for MyRedis.
 *
 * <p>Reads server and persistence settings from JVM system properties:
 * <ul>
 *   <li>{@code myredis.port} — TCP listening port (default: {@value #DEFAULT_PORT}, range: {@value #MIN_PORT}..{@value #MAX_PORT})</li>
 *   <li>{@code myredis.aof.enabled} — enables or disables AOF persistence (default: {@value #DEFAULT_AOF_ENABLED})</li>
 *   <li>{@code myredis.aof.path} — path to the append-only file (default: {@code appendonly.aof})</li>
 *   <li>{@code myredis.aof.sync} — AOF flush/fsync policy ({@code OS_FLUSH} or {@code FSYNC_EVERY_WRITE}, default: {@code OS_FLUSH})</li>
 * </ul>
 */
public final class RedisConfig {

    public static final String PORT_PROPERTY = "myredis.port";
    public static final String AOF_ENABLED_PROPERTY = "myredis.aof.enabled";
    public static final String AOF_PATH_PROPERTY = "myredis.aof.path";
    public static final String AOF_SYNC_PROPERTY = "myredis.aof.sync";

    public static final int DEFAULT_PORT = 6379;
    public static final int MIN_PORT = 1;
    public static final int MAX_PORT = 65535;
    public static final boolean DEFAULT_AOF_ENABLED = true;
    public static final Path DEFAULT_AOF_PATH = Path.of("appendonly.aof");
    public static final AofManager.SyncPolicy DEFAULT_AOF_SYNC_POLICY = AofManager.SyncPolicy.OS_FLUSH;

    private final int port;
    private final boolean aofEnabled;
    private final Path aofPath;
    private final AofManager.SyncPolicy aofSyncPolicy;

    /**
     * Creates a configuration using all default settings (port {@value #DEFAULT_PORT},
     * AOF enabled at {@code appendonly.aof} with {@link AofManager.SyncPolicy#OS_FLUSH}).
     */
    public RedisConfig() {
        this(DEFAULT_PORT);
    }

    /**
     * Creates an immutable configuration with an explicit TCP port and default AOF settings.
     *
     * @param port listening TCP port in the range {@value #MIN_PORT}..{@value #MAX_PORT}
     * @throws IllegalArgumentException if {@code port} is outside {@value #MIN_PORT}..{@value #MAX_PORT}
     */
    public RedisConfig(int port) {
        this(port, DEFAULT_AOF_ENABLED, DEFAULT_AOF_PATH, DEFAULT_AOF_SYNC_POLICY);
    }

    /**
     * Creates an immutable configuration with explicit port and AOF persistence settings.
     *
     * @param port          listening TCP port in the range {@value #MIN_PORT}..{@value #MAX_PORT}
     * @param aofEnabled    whether AOF persistence is enabled
     * @param aofPath       non-null, non-blank path to the AOF file
     * @param aofSyncPolicy non-null AOF sync policy
     * @throws IllegalArgumentException if {@code port} is out of range or {@code aofPath} is blank
     * @throws NullPointerException     if {@code aofPath} or {@code aofSyncPolicy} is {@code null}
     */
    public RedisConfig(
            int port,
            boolean aofEnabled,
            Path aofPath,
            AofManager.SyncPolicy aofSyncPolicy
    ) {
        if (port < MIN_PORT || port > MAX_PORT) {
            throw new IllegalArgumentException(
                    "Port must be between " + MIN_PORT + " and " + MAX_PORT + ", got: " + port
            );
        }
        Objects.requireNonNull(aofPath, "aofPath must not be null");
        if (aofPath.toString().isBlank()) {
            throw new IllegalArgumentException("AOF path must not be blank");
        }
        Objects.requireNonNull(aofSyncPolicy, "aofSyncPolicy must not be null");

        this.port = port;
        this.aofEnabled = aofEnabled;
        this.aofPath = aofPath;
        this.aofSyncPolicy = aofSyncPolicy;
    }

    /**
     * Loads configuration from the current JVM system properties.
     *
     * @return validated {@link RedisConfig} instance
     * @throws IllegalArgumentException if any configured property has an invalid value
     */
    public static RedisConfig fromSystemProperties() {
        return fromPropertyValues(
                System.getProperty(PORT_PROPERTY),
                System.getProperty(AOF_ENABLED_PROPERTY),
                System.getProperty(AOF_PATH_PROPERTY),
                System.getProperty(AOF_SYNC_PROPERTY)
        );
    }

    /**
     * Loads configuration from a supplied {@link Properties} instance without touching
     * global JVM state.
     *
     * @param properties property source to inspect
     * @return validated {@link RedisConfig} instance
     * @throws IllegalArgumentException if any configured property has an invalid value
     */
    public static RedisConfig fromProperties(Properties properties) {
        Objects.requireNonNull(properties, "properties must not be null");
        return fromPropertyValues(
                properties.getProperty(PORT_PROPERTY),
                properties.getProperty(AOF_ENABLED_PROPERTY),
                properties.getProperty(AOF_PATH_PROPERTY),
                properties.getProperty(AOF_SYNC_PROPERTY)
        );
    }

    /**
     * Parses and validates a raw {@code myredis.port} property string using default AOF settings.
     *
     * @param rawPort raw property value, or {@code null} when absent
     * @return validated {@link RedisConfig} instance defaulting to {@value #DEFAULT_PORT} when {@code rawPort} is {@code null}
     * @throws IllegalArgumentException if {@code rawPort} is not a valid integer or is outside {@value #MIN_PORT}..{@value #MAX_PORT}
     */
    public static RedisConfig fromPortProperty(String rawPort) {
        return fromPropertyValues(rawPort, null, null, null);
    }

    private static RedisConfig fromPropertyValues(
            String rawPort,
            String rawAofEnabled,
            String rawAofPath,
            String rawAofSync
    ) {
        int parsedPort = parsePort(rawPort);
        boolean parsedAofEnabled = parseAofEnabled(rawAofEnabled);
        Path parsedAofPath = parseAofPath(rawAofPath);
        AofManager.SyncPolicy parsedAofSync = parseAofSyncPolicy(rawAofSync);

        return new RedisConfig(parsedPort, parsedAofEnabled, parsedAofPath, parsedAofSync);
    }

    private static int parsePort(String rawPort) {
        if (rawPort == null) {
            return DEFAULT_PORT;
        }

        String trimmed = rawPort.trim();
        try {
            return Integer.parseInt(trimmed);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid port value for '" + PORT_PROPERTY + "': '" + rawPort + "'",
                    e
            );
        }
    }

    private static boolean parseAofEnabled(String rawAofEnabled) {
        if (rawAofEnabled == null) {
            return DEFAULT_AOF_ENABLED;
        }

        String normalized = rawAofEnabled.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(normalized)) {
            return true;
        }
        if ("false".equals(normalized)) {
            return false;
        }

        throw new IllegalArgumentException(
                "Invalid boolean value for '" + AOF_ENABLED_PROPERTY + "': '" + rawAofEnabled + "' (expected true or false)"
        );
    }

    private static Path parseAofPath(String rawAofPath) {
        if (rawAofPath == null) {
            return DEFAULT_AOF_PATH;
        }
        if (rawAofPath.isBlank()) {
            throw new IllegalArgumentException(
                    "Invalid path for '" + AOF_PATH_PROPERTY + "': path must not be blank"
            );
        }

        try {
            return Path.of(rawAofPath.trim());
        } catch (InvalidPathException e) {
            throw new IllegalArgumentException(
                    "Invalid path for '" + AOF_PATH_PROPERTY + "': '" + rawAofPath + "'",
                    e
            );
        }
    }

    private static AofManager.SyncPolicy parseAofSyncPolicy(String rawAofSync) {
        if (rawAofSync == null) {
            return DEFAULT_AOF_SYNC_POLICY;
        }

        String normalized = rawAofSync.trim().toUpperCase(Locale.ROOT);
        try {
            return AofManager.SyncPolicy.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Invalid sync policy for '" + AOF_SYNC_PROPERTY + "': '" + rawAofSync
                            + "' (expected OS_FLUSH or FSYNC_EVERY_WRITE)",
                    e
            );
        }
    }

    /**
     * Returns the configured TCP listening port.
     */
    public int port() {
        return port;
    }

    /**
     * Returns whether AOF persistence is enabled.
     */
    public boolean aofEnabled() {
        return aofEnabled;
    }

    /**
     * Returns the configured path to the AOF file.
     */
    public Path aofPath() {
        return aofPath;
    }

    /**
     * Returns the configured AOF flush/fsync policy.
     */
    public AofManager.SyncPolicy aofSyncPolicy() {
        return aofSyncPolicy;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof RedisConfig other)) {
            return false;
        }
        return this.port == other.port
                && this.aofEnabled == other.aofEnabled
                && Objects.equals(this.aofPath, other.aofPath)
                && this.aofSyncPolicy == other.aofSyncPolicy;
    }

    @Override
    public int hashCode() {
        return Objects.hash(port, aofEnabled, aofPath, aofSyncPolicy);
    }

    @Override
    public String toString() {
        return "RedisConfig{"
                + "port=" + port
                + ", aofEnabled=" + aofEnabled
                + ", aofPath=" + aofPath
                + ", aofSyncPolicy=" + aofSyncPolicy
                + '}';
    }
}