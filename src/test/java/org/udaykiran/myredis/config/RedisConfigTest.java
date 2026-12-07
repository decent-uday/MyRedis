package org.udaykiran.myredis.config;

import org.junit.jupiter.api.Test;
import org.udaykiran.myredis.persistence.AofManager;

import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link RedisConfig}.
 *
 * <p>Tests pass ports or isolated {@link Properties} instances directly so global
 * JVM system properties are never mutated across parallel test runs.
 */
class RedisConfigTest {

    @Test
    void defaultPort_whenAbsentOrDefaultConstructor_returns6379() {
        RedisConfig defaultInstance = new RedisConfig();
        RedisConfig fromNullProperty = RedisConfig.fromPortProperty(null);
        RedisConfig fromEmptyProperties = RedisConfig.fromProperties(new Properties());

        assertEquals(6379, defaultInstance.port());
        assertEquals(6379, fromNullProperty.port());
        assertEquals(6379, fromEmptyProperties.port());
        assertEquals(defaultInstance, fromNullProperty);
    }

    @Test
    void customValidPort_acceptsBoundaryAndCustomPorts() {
        assertEquals(1, new RedisConfig(1).port());
        assertEquals(6380, new RedisConfig(6380).port());
        assertEquals(65535, new RedisConfig(65535).port());

        Properties props = new Properties();
        props.setProperty(RedisConfig.PORT_PROPERTY, " 16379 ");
        assertEquals(16379, RedisConfig.fromProperties(props).port());
    }

    @Test
    void portZero_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new RedisConfig(0));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("0"));
    }

    @Test
    void negativePort_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new RedisConfig(-1));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("-6379"));
    }

    @Test
    void portAboveMax_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new RedisConfig(65536));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("65536"));
    }

    @Test
    void invalidNonNumericInput_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("abc"));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty(""));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("   "));
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromPortProperty("999999999999999"));

        Properties invalidProps = new Properties();
        invalidProps.setProperty(RedisConfig.PORT_PROPERTY, "not-a-port");
        assertThrows(IllegalArgumentException.class, () -> RedisConfig.fromProperties(invalidProps));
    }

    @Test
    void defaultAofConfiguration_whenAbsent_usesExpectedDefaults() {
        RedisConfig defaultConfig = new RedisConfig();
        RedisConfig fromEmptyProps = RedisConfig.fromProperties(new Properties());

        assertTrue(defaultConfig.aofEnabled());
        assertEquals(Path.of("appendonly.aof"), defaultConfig.aofPath());
        assertEquals(AofManager.SyncPolicy.OS_FLUSH, defaultConfig.aofSyncPolicy());

        assertTrue(fromEmptyProps.aofEnabled());
        assertEquals(Path.of("appendonly.aof"), fromEmptyProps.aofPath());
        assertEquals(AofManager.SyncPolicy.OS_FLUSH, fromEmptyProps.aofSyncPolicy());
        assertEquals(defaultConfig, fromEmptyProps);
    }

    @Test
    void customAofConfigurationFromProperties_parsesAllSettings() {
        Properties props = new Properties();
        props.setProperty(RedisConfig.PORT_PROPERTY, "6380");
        props.setProperty(RedisConfig.AOF_ENABLED_PROPERTY, " false ");
        props.setProperty(RedisConfig.AOF_PATH_PROPERTY, " data/custom-redis.aof ");
        props.setProperty(RedisConfig.AOF_SYNC_PROPERTY, " fsync_every_write ");

        RedisConfig config = RedisConfig.fromProperties(props);

        assertEquals(6380, config.port());
        assertFalse(config.aofEnabled());
        assertEquals(Path.of("data/custom-redis.aof"), config.aofPath());
        assertEquals(AofManager.SyncPolicy.FSYNC_EVERY_WRITE, config.aofSyncPolicy());

        Properties caseInsensitiveEnabled = new Properties();
        caseInsensitiveEnabled.setProperty(RedisConfig.AOF_ENABLED_PROPERTY, "TRUE");
        caseInsensitiveEnabled.setProperty(RedisConfig.AOF_SYNC_PROPERTY, "OS_FLUSH");
        RedisConfig enabledConfig = RedisConfig.fromProperties(caseInsensitiveEnabled);

        assertTrue(enabledConfig.aofEnabled());
        assertEquals(AofManager.SyncPolicy.OS_FLUSH, enabledConfig.aofSyncPolicy());
    }

    @Test
    void explicitConstructor_validatesNullAndBlankArguments() {
        assertThrows(
                NullPointerException.class,
                () -> new RedisConfig(6379, true, null, AofManager.SyncPolicy.OS_FLUSH)
        );
        assertThrows(
                NullPointerException.class,
                () -> new RedisConfig(6379, true, Path.of("appendonly.aof"), null)
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> new RedisConfig(6379, true, Path.of("   "), AofManager.SyncPolicy.OS_FLUSH)
        );
    }

    @Test
    void invalidAofEnabledProperty_throwsIllegalArgumentException() {
        for (String invalidBoolean : new String[]{"yes", "no", "1", "0", "", "   "}) {
            Properties props = new Properties();
            props.setProperty(RedisConfig.AOF_ENABLED_PROPERTY, invalidBoolean);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> RedisConfig.fromProperties(props),
                    "Expected rejection for myredis.aof.enabled='" + invalidBoolean + "'"
            );
        }
    }

    @Test
    void invalidAofPathProperty_throwsIllegalArgumentException() {
        for (String invalidPath : new String[]{"", "   "}) {
            Properties props = new Properties();
            props.setProperty(RedisConfig.AOF_PATH_PROPERTY, invalidPath);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> RedisConfig.fromProperties(props),
                    "Expected rejection for myredis.aof.path='" + invalidPath + "'"
            );
        }
    }

    @Test
    void invalidAofSyncProperty_throwsIllegalArgumentException() {
        for (String invalidSync : new String[]{"ALWAYS", "NONE", "", "   "}) {
            Properties props = new Properties();
            props.setProperty(RedisConfig.AOF_SYNC_PROPERTY, invalidSync);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> RedisConfig.fromProperties(props),
                    "Expected rejection for myredis.aof.sync='" + invalidSync + "'"
            );
        }
    }

    @Test
    void valueEqualityAndToString_reflectAllConfigurationFields() {
        RedisConfig configA = new RedisConfig(6380, true, Path.of("a.aof"), AofManager.SyncPolicy.OS_FLUSH);
        RedisConfig configB = new RedisConfig(6380, true, Path.of("a.aof"), AofManager.SyncPolicy.OS_FLUSH);
        RedisConfig differentSync = new RedisConfig(6380, true, Path.of("a.aof"), AofManager.SyncPolicy.FSYNC_EVERY_WRITE);
        RedisConfig differentEnabled = new RedisConfig(6380, false, Path.of("a.aof"), AofManager.SyncPolicy.OS_FLUSH);

        assertEquals(configA, configB);
        assertEquals(configA.hashCode(), configB.hashCode());
        assertNotEquals(configA, differentSync);
        assertNotEquals(configA, differentEnabled);

        String description = configA.toString();
        assertTrue(description.contains("6380"));
        assertTrue(description.contains("true"));
        assertTrue(description.contains("a.aof"));
        assertTrue(description.contains("OS_FLUSH"));
    }
}