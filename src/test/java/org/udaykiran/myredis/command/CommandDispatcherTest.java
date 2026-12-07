package org.udaykiran.myredis.command;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.udaykiran.myredis.persistence.AofManager;
import org.udaykiran.myredis.protocol.RespEncoder;
import org.udaykiran.myredis.storage.InMemoryStorage;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CommandDispatcherTest {

    @TempDir
    Path tempDir;

    private InMemoryStorage storage;
    private CommandDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        storage = new InMemoryStorage();
        dispatcher = new CommandDispatcher(new RespEncoder(), storage);
    }

    @Test
    void testPingWithoutArguments_returnsPongSimpleString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("PING"), out);

        assertEquals("+PONG\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPing_isCaseInsensitive() throws IOException {
        ByteArrayOutputStream lowerOut = new ByteArrayOutputStream();
        ByteArrayOutputStream mixedOut = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("ping"), lowerOut);
        dispatcher.dispatch(cmd("PiNg"), mixedOut);

        assertEquals("+PONG\r\n", lowerOut.toString(StandardCharsets.UTF_8));
        assertEquals("+PONG\r\n", mixedOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPingWithArgument_echoesBulkString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("PING", "hello"), out);

        assertEquals("$5\r\nhello\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPingWithMultibyteUtf8Argument_preservesBytesAndByteLength() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String message = "ఉదయ్ 🚀";
        byte[] expectedBytes = message.getBytes(StandardCharsets.UTF_8);

        dispatcher.dispatch(cmd("ping", message), out);

        assertEquals("$" + expectedBytes.length + "\r\n" + message + "\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPingWithEmptyArgument_returnsEmptyBulkString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("PING", ""), out);

        assertEquals("$0\r\n\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPingWithTooManyArguments_returnsRespError() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("PING", "arg1", "arg2"), out);

        String response = out.toString(StandardCharsets.UTF_8);
        assertTrue(response.startsWith("-ERR "));
        assertTrue(response.endsWith("\r\n"));
    }

    @Test
    void testSetAndGet_storesAndRetrievesValue() throws IOException {
        ByteArrayOutputStream setOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("SET", "developer", "Uday"), setOut);
        assertEquals("+OK\r\n", setOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream getOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("get", "developer"), getOut);
        assertEquals("$4\r\nUday\r\n", getOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testGetMissingKey_returnsNullBulkString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(cmd("GET", "unknown"), out);

        assertEquals("$-1\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testDelSingleKey_returnsOneWhenDeletedAndZeroWhenMissing() throws IOException {
        storage.set(utf8("name"), utf8("Uday"));

        ByteArrayOutputStream firstDel = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DEL", "name"), firstDel);
        assertEquals(":1\r\n", firstDel.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream secondDel = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("del", "name"), secondDel);
        assertEquals(":0\r\n", secondDel.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testDelMultipleKeys_returnsDeletedCount() throws IOException {
        storage.set(utf8("user:1"), utf8("Uday"));
        storage.set(utf8("user:2"), utf8("Kiran"));
        storage.set(utf8("user:3"), utf8("Rahul"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DEL", "user:1", "user:2"), out);

        assertEquals(":2\r\n", out.toString(StandardCharsets.UTF_8));
        assertEquals(1, storage.size());
        assertTrue(storage.exists(utf8("user:3")));
    }

    @Test
    void testDelExistingAndMissingKeys_returnsOnlyDeletedCount() throws IOException {
        storage.set(utf8("user:1"), utf8("Uday"));
        storage.set(utf8("user:2"), utf8("Kiran"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DEL", "user:1", "user:2", "user:4"), out);

        assertEquals(":2\r\n", out.toString(StandardCharsets.UTF_8));
        assertEquals(0, storage.size());
    }

    @Test
    void testDelDuplicateKey_countsOnlyOnce() throws IOException {
        storage.set(utf8("user:1"), utf8("Uday"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DEL", "user:1", "user:1"), out);

        assertEquals(":1\r\n", out.toString(StandardCharsets.UTF_8));
        assertEquals(0, storage.size());
    }

    @Test
    void testExistsExistingKey_returnsOne() throws IOException {
        storage.set(utf8("user:1"), utf8("Uday"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXISTS", "user:1"), out);

        assertEquals(":1\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testExistsMissingKey_returnsZero() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("exists", "user:2"), out);

        assertEquals(":0\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testExistsMultipleKeys_returnsCountOfExistingKeys() throws IOException {
        storage.set(utf8("user:1"), utf8("Uday"));
        storage.set(utf8("user:2"), utf8("Kiran"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXISTS", "user:1", "user:2", "user:3"), out);

        assertEquals(":2\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testExistsWithoutKeys_returnsRespError() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXISTS"), out);

        String response = out.toString(StandardCharsets.UTF_8);
        assertTrue(response.startsWith("-ERR "));
        assertTrue(response.endsWith("\r\n"));
    }

    @Test
    void testDbSizeEmptyDatabase_returnsZero() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DBSIZE"), out);

        assertEquals(":0\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testDbSizeWithThreeKeys_returnsThree() throws IOException {
        storage.set(utf8("name"), utf8("Uday"));
        storage.set(utf8("city"), utf8("Hyderabad"));
        storage.set(utf8("role"), utf8("Backend Developer"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("dbsize"), out);

        assertEquals(":3\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testDbSizeWithArguments_returnsRespError() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DBSIZE", "extra"), out);

        String response = out.toString(StandardCharsets.UTF_8);
        assertTrue(response.startsWith("-ERR "));
        assertTrue(response.endsWith("\r\n"));
    }

    @Test
    void testIncrAndDecrMissingCounters_initializeAndReturnUpdatedIntegers() throws IOException {
        ByteArrayOutputStream incrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("INCR", "newCounter"), incrOut);
        assertEquals(":1\r\n", incrOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream decrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DECR", "anotherCounter"), decrOut);
        assertEquals(":-1\r\n", decrOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testIncrAndDecrExistingCounter_updatesAndReturnsIntegerResponses() throws IOException {
        storage.set(utf8("page_views"), utf8("100"));

        ByteArrayOutputStream incrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("incr", "page_views"), incrOut);
        assertEquals(":101\r\n", incrOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream decrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("decr", "page_views"), decrOut);
        assertEquals(":100\r\n", decrOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream getOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("GET", "page_views"), getOut);
        assertEquals("$3\r\n100\r\n", getOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testIncrAndDecrInvalidNumericValue_returnsRespErrorAndPreservesValue() throws IOException {
        storage.set(utf8("counter"), utf8("hello"));

        ByteArrayOutputStream incrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("INCR", "counter"), incrOut);
        assertEquals("-ERR value is not an integer or out of range\r\n", incrOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream decrOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DECR", "counter"), decrOut);
        assertEquals("-ERR value is not an integer or out of range\r\n", decrOut.toString(StandardCharsets.UTF_8));

        assertEquals("hello", new String(storage.get(utf8("counter")), StandardCharsets.UTF_8));
    }

    @Test
    void testIncrAndDecrOverflow_returnsRespErrorAndPreservesValue() throws IOException {
        String maxStr = Long.toString(Long.MAX_VALUE);
        storage.set(utf8("maxKey"), utf8(maxStr));

        ByteArrayOutputStream maxOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("INCR", "maxKey"), maxOut);
        assertEquals("-ERR value is not an integer or out of range\r\n", maxOut.toString(StandardCharsets.UTF_8));
        assertEquals(maxStr, new String(storage.get(utf8("maxKey")), StandardCharsets.US_ASCII));

        String minStr = Long.toString(Long.MIN_VALUE);
        storage.set(utf8("minKey"), utf8(minStr));

        ByteArrayOutputStream minOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DECR", "minKey"), minOut);
        assertEquals("-ERR value is not an integer or out of range\r\n", minOut.toString(StandardCharsets.UTF_8));
        assertEquals(minStr, new String(storage.get(utf8("minKey")), StandardCharsets.US_ASCII));
    }

    @Test
    void testIncrAndDecrWrongArgCounts_returnRespErrors() throws IOException {
        ByteArrayOutputStream incrZero = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("INCR"), incrZero);
        assertTrue(incrZero.toString(StandardCharsets.UTF_8).startsWith("-ERR "));

        ByteArrayOutputStream incrTwo = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("INCR", "a", "b"), incrTwo);
        assertTrue(incrTwo.toString(StandardCharsets.UTF_8).startsWith("-ERR "));

        ByteArrayOutputStream decrZero = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DECR"), decrZero);
        assertTrue(decrZero.toString(StandardCharsets.UTF_8).startsWith("-ERR "));

        ByteArrayOutputStream decrTwo = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DECR", "a", "b"), decrTwo);
        assertTrue(decrTwo.toString(StandardCharsets.UTF_8).startsWith("-ERR "));
    }

    @Test
    void testSetGetDelWrongArgCounts_returnRespErrors() throws IOException {
        ByteArrayOutputStream setErr = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("SET", "onlyKey"), setErr);
        assertTrue(setErr.toString(StandardCharsets.UTF_8).startsWith("-ERR "));

        ByteArrayOutputStream getErr = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("GET"), getErr);
        assertTrue(getErr.toString(StandardCharsets.UTF_8).startsWith("-ERR "));

        ByteArrayOutputStream delErr = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("DEL"), delErr);
        assertTrue(delErr.toString(StandardCharsets.UTF_8).startsWith("-ERR "));
    }

    @Test
    void testEmptyCommandList_returnsRespError() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        dispatcher.dispatch(List.of(), out);

        assertEquals("-ERR empty command\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testUnknownCommandWithNonAsciiBytes_sanitizesNonPrintableCharacters() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] nonAsciiCommand = new byte[]{'B', 'A', 'D', (byte) 0xFF, 0x00, 'X'};

        dispatcher.dispatch(List.of(nonAsciiCommand), out);

        assertEquals("-ERR unknown command 'BAD??X'\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testUnknownCommandExceeding64Chars_truncatesCommandNameInError() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String longCommand = "A".repeat(100);

        dispatcher.dispatch(cmd(longCommand), out);

        assertEquals("-ERR unknown command '" + "A".repeat(64) + "'\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testExpireAndTtl_setsExpirationInSecondsAndReturnsRemainingTime() throws IOException {
        storage.set(utf8("session"), utf8("Uday"));

        ByteArrayOutputStream expireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "session", "10"), expireOut);
        assertEquals(":1\r\n", expireOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream ttlOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "session"), ttlOut);
        long remainingSeconds = parseRespInteger(ttlOut.toString(StandardCharsets.UTF_8));
        assertTrue(remainingSeconds >= 1L && remainingSeconds <= 10L, "Expected TTL in [1, 10], got " + remainingSeconds);

        ByteArrayOutputStream missingExpireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "missingKey", "10"), missingExpireOut);
        assertEquals(":0\r\n", missingExpireOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPexpireAndPttl_setsExpirationInMillisecondsAndReturnsRemainingTime() throws IOException {
        storage.set(utf8("token"), utf8("abc"));

        ByteArrayOutputStream pexpireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "token", "500"), pexpireOut);
        assertEquals(":1\r\n", pexpireOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pttlOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL", "token"), pttlOut);
        long remainingMillis = parseRespInteger(pttlOut.toString(StandardCharsets.UTF_8));
        assertTrue(remainingMillis > 0L && remainingMillis <= 500L, "Expected PTTL in (0, 500], got " + remainingMillis);

        ByteArrayOutputStream missingPexpireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "missingToken", "500"), missingPexpireOut);
        assertEquals(":0\r\n", missingPexpireOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testTtlAndPttl_persistentMissingAndExpiredKeys() throws IOException, InterruptedException {
        storage.set(utf8("persistent"), utf8("value"));

        ByteArrayOutputStream persistentTtl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "persistent"), persistentTtl);
        assertEquals(":-1\r\n", persistentTtl.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream persistentPttl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL", "persistent"), persistentPttl);
        assertEquals(":-1\r\n", persistentPttl.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream missingTtl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "unknown"), missingTtl);
        assertEquals(":-2\r\n", missingTtl.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream missingPttl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL", "unknown"), missingPttl);
        assertEquals(":-2\r\n", missingPttl.toString(StandardCharsets.UTF_8));

        storage.set(utf8("ephemeral"), utf8("temp"));
        dispatcher.dispatch(cmd("PEXPIRE", "ephemeral", "80"), new ByteArrayOutputStream());
        Thread.sleep(150);

        ByteArrayOutputStream expiredTtl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "ephemeral"), expiredTtl);
        assertEquals(":-2\r\n", expiredTtl.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream expiredPttl = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL", "ephemeral"), expiredPttl);
        assertEquals(":-2\r\n", expiredPttl.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testPersist_removesExpirationAndReturnsOneOrZero() throws IOException {
        storage.set(utf8("session"), utf8("Uday"));
        dispatcher.dispatch(cmd("EXPIRE", "session", "10"), new ByteArrayOutputStream());

        ByteArrayOutputStream persistOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PERSIST", "session"), persistOut);
        assertEquals(":1\r\n", persistOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream ttlOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "session"), ttlOut);
        assertEquals(":-1\r\n", ttlOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream secondPersistOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PERSIST", "session"), secondPersistOut);
        assertEquals(":0\r\n", secondPersistOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream missingPersistOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PERSIST", "missing"), missingPersistOut);
        assertEquals(":0\r\n", missingPersistOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testTtlCommands_areCaseInsensitiveAndNonPositiveExpireDeletesKey() throws IOException {
        storage.set(utf8("caseKey"), utf8("val"));

        ByteArrayOutputStream pexpireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("pExPiRe", "caseKey", "5000"), pexpireOut);
        assertEquals(":1\r\n", pexpireOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pttlOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("pTtL", "caseKey"), pttlOut);
        assertTrue(parseRespInteger(pttlOut.toString(StandardCharsets.UTF_8)) > 0L);

        ByteArrayOutputStream ttlOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("tTl", "caseKey"), ttlOut);
        assertTrue(parseRespInteger(ttlOut.toString(StandardCharsets.UTF_8)) >= 0L);

        ByteArrayOutputStream persistOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("pErSiSt", "caseKey"), persistOut);
        assertEquals(":1\r\n", persistOut.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream zeroExpireOut = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("eXpIrE", "caseKey", "0"), zeroExpireOut);
        assertEquals(":1\r\n", zeroExpireOut.toString(StandardCharsets.UTF_8));
        assertFalse(storage.exists(utf8("caseKey")));
    }

    @Test
    void testExpireAndPexpire_invalidIntegerOrOverflow_returnsRespErrorAndPreservesKey() throws IOException {
        storage.set(utf8("key"), utf8("value"));

        ByteArrayOutputStream invalidExpire = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "key", "notAnInt"), invalidExpire);
        assertEquals("-ERR value is not an integer or out of range\r\n", invalidExpire.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream invalidPexpire = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "key", "12.34"), invalidPexpire);
        assertEquals("-ERR value is not an integer or out of range\r\n", invalidPexpire.toString(StandardCharsets.UTF_8));

        String maxLong = Long.toString(Long.MAX_VALUE);

        ByteArrayOutputStream overflowExpire = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "key", maxLong), overflowExpire);
        assertEquals("-ERR value is not an integer or out of range\r\n", overflowExpire.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream overflowPexpire = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "key", maxLong), overflowPexpire);
        assertEquals("-ERR value is not an integer or out of range\r\n", overflowPexpire.toString(StandardCharsets.UTF_8));

        assertTrue(storage.exists(utf8("key")));
        assertEquals(-1L, storage.ttlMillis(utf8("key")));
    }

    @Test
    void testTtlCommandsWrongArgCounts_returnRespErrors() throws IOException {
        ByteArrayOutputStream expireFew = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "key"), expireFew);
        assertEquals("-ERR wrong number of arguments for 'expire' command\r\n", expireFew.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream expireMany = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("EXPIRE", "key", "10", "extra"), expireMany);
        assertEquals("-ERR wrong number of arguments for 'expire' command\r\n", expireMany.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pexpireFew = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "key"), pexpireFew);
        assertEquals("-ERR wrong number of arguments for 'pexpire' command\r\n", pexpireFew.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pexpireMany = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PEXPIRE", "key", "100", "extra"), pexpireMany);
        assertEquals("-ERR wrong number of arguments for 'pexpire' command\r\n", pexpireMany.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream ttlFew = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL"), ttlFew);
        assertEquals("-ERR wrong number of arguments for 'ttl' command\r\n", ttlFew.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream ttlMany = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("TTL", "key", "extra"), ttlMany);
        assertEquals("-ERR wrong number of arguments for 'ttl' command\r\n", ttlMany.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pttlFew = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL"), pttlFew);
        assertEquals("-ERR wrong number of arguments for 'pttl' command\r\n", pttlFew.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream pttlMany = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PTTL", "key", "extra"), pttlMany);
        assertEquals("-ERR wrong number of arguments for 'pttl' command\r\n", pttlMany.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream persistFew = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PERSIST"), persistFew);
        assertEquals("-ERR wrong number of arguments for 'persist' command\r\n", persistFew.toString(StandardCharsets.UTF_8));

        ByteArrayOutputStream persistMany = new ByteArrayOutputStream();
        dispatcher.dispatch(cmd("PERSIST", "key", "extra"), persistMany);
        assertEquals("-ERR wrong number of arguments for 'persist' command\r\n", persistMany.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testSetWithAofDisabled_storesValueAndReturnsOk() throws IOException {
        CommandDispatcher noAofDispatcher = new CommandDispatcher(new RespEncoder(), storage);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        noAofDispatcher.dispatch(cmd("SET", "name", "uday"), out);

        assertEquals("+OK\r\n", out.toString(StandardCharsets.UTF_8));
        assertEquals("uday", new String(storage.get(utf8("name")), StandardCharsets.UTF_8));
    }

    @Test
    void testSetWithAofEnabled_replaysIntoFreshStorage() throws IOException {
        Path aofPath = tempDir.resolve("set-test.aof");
        try (AofManager aofManager = new AofManager(aofPath)) {
            CommandDispatcher aofDispatcher = new CommandDispatcher(new RespEncoder(), storage, aofManager);
            ByteArrayOutputStream out = new ByteArrayOutputStream();

            aofDispatcher.dispatch(cmd("SET", "name", "uday"), out);

            assertEquals("+OK\r\n", out.toString(StandardCharsets.UTF_8));
            assertEquals("uday", new String(storage.get(utf8("name")), StandardCharsets.UTF_8));
        }

        InMemoryStorage recoveredStorage = new InMemoryStorage();
        CommandDispatcher replayDispatcher = new CommandDispatcher(new RespEncoder(), recoveredStorage);
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(replayedCommand ->
                    replayDispatcher.dispatch(replayedCommand, new ByteArrayOutputStream())
            );
            assertEquals(1L, count);
        }

        byte[] recoveredValue = recoveredStorage.get(utf8("name"));
        assertNotNull(recoveredValue, "Recovered storage should contain key 'name'");
        assertEquals("uday", new String(recoveredValue, StandardCharsets.UTF_8));
    }

    @Test
    void testSetWithWrongArgCountAndAofEnabled_returnsErrorWithoutAppendingToAof() throws IOException {
        Path aofPath = tempDir.resolve("set-invalid-arg.aof");
        try (AofManager aofManager = new AofManager(aofPath)) {
            CommandDispatcher aofDispatcher = new CommandDispatcher(new RespEncoder(), storage, aofManager);
            ByteArrayOutputStream out = new ByteArrayOutputStream();

            aofDispatcher.dispatch(cmd("SET", "onlyKey"), out);

            assertTrue(out.toString(StandardCharsets.UTF_8).startsWith("-ERR "));
        }

        try (AofManager reader = new AofManager(aofPath)) {
            assertEquals(0L, reader.replay(args -> {}));
        }
    }

    @Test
    void testDelWithAofEnabled_replaysDeletionsIntoFreshStorage() throws IOException {
        Path aofPath = tempDir.resolve("del-test.aof");
        try (AofManager aofManager = new AofManager(aofPath)) {
            CommandDispatcher aofDispatcher = new CommandDispatcher(new RespEncoder(), storage, aofManager);

            aofDispatcher.dispatch(cmd("SET", "key1", "val1"), new ByteArrayOutputStream());
            aofDispatcher.dispatch(cmd("SET", "key2", "val2"), new ByteArrayOutputStream());
            aofDispatcher.dispatch(cmd("SET", "key3", "val3"), new ByteArrayOutputStream());

            ByteArrayOutputStream delOut = new ByteArrayOutputStream();
            aofDispatcher.dispatch(cmd("DEL", "key1", "key2"), delOut);

            assertEquals(":2\r\n", delOut.toString(StandardCharsets.UTF_8));
            assertFalse(storage.exists(utf8("key1")));
            assertFalse(storage.exists(utf8("key2")));
            assertTrue(storage.exists(utf8("key3")));
        }

        InMemoryStorage recoveredStorage = new InMemoryStorage();
        CommandDispatcher replayDispatcher = new CommandDispatcher(new RespEncoder(), recoveredStorage);
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(replayedCommand ->
                    replayDispatcher.dispatch(replayedCommand, new ByteArrayOutputStream())
            );
            assertEquals(4L, count);
        }

        assertFalse(recoveredStorage.exists(utf8("key1")), "Deleted key1 should remain absent after replay");
        assertFalse(recoveredStorage.exists(utf8("key2")), "Deleted key2 should remain absent after replay");
        assertEquals("val3", new String(recoveredStorage.get(utf8("key3")), StandardCharsets.UTF_8));
    }

    @Test
    void testDelMissingKeyWithAofEnabled_replaysCleanlyIntoFreshStorage() throws IOException {
        Path aofPath = tempDir.resolve("del-missing-test.aof");
        try (AofManager aofManager = new AofManager(aofPath)) {
            CommandDispatcher aofDispatcher = new CommandDispatcher(new RespEncoder(), storage, aofManager);

            aofDispatcher.dispatch(cmd("SET", "existing", "value"), new ByteArrayOutputStream());

            ByteArrayOutputStream delMissingOut = new ByteArrayOutputStream();
            aofDispatcher.dispatch(cmd("DEL", "nonExistentKey"), delMissingOut);
            assertEquals(":0\r\n", delMissingOut.toString(StandardCharsets.UTF_8));
        }

        InMemoryStorage recoveredStorage = new InMemoryStorage();
        CommandDispatcher replayDispatcher = new CommandDispatcher(new RespEncoder(), recoveredStorage);
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(replayedCommand ->
                    replayDispatcher.dispatch(replayedCommand, new ByteArrayOutputStream())
            );
            assertEquals(2L, count);
        }

        assertFalse(recoveredStorage.exists(utf8("nonExistentKey")));
        assertEquals("value", new String(recoveredStorage.get(utf8("existing")), StandardCharsets.UTF_8));
    }

    private static long parseRespInteger(String resp) {
        assertTrue(resp.startsWith(":") && resp.endsWith("\r\n"), "Expected RESP integer, got: " + resp);
        return Long.parseLong(resp.substring(1, resp.length() - 2));
    }

    private static List<byte[]> cmd(String... parts) {
        return Arrays.stream(parts)
                .map(CommandDispatcherTest::utf8)
                .toList();
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}