package org.udaykiran.myredis.persistence;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.udaykiran.myredis.protocol.RespProtocolException;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link AofManager}.
 */
class AofManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void replayOnNewOrEmptyAof_createsParentDirectoriesAndReturnsZero() throws IOException {
        Path nestedAof = tempDir.resolve("nested/dir/appendonly.aof");

        try (AofManager aof = new AofManager(nestedAof)) {
            assertTrue(Files.exists(nestedAof));
            List<List<byte[]>> replayed = new ArrayList<>();

            long count = aof.replay(replayed::add);

            assertEquals(0L, count);
            assertTrue(replayed.isEmpty());
        }
    }

    @Test
    void appendAndReplay_restoresCommandsInExactOrder() throws IOException {
        Path aofPath = tempDir.resolve("appendonly.aof");

        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "name", "Uday"));
            writer.append(cmd("INCR", "visits"));
            writer.append(cmd("DECR", "visits"));
            writer.append(cmd("PEXPIREAT", "name", "1893456000000"));
            writer.append(cmd("PERSIST", "name"));
            writer.append(cmd("DEL", "visits"));
        }

        List<List<String>> recovered = new ArrayList<>();
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(args -> recovered.add(toStrings(args)));
            assertEquals(6L, count);
        }

        assertEquals(
                List.of(
                        List.of("SET", "name", "Uday"),
                        List.of("INCR", "visits"),
                        List.of("DECR", "visits"),
                        List.of("PEXPIREAT", "name", "1893456000000"),
                        List.of("PERSIST", "name"),
                        List.of("DEL", "visits")
                ),
                recovered
        );
    }

    @Test
    void appendAndReplay_preservesBinarySafeKeysAndValues() throws IOException {
        Path aofPath = tempDir.resolve("binary.aof");
        byte[] binaryKey = new byte[]{0x00, 0x0D, 0x0A, (byte) 0xFF, 0x10, 'k'};
        byte[] binaryValue = new byte[]{(byte) 0xFE, 0x00, '\r', '\n', (byte) 0x80};
        byte[] utf8Key = "developer:ఉదయ్ 🚀".getBytes(StandardCharsets.UTF_8);
        byte[] utf8Value = "Hyderabad\r\nTelangana café".getBytes(StandardCharsets.UTF_8);

        try (AofManager writer = new AofManager(aofPath, AofManager.SyncPolicy.FSYNC_EVERY_WRITE)) {
            writer.append(List.of(ascii("SET"), binaryKey, binaryValue));
            writer.append(List.of(ascii("SET"), utf8Key, utf8Value));
        }

        List<List<byte[]>> replayed = new ArrayList<>();
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(replayed::add);
            assertEquals(2L, count);
        }

        assertArrayEquals(ascii("SET"), replayed.get(0).get(0));
        assertArrayEquals(binaryKey, replayed.get(0).get(1));
        assertArrayEquals(binaryValue, replayed.get(0).get(2));

        assertArrayEquals(ascii("SET"), replayed.get(1).get(0));
        assertArrayEquals(utf8Key, replayed.get(1).get(1));
        assertArrayEquals(utf8Value, replayed.get(1).get(2));
    }

    @Test
    void replayWithTruncatedTrailingRecord_recoversValidCommandsAndTruncatesTail() throws IOException {
        Path aofPath = tempDir.resolve("truncated-tail.aof");

        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "k1", "v1"));
            writer.append(cmd("SET", "k2", "v2"));
        }
        long validPrefixSize = Files.size(aofPath);

        // Simulate a crash mid-write on a 3rd command (missing bulk payload and trailing CRLF)
        byte[] incompleteRecord = "*3\r\n$3\r\nSET\r\n$2\r\nk3\r\n$5\r\npar".getBytes(StandardCharsets.UTF_8);
        Files.write(aofPath, incompleteRecord, StandardOpenOption.APPEND);
        assertTrue(Files.size(aofPath) > validPrefixSize);

        List<List<String>> firstRecovery = new ArrayList<>();
        try (AofManager recoveredManager = new AofManager(aofPath)) {
            long count = recoveredManager.replay(args -> firstRecovery.add(toStrings(args)));
            assertEquals(2L, count);
            assertEquals(validPrefixSize, Files.size(aofPath), "Incomplete tail should be truncated to valid boundary");

            // Appending new commands after recovery should succeed cleanly
            recoveredManager.append(cmd("SET", "k3", "complete"));
        }

        List<List<String>> secondRecovery = new ArrayList<>();
        try (AofManager secondReader = new AofManager(aofPath)) {
            long count = secondReader.replay(args -> secondRecovery.add(toStrings(args)));
            assertEquals(3L, count);
        }

        assertEquals(
                List.of(
                        List.of("SET", "k1", "v1"),
                        List.of("SET", "k2", "v2"),
                        List.of("SET", "k3", "complete")
                ),
                secondRecovery
        );
    }

    @Test
    void replayWithTruncatedHeaderLine_recoversValidPrefix() throws IOException {
        Path aofPath = tempDir.resolve("truncated-header.aof");

        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "only", "valid"));
        }

        // Simulate crash mid-line before CRLF
        Files.write(aofPath, "*3\r\n$3\r\nSET\r\n$4".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);

        List<List<String>> recovered = new ArrayList<>();
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(args -> recovered.add(toStrings(args)));
            assertEquals(1L, count);
        }

        assertEquals(List.of(List.of("SET", "only", "valid")), recovered);
    }

    @Test
    void replayWithMidFileCorruption_throwsIOException() throws IOException {
        Path aofPath = tempDir.resolve("corrupt-middle.aof");

        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "k1", "v1"));
        }
        // Inject invalid framing bytes followed by another complete record
        Files.write(aofPath, "CORRUPT_FRAME\r\n".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "k2", "v2"));
        }

        try (AofManager reader = new AofManager(aofPath)) {
            assertThrows(IOException.class, () -> reader.replay(cmd -> {}));
        }
    }

    @Test
    void replayWithTrailingProtocolCorruption_throwsRespProtocolExceptionInsteadOfTruncating() throws IOException {
        Path aofPath = tempDir.resolve("corrupt-tail.aof");

        try (AofManager writer = new AofManager(aofPath)) {
            writer.append(cmd("SET", "k1", "v1"));
        }
        // Append invalid RESP framing right at EOF (not an incomplete record)
        Files.write(aofPath, "INVALID_TRAILING_FRAME\r\n".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
        long sizeBeforeReplay = Files.size(aofPath);

        try (AofManager reader = new AofManager(aofPath)) {
            assertThrows(RespProtocolException.class, () -> reader.replay(cmd -> {}));
            assertEquals(sizeBeforeReplay, Files.size(aofPath), "Corrupt trailing record must not be truncated");
        }
    }

    @Test
    void appendFailsDuringWrite_entersFailedStateAndRejectsSubsequentOperations() throws IOException {
        Path aofPath = tempDir.resolve("write-failure.aof");
        IOException simulatedDiskError = new IOException("Simulated disk write failure mid-record");
        AtomicInteger flushCount = new AtomicInteger(0);
        AtomicInteger bytesWrittenSinceFirstFlush = new AtomicInteger(0);

        AofManager aof = new AofManager(
                aofPath,
                AofManager.SyncPolicy.OS_FLUSH,
                delegate -> new FilterOutputStream(delegate) {
                    @Override
                    public void write(int b) throws IOException {
                        if (flushCount.get() >= 1 && bytesWrittenSinceFirstFlush.incrementAndGet() > 8) {
                            out.flush();
                            throw simulatedDiskError;
                        }
                        out.write(b);
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        for (int i = 0; i < len; i++) {
                            write(b[off + i]);
                        }
                    }

                    @Override
                    public void flush() throws IOException {
                        out.flush();
                        flushCount.incrementAndGet();
                    }
                },
                channel -> channel.force(false)
        );

        // First append succeeds cleanly
        aof.append(cmd("SET", "k1", "v1"));
        assertFalse(aof.isFailed());
        assertNull(aof.failureCause());

        // Second append writes partial bytes and fails mid-record
        IOException thrownOnAppend = assertThrows(IOException.class, () -> aof.append(cmd("SET", "k2", "v2")));
        assertSame(simulatedDiskError, thrownOnAppend);
        assertTrue(aof.isFailed());
        assertSame(simulatedDiskError, aof.failureCause());

        long sizeAfterFailure = Files.size(aofPath);

        // Subsequent append must be rejected with the original cause without modifying the file
        IOException subsequentAppendErr = assertThrows(IOException.class, () -> aof.append(cmd("SET", "k3", "v3")));
        assertSame(simulatedDiskError, subsequentAppendErr.getCause());
        assertEquals(sizeAfterFailure, Files.size(aofPath));

        // Subsequent executeSerialized must also be rejected without running the mutation callback
        AtomicBoolean callbackInvoked = new AtomicBoolean(false);
        IOException serializedErr = assertThrows(
                IOException.class,
                () -> aof.executeSerialized(() -> {
                    callbackInvoked.set(true);
                    return "should-not-run";
                })
        );
        assertSame(simulatedDiskError, serializedErr.getCause());
        assertFalse(callbackInvoked.get());

        // Close after failure must still succeed and release the underlying FileChannel
        assertTrue(aof.isChannelOpen());
        aof.close();
        assertFalse(aof.isChannelOpen());

        // Reopening on a fresh manager recovers the first valid command and truncates the partial second record
        List<List<String>> recovered = new ArrayList<>();
        try (AofManager recoveredAof = new AofManager(aofPath)) {
            long count = recoveredAof.replay(args -> recovered.add(toStrings(args)));
            assertEquals(1L, count);
        }
        assertEquals(List.of(List.of("SET", "k1", "v1")), recovered);
    }

    @Test
    void appendFailsDuringFlush_entersFailedStateAndRejectsSubsequentAppends() throws IOException {
        Path aofPath = tempDir.resolve("flush-failure.aof");
        IOException simulatedFlushError = new IOException("Simulated flush I/O failure");

        AofManager aof = new AofManager(
                aofPath,
                AofManager.SyncPolicy.OS_FLUSH,
                delegate -> new FilterOutputStream(delegate) {
                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        out.write(b, off, len);
                    }

                    @Override
                    public void flush() throws IOException {
                        throw simulatedFlushError;
                    }
                },
                channel -> channel.force(false)
        );

        IOException thrown = assertThrows(IOException.class, () -> aof.append(cmd("SET", "k1", "v1")));
        assertSame(simulatedFlushError, thrown);
        assertTrue(aof.isFailed());
        assertSame(simulatedFlushError, aof.failureCause());

        IOException nextAppend = assertThrows(IOException.class, () -> aof.append(cmd("SET", "k2", "v2")));
        assertSame(simulatedFlushError, nextAppend.getCause());

        aof.close();
        assertFalse(aof.isChannelOpen());
    }

    @Test
    void appendFailsDuringFsync_entersFailedStateAndRejectsSubsequentOperations() throws IOException {
        Path aofPath = tempDir.resolve("fsync-failure.aof");
        IOException simulatedFsyncError = new IOException("Simulated fsync device error");

        AofManager aof = new AofManager(
                aofPath,
                AofManager.SyncPolicy.FSYNC_EVERY_WRITE,
                delegate -> delegate,
                channel -> {
                    throw simulatedFsyncError;
                }
        );

        IOException thrown = assertThrows(IOException.class, () -> aof.append(cmd("SET", "durable", "1")));
        assertSame(simulatedFsyncError, thrown);
        assertTrue(aof.isFailed());
        assertSame(simulatedFsyncError, aof.failureCause());

        IOException nextAppend = assertThrows(IOException.class, () -> aof.append(cmd("SET", "next", "2")));
        assertSame(simulatedFsyncError, nextAppend.getCause());

        IOException nextSerialized = assertThrows(IOException.class, () -> aof.executeSerialized(() -> null));
        assertSame(simulatedFsyncError, nextSerialized.getCause());

        aof.close();
        assertFalse(aof.isChannelOpen());
    }

    @Test
    void closeFailsDuringFsync_throwsExceptionAndStillClosesFileChannel() throws IOException {
        Path aofPath = tempDir.resolve("close-fsync-failure.aof");
        IOException simulatedCloseSyncError = new IOException("Simulated fsync failure during close");
        AtomicBoolean failOnClose = new AtomicBoolean(false);

        AofManager aof = new AofManager(
                aofPath,
                AofManager.SyncPolicy.FSYNC_EVERY_WRITE,
                delegate -> delegate,
                channel -> {
                    if (failOnClose.get()) {
                        throw simulatedCloseSyncError;
                    }
                    channel.force(false);
                }
        );

        aof.append(cmd("SET", "k1", "v1"));
        assertFalse(aof.isFailed());
        assertTrue(aof.isChannelOpen());

        failOnClose.set(true);

        IOException thrown = assertThrows(IOException.class, aof::close);
        assertSame(simulatedCloseSyncError, thrown);
        assertTrue(aof.isFailed());
        assertSame(simulatedCloseSyncError, aof.failureCause());
        assertFalse(aof.isChannelOpen(), "FileChannel must be closed even when syncAction throws during close()");
    }

    @Test
    void invalidCommandsAndClosedState_throwExpectedExceptionsWithoutPoisoningManager() throws IOException {
        Path aofPath = tempDir.resolve("lifecycle.aof");
        AofManager aof = new AofManager(aofPath);

        assertThrows(IllegalArgumentException.class, () -> aof.append(null));
        assertThrows(IllegalArgumentException.class, () -> aof.append(List.of()));
        assertThrows(IllegalArgumentException.class, () -> aof.append(Arrays.asList(ascii("SET"), null)));

        // Invalid arguments rejected by validateCommand() must not mark the manager failed
        assertFalse(aof.isFailed());
        assertNull(aof.failureCause());

        // Subsequent valid writes and serialized operations still succeed
        aof.append(cmd("SET", "k", "v"));
        assertEquals("ok", aof.executeSerialized(() -> "ok"));

        aof.close();
        aof.close(); // Idempotent close

        assertThrows(IOException.class, () -> aof.append(cmd("SET", "k", "v")));
        assertThrows(IOException.class, () -> aof.replay(cmd -> {}));
    }

    @Test
    void concurrentAppends_produceValidUninterleavedRecords() throws Exception {
        Path aofPath = tempDir.resolve("concurrent.aof");
        int threads = 6;
        int writesPerThread = 50;

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);

        try (AofManager aof = new AofManager(aofPath)) {
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                futures.add(executor.submit(() -> {
                    startGate.await();
                    for (int i = 0; i < writesPerThread; i++) {
                        aof.append(cmd("SET", "t" + threadId + ":k" + i, "val-" + i));
                    }
                    return null;
                }));
            }

            startGate.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }

        List<List<String>> replayed = new ArrayList<>();
        try (AofManager reader = new AofManager(aofPath)) {
            long count = reader.replay(args -> replayed.add(toStrings(args)));
            assertEquals((long) threads * writesPerThread, count);
        }

        for (List<String> record : replayed) {
            assertEquals(3, record.size());
            assertEquals("SET", record.get(0));
            assertTrue(record.get(1).startsWith("t"));
            assertTrue(record.get(2).startsWith("val-"));
        }
    }

    private static List<byte[]> cmd(String... parts) {
        return Arrays.stream(parts)
                .map(AofManagerTest::ascii)
                .toList();
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static List<String> toStrings(List<byte[]> args) {
        return args.stream()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .toList();
    }
}