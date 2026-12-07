package org.udaykiran.myredis.persistence;

import org.udaykiran.myredis.protocol.RespEncoder;
import org.udaykiran.myredis.protocol.RespParser;
import org.udaykiran.myredis.protocol.RespTruncatedException;
import org.udaykiran.myredis.util.DebugLogger;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * Append-Only File (AOF) persistence manager for MyRedis.
 *
 * <p>Records mutating commands as binary-safe RESP2 arrays of bulk strings
 * ({@code *<argc>\r\n$<len>\r\n<bytes>\r\n...}) so keys and values containing
 * arbitrary bytes, spaces, or newlines are preserved without escaping ambiguity.
 *
 * <p>During startup recovery via {@link #replay(CommandConsumer)}, complete RESP2
 * records are replayed in order. If an incomplete trailing record is encountered
 * at the end of the file (for example, due to an abrupt crash mid-write), the
 * AOF file is safely truncated back to the last valid record boundary before
 * accepting new appends.
 */
public class AofManager implements Closeable {

    private static final byte[] CRLF = new byte[]{'\r', '\n'};

    /**
     * Controls how aggressively appended records are flushed to the operating system.
     */
    public enum SyncPolicy {
        /**
         * Flushes buffered JVM bytes to the OS file descriptor on every append.
         */
        OS_FLUSH,
        /**
         * Flushes buffered JVM bytes and forces an OS {@code fsync} on every append.
         */
        FSYNC_EVERY_WRITE
    }

    /**
     * Callback invoked for each complete command decoded during {@link #replay(CommandConsumer)}.
     */
    @FunctionalInterface
    public interface CommandConsumer {
        void accept(List<byte[]> command) throws IOException;
    }

    /**
     * Unit of work executed while holding the AOF serialization lock so that
     * AOF append ordering matches in-memory storage mutation ordering.
     */
    @FunctionalInterface
    public interface WriteOperation<T> {
        T execute() throws IOException;
    }

    @FunctionalInterface
    interface SyncAction {
        void force(FileChannel channel) throws IOException;
    }

    private final Path aofPath;
    private final SyncPolicy syncPolicy;
    private final RespEncoder respEncoder;
    private final RespParser respParser;
    private final UnaryOperator<OutputStream> outputStreamDecorator;
    private final SyncAction syncAction;
    private final Object writeLock = new Object();

    private FileChannel fileChannel;
    private OutputStream outputStream;
    private IOException failureCause;
    private boolean closed;

    /**
     * Opens or creates an AOF file at {@code aofPath} using {@link SyncPolicy#OS_FLUSH}.
     */
    public AofManager(Path aofPath) throws IOException {
        this(aofPath, SyncPolicy.OS_FLUSH);
    }

    /**
     * Opens or creates an AOF file at {@code aofPath} with the specified {@link SyncPolicy}.
     */
    public AofManager(Path aofPath, SyncPolicy syncPolicy) throws IOException {
        this(
                aofPath,
                syncPolicy,
                new RespEncoder(),
                new RespParser(),
                UnaryOperator.identity(),
                channel -> channel.force(false)
        );
    }

    AofManager(
            Path aofPath,
            SyncPolicy syncPolicy,
            UnaryOperator<OutputStream> outputStreamDecorator,
            SyncAction syncAction
    ) throws IOException {
        this(aofPath, syncPolicy, new RespEncoder(), new RespParser(), outputStreamDecorator, syncAction);
    }

    AofManager(
            Path aofPath,
            SyncPolicy syncPolicy,
            RespEncoder respEncoder,
            RespParser respParser,
            UnaryOperator<OutputStream> outputStreamDecorator,
            SyncAction syncAction
    ) throws IOException {
        this.aofPath = Objects.requireNonNull(aofPath, "aofPath must not be null");
        this.syncPolicy = Objects.requireNonNull(syncPolicy, "syncPolicy must not be null");
        this.respEncoder = Objects.requireNonNull(respEncoder, "respEncoder must not be null");
        this.respParser = Objects.requireNonNull(respParser, "respParser must not be null");
        this.outputStreamDecorator = Objects.requireNonNull(
                outputStreamDecorator,
                "outputStreamDecorator must not be null"
        );
        this.syncAction = Objects.requireNonNull(syncAction, "syncAction must not be null");

        Path parentDir = this.aofPath.toAbsolutePath().getParent();
        if (parentDir != null) {
            Files.createDirectories(parentDir);
        }

        this.fileChannel = FileChannel.open(
                this.aofPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        this.fileChannel.position(this.fileChannel.size());
        this.outputStream = openOutputStream(this.fileChannel);
    }

    /**
     * Executes a persistence-and-mutation action under the AOF write lock so concurrent
     * client threads cannot append commands in one order and mutate memory in another.
     */
    public <T> T executeSerialized(WriteOperation<T> operation) throws IOException {
        Objects.requireNonNull(operation, "operation must not be null");
        synchronized (writeLock) {
            ensureOpen();
            return operation.execute();
        }
    }

    /**
     * Appends a single mutating command to the AOF file in binary-safe RESP2 wire format.
     *
     * <p>If writing, flushing, or forcing fails with an {@link IOException}, this manager
     * transitions into a failed state and rejects all subsequent writes or serialized
     * operations until closed and reopened/recovered.
     *
     * @param command non-empty list of non-null command arguments
     * @throws IOException if the AOF manager is closed, in a failed state, or writing to disk fails
     */
    public void append(List<byte[]> command) throws IOException {
        validateCommand(command);

        synchronized (writeLock) {
            ensureOpen();
            try {
                writeRespArray(outputStream, command);
                outputStream.flush();
                if (syncPolicy == SyncPolicy.FSYNC_EVERY_WRITE) {
                    syncAction.force(fileChannel);
                }
            } catch (IOException e) {
                if (failureCause == null) {
                    failureCause = e;
                }
                System.err.println(
                        "[AOF] Fatal persistence error while appending to " + aofPath
                                + "; entering failed state: " + e.getMessage()
                );
                throw e;
            }
        }
    }

    /**
     * Returns whether this AOF manager has entered a failed state due to a write, flush, or sync error.
     */
    public boolean isFailed() {
        synchronized (writeLock) {
            return failureCause != null;
        }
    }

    /**
     * Returns the original {@link IOException} that placed this AOF manager into a failed state,
     * or {@code null} if no persistence failure has occurred.
     */
    public IOException failureCause() {
        synchronized (writeLock) {
            return failureCause;
        }
    }

    boolean isChannelOpen() {
        synchronized (writeLock) {
            return fileChannel != null && fileChannel.isOpen();
        }
    }

    /**
     * Replays all complete RESP2 commands from the AOF file in order.
     *
     * <p>If an incomplete or truncated trailing record is encountered at the end of the file
     * ({@link RespTruncatedException}), the file is truncated back to the last valid command
     * boundary so subsequent appends remain well-formed. Invalid RESP framing
     * ({@link org.udaykiran.myredis.protocol.RespProtocolException}) is never discarded and
     * propagates as corruption.
     *
     * @param consumer handler invoked for each valid command in sequence
     * @return number of complete commands replayed
     * @throws IOException if reading fails, the AOF is closed, or invalid RESP framing is detected
     */
    public long replay(CommandConsumer consumer) throws IOException {
        Objects.requireNonNull(consumer, "consumer must not be null");

        synchronized (writeLock) {
            ensureOpen();
            outputStream.flush();

            long fileSize = fileChannel.size();
            if (fileSize == 0L) {
                DebugLogger.log("AOF", "AOF file is empty; nothing to replay (" + aofPath + ")");
                return 0L;
            }

            long replayedCommands = 0L;
            long lastValidOffset = 0L;
            boolean truncatedTail = false;

            try (InputStream rawIn = Files.newInputStream(aofPath);
                 CountingInputStream countingIn = new CountingInputStream(new BufferedInputStream(rawIn))) {

                while (true) {
                    List<byte[]> command;
                    try {
                        command = respParser.readCommand(countingIn);
                    } catch (RespTruncatedException e) {
                        // Recover only the incomplete trailing record.
                        truncatedTail = true;
                        System.err.println(
                                "[AOF] Truncated trailing record at byte offset "
                                        + lastValidOffset + " in " + aofPath
                                        + "; truncating incomplete tail (" + e.getMessage() + ")"
                        );
                        break;
                    }

                    if (command == null) {
                        // Clean EOF at record boundary
                        break;
                    }

                    consumer.accept(command);
                    replayedCommands++;
                    lastValidOffset = countingIn.getBytesRead();
                }
            }

            if (truncatedTail) {
                fileChannel.truncate(lastValidOffset);
            }
            fileChannel.position(lastValidOffset);
            this.outputStream = openOutputStream(this.fileChannel);

            DebugLogger.log("AOF", "Replayed " + replayedCommands + " command(s) from " + aofPath);
            return replayedCommands;
        }
    }

    /**
     * Returns the path to the backing AOF file.
     */
    public Path path() {
        return aofPath;
    }

    /**
     * Flushes any buffered bytes (when healthy) and closes the underlying AOF file channel.
     * Safe to call multiple times and usable even when the manager is in a failed state.
     * Always attempts to close the {@link FileChannel} even if flushing or forcing fails.
     */
    @Override
    public void close() throws IOException {
        synchronized (writeLock) {
            if (closed) {
                return;
            }
            closed = true;

            IOException primaryError = null;
            try {
                if (failureCause == null && outputStream != null) {
                    try {
                        outputStream.flush();
                    } catch (IOException e) {
                        failureCause = e;
                        primaryError = e;
                    }
                }

                if (fileChannel != null && fileChannel.isOpen() && failureCause == null) {
                    try {
                        syncAction.force(fileChannel);
                    } catch (IOException e) {
                        failureCause = e;
                        if (primaryError == null) {
                            primaryError = e;
                        } else {
                            primaryError.addSuppressed(e);
                        }
                    }
                }
            } finally {
                if (fileChannel != null && fileChannel.isOpen()) {
                    try {
                        fileChannel.close();
                    } catch (IOException e) {
                        if (primaryError == null) {
                            primaryError = e;
                        } else {
                            primaryError.addSuppressed(e);
                        }
                    }
                }
            }

            if (primaryError != null) {
                throw primaryError;
            }
        }
    }

    private OutputStream openOutputStream(FileChannel channel) {
        return outputStreamDecorator.apply(new BufferedOutputStream(Channels.newOutputStream(channel)));
    }

    private void writeRespArray(OutputStream out, List<byte[]> command) throws IOException {
        out.write('*');
        out.write(Integer.toString(command.size()).getBytes(StandardCharsets.US_ASCII));
        out.write(CRLF);
        for (byte[] arg : command) {
            respEncoder.writeBulkString(out, arg);
        }
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("AOF manager is already closed: " + aofPath);
        }
        if (failureCause != null) {
            throw new IOException(
                    "AOF manager is in a failed state and cannot accept operations: " + aofPath,
                    failureCause
            );
        }
    }

    private static void validateCommand(List<byte[]> command) {
        if (command == null || command.isEmpty()) {
            throw new IllegalArgumentException("AOF command must not be null or empty");
        }
        for (int i = 0; i < command.size(); i++) {
            if (command.get(i) == null) {
                throw new IllegalArgumentException("AOF command argument at index " + i + " must not be null");
            }
        }
    }

    /**
     * InputStream wrapper that tracks the exact number of bytes consumed by the parser.
     */
    private static final class CountingInputStream extends FilterInputStream {

        private long bytesRead;

        private CountingInputStream(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value != -1) {
                bytesRead++;
            }
            return value;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int count = super.read(b, off, len);
            if (count > 0) {
                bytesRead += count;
            }
            return count;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = super.skip(n);
            if (skipped > 0) {
                bytesRead += skipped;
            }
            return skipped;
        }

        private long getBytesRead() {
            return bytesRead;
        }
    }
}