package org.udaykiran.myredis.command;

import org.udaykiran.myredis.persistence.AofManager;
import org.udaykiran.myredis.protocol.RespEncoder;
import org.udaykiran.myredis.storage.InMemoryStorage;
import org.udaykiran.myredis.util.DebugLogger;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class CommandDispatcher {

    private static final int MAX_ERROR_COMMAND_LENGTH = 64;
    private static final String INTEGER_OUT_OF_RANGE_ERR = "ERR value is not an integer or out of range";

    private final RespEncoder respEncoder;
    private final InMemoryStorage storage;
    private final AofManager aofManager;

    public CommandDispatcher(RespEncoder respEncoder, InMemoryStorage storage) {
        this(respEncoder, storage, null);
    }

    public CommandDispatcher(
            RespEncoder respEncoder,
            InMemoryStorage storage,
            AofManager aofManager
    ) {
        this.respEncoder = Objects.requireNonNull(
                respEncoder,
                "respEncoder must not be null"
        );
        this.storage = Objects.requireNonNull(
                storage,
                "storage must not be null"
        );
        this.aofManager = aofManager;
    }

    public void dispatch(List<byte[]> command, OutputStream outputStream) throws IOException {
        Objects.requireNonNull(outputStream, "outputStream must not be null");

        if (command == null || command.isEmpty()) {
            DebugLogger.log("DISPATCHER", "Empty command received -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR empty command");
            return;
        }

        String rawCommandName = new String(command.get(0), StandardCharsets.US_ASCII);
        String commandName = rawCommandName.toUpperCase(Locale.ROOT);
        DebugLogger.log("DISPATCHER", "Routing command '" + sanitizeForError(commandName) + "' (totalArgs=" + command.size() + ")");

        switch (commandName) {
            case "PING" -> handlePing(command, outputStream);
            case "SET" -> handleSet(command, outputStream);
            case "GET" -> handleGet(command, outputStream);
            case "DEL" -> handleDel(command, outputStream);
            case "EXISTS" -> handleExists(command, outputStream);
            case "DBSIZE" -> handleDbSize(command, outputStream);
            case "INCR" -> handleIncr(command, outputStream);
            case "DECR" -> handleDecr(command, outputStream);
            case "EXPIRE" -> handleExpire(command, outputStream, TimeUnit.SECONDS, "expire");
            case "PEXPIRE" -> handleExpire(command, outputStream, TimeUnit.MILLISECONDS, "pexpire");
            case "TTL" -> handleTtl(command, outputStream, false);
            case "PTTL" -> handleTtl(command, outputStream, true);
            case "PERSIST" -> handlePersist(command, outputStream);
            default -> {
                String safeName = sanitizeForError(rawCommandName);
                DebugLogger.log("DISPATCHER", "Unknown command '" + safeName + "' -> sending RESP error");
                respEncoder.writeError(outputStream, "ERR unknown command '" + safeName + "'");
            }
        }
    }

    private void handlePing(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() == 1) {
            DebugLogger.log("DISPATCHER", "PING with no arguments -> replying PONG");
            respEncoder.writeSimpleString(outputStream, "PONG");
        } else if (command.size() == 2) {
            byte[] payload = command.get(1);
            DebugLogger.log("DISPATCHER", "PING with payload (" + payload.length + " bytes) -> echoing bulk string");
            respEncoder.writeBulkString(outputStream, payload);
        } else {
            DebugLogger.log("DISPATCHER", "PING with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'ping' command");
        }
    }

    private void handleSet(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 3) {
            DebugLogger.log("DISPATCHER", "SET with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'set' command");
            return;
        }

        executeWrite(command, () -> {
            storage.set(command.get(1), command.get(2));
            return null;
        });
        respEncoder.writeSimpleString(outputStream, "OK");
    }

    private void handleGet(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 2) {
            DebugLogger.log("DISPATCHER", "GET with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'get' command");
            return;
        }

        byte[] value = storage.get(command.get(1));
        respEncoder.writeBulkString(outputStream, value);
    }

    private void handleDel(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() < 2) {
            DebugLogger.log("DISPATCHER", "DEL with invalid arg count (0) -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'del' command");
            return;
        }

        final long[] deletedCount = {0};

        executeWrite(command, () -> {
            for (int i = 1; i < command.size(); i++) {
                if (storage.delete(command.get(i))) {
                    deletedCount[0]++;
                }
            }
            return null;
        });

        DebugLogger.log(
                "DISPATCHER",
                "DEL processed " + (command.size() - 1)
                        + " key(s) -> deleted=" + deletedCount[0]
        );
        respEncoder.writeInteger(outputStream, deletedCount[0]);
    }

    private void handleExists(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() < 2) {
            DebugLogger.log("DISPATCHER", "EXISTS with invalid arg count (0) -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'exists' command");
            return;
        }

        long existingCount = 0;
        for (int i = 1; i < command.size(); i++) {
            if (storage.exists(command.get(i))) {
                existingCount++;
            }
        }

        DebugLogger.log("DISPATCHER", "EXISTS checked " + (command.size() - 1) + " key(s) -> found=" + existingCount);
        respEncoder.writeInteger(outputStream, existingCount);
    }

    private void handleDbSize(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 1) {
            DebugLogger.log("DISPATCHER", "DBSIZE with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'dbsize' command");
            return;
        }

        int dbSize = storage.size();
        DebugLogger.log("DISPATCHER", "DBSIZE -> " + dbSize + " key(s)");
        respEncoder.writeInteger(outputStream, dbSize);
    }

    private void handleIncr(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 2) {
            DebugLogger.log("DISPATCHER", "INCR with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'incr' command");
            return;
        }

        try {
            long updated = storage.increment(command.get(1));
            respEncoder.writeInteger(outputStream, updated);
        } catch (NumberFormatException | ArithmeticException e) {
            DebugLogger.log("DISPATCHER", "INCR failed (" + e.getClass().getSimpleName() + ") -> sending RESP error");
            respEncoder.writeError(outputStream, INTEGER_OUT_OF_RANGE_ERR);
        }
    }

    private void handleDecr(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 2) {
            DebugLogger.log("DISPATCHER", "DECR with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'decr' command");
            return;
        }

        try {
            long updated = storage.decrement(command.get(1));
            respEncoder.writeInteger(outputStream, updated);
        } catch (NumberFormatException | ArithmeticException e) {
            DebugLogger.log("DISPATCHER", "DECR failed (" + e.getClass().getSimpleName() + ") -> sending RESP error");
            respEncoder.writeError(outputStream, INTEGER_OUT_OF_RANGE_ERR);
        }
    }

    private void handleExpire(
            List<byte[]> command,
            OutputStream outputStream,
            TimeUnit unit,
            String commandLabel
    ) throws IOException {
        if (command.size() != 3) {
            DebugLogger.log("DISPATCHER", commandLabel.toUpperCase(Locale.ROOT) + " with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for '" + commandLabel + "' command");
            return;
        }

        try {
            String durationText = new String(command.get(2), StandardCharsets.US_ASCII);
            long duration = Long.parseLong(durationText);
            boolean updated = storage.expire(command.get(1), duration, unit);
            respEncoder.writeInteger(outputStream, updated ? 1L : 0L);
        } catch (NumberFormatException | ArithmeticException e) {
            DebugLogger.log("DISPATCHER", commandLabel.toUpperCase(Locale.ROOT) + " failed (" + e.getClass().getSimpleName() + ") -> sending RESP error");
            respEncoder.writeError(outputStream, INTEGER_OUT_OF_RANGE_ERR);
        }
    }

    private void handleTtl(
            List<byte[]> command,
            OutputStream outputStream,
            boolean inMillis
    ) throws IOException {
        String commandLabel = inMillis ? "pttl" : "ttl";
        if (command.size() != 2) {
            DebugLogger.log("DISPATCHER", commandLabel.toUpperCase(Locale.ROOT) + " with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for '" + commandLabel + "' command");
            return;
        }

        long ttlMillis = storage.ttlMillis(command.get(1));
        if (ttlMillis < 0L || inMillis) {
            respEncoder.writeInteger(outputStream, ttlMillis);
            return;
        }

        long ttlSeconds = TimeUnit.MILLISECONDS.toSeconds(ttlMillis);
        respEncoder.writeInteger(outputStream, ttlSeconds);
    }

    private void handlePersist(List<byte[]> command, OutputStream outputStream) throws IOException {
        if (command.size() != 2) {
            DebugLogger.log("DISPATCHER", "PERSIST with invalid arg count (" + (command.size() - 1) + ") -> sending RESP error");
            respEncoder.writeError(outputStream, "ERR wrong number of arguments for 'persist' command");
            return;
        }

        boolean persisted = storage.persist(command.get(1));
        respEncoder.writeInteger(outputStream, persisted ? 1L : 0L);
    }

    private void executeWrite(
            List<byte[]> command,
            AofManager.WriteOperation<Void> operation
    ) throws IOException {
        if (aofManager == null) {
            operation.execute();
            return;
        }

        aofManager.executeSerialized(() -> {
            operation.execute();
            aofManager.append(command);
            return null;
        });
    }

    private String sanitizeForError(String input) {
        int limit = Math.min(input.length(), MAX_ERROR_COMMAND_LENGTH);
        StringBuilder sanitized = new StringBuilder(limit);
        for (int i = 0; i < limit; i++) {
            char c = input.charAt(i);
            if (c >= 32 && c < 127) {
                sanitized.append(c);
            } else {
                sanitized.append('?');
            }
        }
        return sanitized.toString();
    }
}