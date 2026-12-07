package org.udaykiran.myredis.protocol;

import org.udaykiran.myredis.util.DebugLogger;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Binary-safe RESP2 request parser for array-of-bulk-strings commands.
 */
public class RespParser {

    private static final int MAX_PREVIEW_BYTES = 64;

    /**
     * Reads one complete RESP2 command from the stream.
     *
     * @param inputStream client input stream
     * @return list of raw argument byte arrays, or {@code null} on clean EOF before a command
     * @throws RespTruncatedException if the stream ends mid-frame
     * @throws RespProtocolException  if the stream violates RESP2 framing rules
     * @throws IOException            if an underlying stream I/O error occurs
     */
    public List<byte[]> readCommand(InputStream inputStream) throws IOException {
        Objects.requireNonNull(inputStream, "inputStream must not be null");

        int firstByte = inputStream.read();
        if (firstByte == -1) {
            DebugLogger.log("PARSER", "Reached EOF before next command");
            return null;
        }

        if (firstByte != '*') {
            throw new RespProtocolException(
                    "Invalid RESP request: expected '*', got '" + (char) firstByte + "' (byte " + firstByte + ")"
            );
        }

        int argCount = readLengthLine(inputStream, "array");
        if (argCount <= 0) {
            throw new RespProtocolException("Invalid RESP array length: " + argCount);
        }

        DebugLogger.log("PARSER", "Array header '*' -> expecting " + argCount + " argument(s)");

        List<byte[]> arguments = new ArrayList<>(argCount);
        for (int i = 0; i < argCount; i++) {
            int bulkPrefix = inputStream.read();
            if (bulkPrefix == -1) {
                throw new RespTruncatedException("Truncated RESP request: expected '$' for bulk string");
            }
            if (bulkPrefix != '$') {
                throw new RespProtocolException(
                        "Invalid RESP request: expected '$', got '" + (char) bulkPrefix + "' (byte " + bulkPrefix + ")"
                );
            }

            int byteLength = readLengthLine(inputStream, "bulk string");
            if (byteLength < 0) {
                throw new RespProtocolException("Invalid RESP bulk string length: " + byteLength);
            }

            byte[] payload = inputStream.readNBytes(byteLength);
            if (payload.length < byteLength) {
                throw new RespTruncatedException(
                        "Truncated RESP request: expected " + byteLength + " payload bytes, got " + payload.length
                );
            }

            expectCrLf(inputStream);

            DebugLogger.log(
                    "PARSER",
                    "  Arg[" + i + "]: bulk string (" + byteLength + " bytes) -> \"" + formatBytesPreview(payload) + "\""
            );
            arguments.add(payload);
        }

        DebugLogger.log("PARSER", "Command complete -> " + formatCommandPreview(arguments));
        return arguments;
    }

    private static int readLengthLine(InputStream inputStream, String context) throws IOException {
        String line = readLineCrLf(inputStream);
        if (line.isEmpty()) {
            throw new RespProtocolException("Invalid RESP " + context + " length: empty line");
        }
        try {
            return Integer.parseInt(line);
        } catch (NumberFormatException e) {
            throw new RespProtocolException("Invalid RESP " + context + " length: '" + line + "'", e);
        }
    }

    private static String readLineCrLf(InputStream inputStream) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        while (true) {
            int b = inputStream.read();
            if (b == -1) {
                throw new RespTruncatedException("Truncated RESP request: unexpected EOF while reading line");
            }
            if (b == '\r') {
                int lf = inputStream.read();
                if (lf == '\n') {
                    return buffer.toString(StandardCharsets.US_ASCII);
                }
                if (lf == -1) {
                    throw new RespTruncatedException("Truncated RESP request: unexpected EOF after CR");
                }
                throw new RespProtocolException("Invalid RESP line ending: expected LF after CR");
            }
            buffer.write(b);
        }
    }

    private static void expectCrLf(InputStream inputStream) throws IOException {
        int cr = inputStream.read();
        if (cr == -1) {
            throw new RespTruncatedException("Truncated RESP request: expected trailing CRLF");
        }
        if (cr != '\r') {
            throw new RespProtocolException("Invalid RESP request: expected CR");
        }

        int lf = inputStream.read();
        if (lf == -1) {
            throw new RespTruncatedException("Truncated RESP request: expected LF after CR");
        }
        if (lf != '\n') {
            throw new RespProtocolException("Invalid RESP request: expected LF after CR");
        }
    }

    private static String formatBytesPreview(byte[] data) {
        int limit = Math.min(data.length, MAX_PREVIEW_BYTES);
        String text = new String(data, 0, limit, StandardCharsets.UTF_8);
        return data.length > MAX_PREVIEW_BYTES ? text + "..." : text;
    }

    private static String formatCommandPreview(List<byte[]> arguments) {
        List<String> parts = new ArrayList<>(arguments.size());
        for (byte[] arg : arguments) {
            parts.add(formatBytesPreview(arg));
        }
        return parts.toString();
    }
}