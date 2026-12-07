package org.udaykiran.myredis.protocol;

import org.udaykiran.myredis.util.DebugLogger;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

public class RespEncoder {

    private static final byte[] CRLF = new byte[]{'\r', '\n'};
    private static final byte[] NULL_BULK_STRING = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);

    public void writeSimpleString(OutputStream outputStream, String value) throws IOException {
        if (outputStream == null) {
            throw new IllegalArgumentException("outputStream must not be null");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }
        validateNoCrLf(value, "Simple string");

        DebugLogger.log("ENCODER", "Writing Simple String -> \"+" + value + "\\r\\n\"");
        outputStream.write('+');
        outputStream.write(value.getBytes(StandardCharsets.UTF_8));
        outputStream.write(CRLF);
    }

    public void writeBulkString(OutputStream outputStream, byte[] value) throws IOException {
        if (outputStream == null) {
            throw new IllegalArgumentException("outputStream must not be null");
        }
        if (value == null) {
            DebugLogger.log("ENCODER", "Writing Null Bulk String -> \"$-1\\r\\n\"");
            outputStream.write(NULL_BULK_STRING);
            return;
        }

        String header = "$" + value.length + "\r\n";
        DebugLogger.log("ENCODER", "Writing Bulk String -> " + value.length + " bytes");
        outputStream.write(header.getBytes(StandardCharsets.US_ASCII));
        outputStream.write(value);
        outputStream.write(CRLF);
    }

    public void writeInteger(OutputStream outputStream, long value) throws IOException {
        if (outputStream == null) {
            throw new IllegalArgumentException("outputStream must not be null");
        }

        String encoded = ":" + value + "\r\n";
        DebugLogger.log("ENCODER", "Writing Integer -> \":" + value + "\\r\\n\"");
        outputStream.write(encoded.getBytes(StandardCharsets.US_ASCII));
    }

    public void writeError(OutputStream outputStream, String message) throws IOException {
        if (outputStream == null) {
            throw new IllegalArgumentException("outputStream must not be null");
        }
        if (message == null) {
            throw new IllegalArgumentException("message must not be null");
        }
        validateNoCrLf(message, "Error message");

        DebugLogger.log("ENCODER", "Writing Error -> \"-" + message + "\\r\\n\"");
        outputStream.write('-');
        outputStream.write(message.getBytes(StandardCharsets.UTF_8));
        outputStream.write(CRLF);
    }

    private void validateNoCrLf(String text, String fieldName) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\r' || c == '\n') {
                throw new IllegalArgumentException(fieldName + " must not contain CR or LF characters");
            }
        }
    }

}