package org.udaykiran.myredis.protocol;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RespEncoderTest {

    private RespEncoder encoder;

    @BeforeEach
    void setUp() {
        encoder = new RespEncoder();
    }

    @Test
    void testWriteSimpleString_encodesCorrectly() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeSimpleString(out, "PONG");

        assertEquals("+PONG\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteBulkString_encodesAsciiText() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeBulkString(out, "hello".getBytes(StandardCharsets.UTF_8));

        assertEquals("$5\r\nhello\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteBulkString_encodesEmptyBulkString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeBulkString(out, new byte[0]);

        assertEquals("$0\r\n\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteBulkString_measuresMultibyteUtf8InBytesNotChars() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String multibyte = "ఉదయ్ 🚀";
        byte[] utf8Bytes = multibyte.getBytes(StandardCharsets.UTF_8);

        encoder.writeBulkString(out, utf8Bytes);

        byte[] expectedPrefix = ("$" + utf8Bytes.length + "\r\n").getBytes(StandardCharsets.US_ASCII);
        byte[] actual = out.toByteArray();

        assertEquals(expectedPrefix.length + utf8Bytes.length + 2, actual.length);
        assertEquals("$" + utf8Bytes.length + "\r\n" + multibyte + "\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteBulkString_preservesArbitraryBinaryData() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] binaryPayload = new byte[]{0x00, 0x0D, 0x0A, (byte) 0xFF, 0x42};

        encoder.writeBulkString(out, binaryPayload);

        byte[] expected = new byte[]{
                '$', '5', '\r', '\n',
                0x00, 0x0D, 0x0A, (byte) 0xFF, 0x42,
                '\r', '\n'
        };
        assertArrayEquals(expected, out.toByteArray());
    }

    @Test
    void testWriteBulkString_encodesNullBulkString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeBulkString(out, null);

        assertEquals("$-1\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteInteger_encodesPositiveZeroAndNegative() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeInteger(out, 1);
        encoder.writeInteger(out, 0);
        encoder.writeInteger(out, -42);

        assertEquals(":1\r\n:0\r\n:-42\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testWriteError_encodesCorrectly() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        encoder.writeError(out, "ERR unknown command 'FOO'");

        assertEquals("-ERR unknown command 'FOO'\r\n", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testSimpleStringAndError_rejectCrLfInjection() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        assertThrows(IllegalArgumentException.class, () -> encoder.writeSimpleString(out, "PONG\r\n+FAKE"));
        assertThrows(IllegalArgumentException.class, () -> encoder.writeSimpleString(out, "PONG\n"));
        assertThrows(IllegalArgumentException.class, () -> encoder.writeError(out, "ERR bad\r\n-FAKE"));
        assertThrows(IllegalArgumentException.class, () -> encoder.writeError(out, "ERR bad\r"));
    }

    @Test
    void testEncoder_doesNotFlushStreamDirectly() throws IOException {
        AtomicInteger flushCount = new AtomicInteger(0);
        ByteArrayOutputStream delegate = new ByteArrayOutputStream();
        FilterOutputStream trackingStream = new FilterOutputStream(delegate) {
            @Override
            public void flush() throws IOException {
                flushCount.incrementAndGet();
                super.flush();
            }
        };

        encoder.writeSimpleString(trackingStream, "PONG");
        encoder.writeBulkString(trackingStream, "hi".getBytes(StandardCharsets.UTF_8));
        encoder.writeInteger(trackingStream, 1);
        encoder.writeError(trackingStream, "ERR test");

        assertEquals(0, flushCount.get());
    }
}