package org.udaykiran.myredis.protocol;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link RespParser}, including distinction between
 * {@link RespTruncatedException} and {@link RespProtocolException}.
 */
class RespParserTest {

    private RespParser parser;

    @BeforeEach
    void setUp() {
        parser = new RespParser();
    }

    @Test
    void readCommand_emptyStreamBeforeCommand_returnsNull() throws IOException {
        ByteArrayInputStream in = stream("");

        assertNull(parser.readCommand(in));
    }

    @Test
    void readCommand_validCommandsAndPipelining_parsesAllArguments() throws IOException {
        String payload =
                "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$4\r\nUday\r\n" +
                        "*2\r\n$3\r\nGET\r\n$4\r\nname\r\n";
        ByteArrayInputStream in = stream(payload);

        List<byte[]> first = parser.readCommand(in);
        assertEquals(List.of("SET", "name", "Uday"), toStrings(first));

        List<byte[]> second = parser.readCommand(in);
        assertEquals(List.of("GET", "name"), toStrings(second));

        assertNull(parser.readCommand(in));
    }

    @Test
    void readCommand_emptyAndMultibyteUtf8BulkStrings_preservesExactBytes() throws IOException {
        String text = "ఉదయ్ 🚀 café";
        int byteLen = text.getBytes(StandardCharsets.UTF_8).length;
        String payload =
                "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n" +
                        "*3\r\n$3\r\nSET\r\n$4\r\nuser\r\n$" + byteLen + "\r\n" + text + "\r\n";
        ByteArrayInputStream in = stream(payload);

        assertEquals(List.of("SET", "key", ""), toStrings(parser.readCommand(in)));
        assertEquals(List.of("SET", "user", text), toStrings(parser.readCommand(in)));
    }

    @Test
    void readCommand_incompleteArrayHeader_throwsRespTruncatedException() {
        assertThrows(RespTruncatedException.class, () -> parser.readCommand(stream("*3")));
        assertThrows(RespTruncatedException.class, () -> parser.readCommand(stream("*3\r")));
        assertThrows(RespTruncatedException.class, () -> parser.readCommand(stream("*1\r\n")));
    }

    @Test
    void readCommand_incompleteBulkPayload_throwsRespTruncatedException() {
        ByteArrayInputStream in = stream("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nval");

        assertThrows(RespTruncatedException.class, () -> parser.readCommand(in));
    }

    @Test
    void readCommand_missingFinalCrOrLf_throwsRespTruncatedException() {
        // Missing both CR and LF after payload
        assertThrows(
                RespTruncatedException.class,
                () -> parser.readCommand(stream("*1\r\n$4\r\nPING"))
        );

        // Missing final LF after CR
        assertThrows(
                RespTruncatedException.class,
                () -> parser.readCommand(stream("*1\r\n$4\r\nPING\r"))
        );
    }

    @Test
    void readCommand_invalidCommandPrefix_throwsRespProtocolException() {
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("PING\r\n"))
        );
    }

    @Test
    void readCommand_invalidBulkPrefixOrNegativeLength_throwsRespProtocolException() {
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\r\n+4\r\nPING\r\n"))
        );
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*0\r\n"))
        );
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\r\n$-1\r\n"))
        );
    }

    @Test
    void readCommand_invalidLengthText_throwsRespProtocolException() {
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*abc\r\n"))
        );
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*\r\n"))
        );
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\r\n$xyz\r\n"))
        );
    }

    @Test
    void readCommand_invalidCrLf_throwsRespProtocolException() {
        // Wrong byte where CR is expected after payload
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\r\n$4\r\nPINGXX"))
        );

        // Wrong byte where LF is expected after CR
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\r\n$4\r\nPING\rX"))
        );

        // Wrong byte after CR in length line
        assertThrows(
                RespProtocolException.class,
                () -> parser.readCommand(stream("*1\rX$4\r\nPING\r\n"))
        );
    }

    private static ByteArrayInputStream stream(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    private static List<String> toStrings(List<byte[]> args) {
        return args.stream()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .toList();
    }
}