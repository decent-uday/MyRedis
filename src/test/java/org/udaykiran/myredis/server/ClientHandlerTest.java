package org.udaykiran.myredis.server;

import org.junit.jupiter.api.Test;
import org.udaykiran.myredis.storage.InMemoryStorage;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end socket integration tests for {@link ClientHandler}.
 * Exercises the full TCP pipeline: Socket -> RespParser -> CommandDispatcher -> InMemoryStorage -> RespEncoder.
 */
class ClientHandlerTest {

    private static final int SOCKET_TIMEOUT_MS = 3_000;
    private static final int FUTURE_TIMEOUT_SECONDS = 5;

    @Test
    void testMultipleCommandsOnSingleConnection_executesSequentiallyOverSameSocket() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            Future<?> handlerFuture = acceptAndHandleOneClient(serverSocket, storage, executor);

            try (Socket client = connectClient(port)) {
                OutputStream out = client.getOutputStream();
                InputStream in = client.getInputStream();

                // 1. PING
                sendCommand(out, "PING");
                assertEquals("+PONG\r\n", readRespFrame(in));

                // 2. SET
                sendCommand(out, "SET", "user:101", "Uday");
                assertEquals("+OK\r\n", readRespFrame(in));

                // 3. GET
                sendCommand(out, "GET", "user:101");
                assertEquals("$4\r\nUday\r\n", readRespFrame(in));
            }

            // Ensure server handler finishes cleanly once client closes its socket
            handlerFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            shutdownExecutor(executor);
        }
    }

    @Test
    void testSharedStorageAcrossClients_clientBReadsDataWrittenByClientA() throws Exception {
        InMemoryStorage sharedStorage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            // Accept two independent client connections backed by the same sharedStorage instance
            Future<?> acceptLoopFuture = executor.submit(() -> {
                for (int i = 0; i < 2; i++) {
                    Socket accepted = serverSocket.accept();
                    executor.submit(() -> new ClientHandler(accepted, sharedStorage).handle());
                }
                return null;
            });

            try (Socket clientA = connectClient(port);
                 Socket clientB = connectClient(port)) {

                OutputStream outA = clientA.getOutputStream();
                InputStream inA = clientA.getInputStream();

                OutputStream outB = clientB.getOutputStream();
                InputStream inB = clientB.getInputStream();

                // Client A writes a key and increments a shared counter
                sendCommand(outA, "SET", "shared:developer", "Uday");
                assertEquals("+OK\r\n", readRespFrame(inA));

                sendCommand(outA, "INCR", "shared:visits");
                assertEquals(":1\r\n", readRespFrame(inA));

                // Client B reads the key written by Client A and increments the same counter
                sendCommand(outB, "GET", "shared:developer");
                assertEquals("$4\r\nUday\r\n", readRespFrame(inB));

                sendCommand(outB, "INCR", "shared:visits");
                assertEquals(":2\r\n", readRespFrame(inB));
            }

            acceptLoopFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            shutdownExecutor(executor);
        }
    }

    @Test
    void testPipelinedCommands_returnsResponsesInExactOrder() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            Future<?> handlerFuture = acceptAndHandleOneClient(serverSocket, storage, executor);

            try (Socket client = connectClient(port)) {
                OutputStream out = client.getOutputStream();
                InputStream in = client.getInputStream();

                // Write 4 pipelined commands in a single flush without waiting for intermediate responses
                String pipelinedPayload =
                        encodeRespCommand("PING") +
                        encodeRespCommand("SET", "pipe:key", "pipe:value") +
                        encodeRespCommand("GET", "pipe:key") +
                        encodeRespCommand("DEL", "pipe:key");

                out.write(pipelinedPayload.getBytes(StandardCharsets.UTF_8));
                out.flush();

                // Verify all 4 responses arrive in the exact order sent
                assertEquals("+PONG\r\n", readRespFrame(in));
                assertEquals("+OK\r\n", readRespFrame(in));
                assertEquals("$10\r\npipe:value\r\n", readRespFrame(in));
                assertEquals(":1\r\n", readRespFrame(in));
            }

            handlerFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            shutdownExecutor(executor);
        }
    }

    @Test
    void testClientDisconnect_handlerExitsCleanlyAndClosesServerSideSocket() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            Future<Socket> acceptedSocketFuture = executor.submit(serverSocket::accept);
            Socket client = connectClient(port);

            Socket serverSideSocket = acceptedSocketFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Future<?> handlerFuture = executor.submit(() -> new ClientHandler(serverSideSocket, storage).handle());

            // Verify connection is active, then abruptly close client socket
            sendCommand(client.getOutputStream(), "PING");
            assertEquals("+PONG\r\n", readRespFrame(client.getInputStream()));
            client.close();

            // Handler should observe EOF, exit normally without throwing, and close its socket
            assertDoesNotThrow(() -> handlerFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(serverSideSocket.isClosed(), "Server-side socket should be closed after client disconnect");
        } finally {
            shutdownExecutor(executor);
        }
    }

    @Test
    void testMalformedRespRequest_handlerClosesBadConnectionWithoutCrashingServer() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            // Client 1 sends invalid RESP framing (missing '*' array header)
            Future<Socket> firstAccept = executor.submit(serverSocket::accept);
            try (Socket malformedClient = connectClient(port)) {
                Socket serverSideFirst = firstAccept.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                Future<?> firstHandler = executor.submit(() -> new ClientHandler(serverSideFirst, storage).handle());

                OutputStream out = malformedClient.getOutputStream();
                out.write("INVALID_RESP_HEADER\r\n".getBytes(StandardCharsets.UTF_8));
                out.flush();

                // Handler must catch the protocol/IO failure cleanly rather than crashing
                assertDoesNotThrow(() -> firstHandler.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                assertTrue(serverSideFirst.isClosed());
            }

            // Client 2 connects to the same server and storage afterwards to verify the server is still healthy
            Future<?> secondHandler = acceptAndHandleOneClient(serverSocket, storage, executor);
            try (Socket healthyClient = connectClient(port)) {
                sendCommand(healthyClient.getOutputStream(), "PING");
                assertEquals("+PONG\r\n", readRespFrame(healthyClient.getInputStream()));
            }

            secondHandler.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            shutdownExecutor(executor);
        }
    }

    @Test
    void testTruncatedRespRequest_handlerExitsCleanlyOnUnexpectedEofMidCommand() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        ExecutorService executor = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int port = serverSocket.getLocalPort();

            Future<Socket> acceptFuture = executor.submit(serverSocket::accept);
            Socket client = connectClient(port);

            Socket serverSideSocket = acceptFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Future<?> handlerFuture = executor.submit(() -> new ClientHandler(serverSideSocket, storage).handle());

            // Send a truncated command claiming 3 bulk strings, but only provide 2 before closing
            String truncatedFrame = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n";
            OutputStream out = client.getOutputStream();
            out.write(truncatedFrame.getBytes(StandardCharsets.UTF_8));
            out.flush();
            client.close();

            assertDoesNotThrow(() -> handlerFuture.get(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(serverSideSocket.isClosed());
            assertEquals(0, storage.size(), "Partial command must not mutate storage");
        } finally {
            shutdownExecutor(executor);
        }
    }

    private static Future<?> acceptAndHandleOneClient(
            ServerSocket serverSocket,
            InMemoryStorage storage,
            ExecutorService executor
    ) {
        return executor.submit(() -> {
            try {
                Socket accepted = serverSocket.accept();
                new ClientHandler(accepted, storage).handle();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static Socket connectClient(int port) throws IOException {
        Socket socket = new Socket(InetAddress.getLoopbackAddress(), port);
        socket.setSoTimeout(SOCKET_TIMEOUT_MS);
        return socket;
    }

    private static void sendCommand(OutputStream out, String... args) throws IOException {
        out.write(encodeRespCommand(args).getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static String encodeRespCommand(String... args) {
        StringBuilder sb = new StringBuilder();
        sb.append('*').append(args.length).append("\r\n");
        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            sb.append('$').append(bytes.length).append("\r\n").append(arg).append("\r\n");
        }
        return sb.toString();
    }

    /**
     * Reads exactly one complete RESP2 response frame from the input stream.
     * Supports Simple Strings (+), Errors (-), Integers (:), and Bulk Strings ($).
     */
    private static String readRespFrame(InputStream in) throws IOException {
        int firstByte = in.read();
        if (firstByte == -1) {
            return null;
        }

        char prefix = (char) firstByte;
        String line = readLineCrLf(in);

        if (prefix == '+' || prefix == '-' || prefix == ':') {
            return prefix + line + "\r\n";
        }
        if (prefix == '$') {
            int length = Integer.parseInt(line);
            if (length == -1) {
                return "$-1\r\n";
            }
            byte[] payload = in.readNBytes(length);
            assertEquals(length, payload.length, "Unexpected EOF while reading bulk string payload");

            byte[] trailingCrLf = in.readNBytes(2);
            assertArrayEquals(new byte[]{'\r', '\n'}, trailingCrLf, "Expected CRLF after bulk string payload");

            return "$" + length + "\r\n" + new String(payload, StandardCharsets.UTF_8) + "\r\n";
        }
        throw new IOException("Unexpected RESP type prefix: " + prefix);
    }

    private static String readLineCrLf(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        while (true) {
            int b = in.read();
            if (b == -1) {
                throw new IOException("Unexpected EOF while reading RESP line");
            }
            if (b == '\r') {
                int next = in.read();
                if (next == '\n') {
                    return buffer.toString(StandardCharsets.UTF_8);
                }
                throw new IOException("Expected LF after CR in RESP line");
            }
            buffer.write(b);
        }
    }

    private static void shutdownExecutor(ExecutorService executor) throws InterruptedException {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(FUTURE_TIMEOUT_SECONDS, TimeUnit.SECONDS), "Test executor did not terminate");
    }
}