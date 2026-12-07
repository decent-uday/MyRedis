package org.udaykiran.myredis;

import org.junit.jupiter.api.Test;
import org.udaykiran.myredis.config.RedisConfig;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit and lifecycle tests for {@link MyRedis}.
 */
class MyRedisTest {

    @Test
    void testConstructorWithPortZero_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new MyRedis(0));
    }

    @Test
    void testConstructorWithNegativePort_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new MyRedis(-1));
    }

    @Test
    void testConstructorWithPortAboveMax_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new MyRedis(65536));
    }

    @Test
    void testConstructorWithValidPort_succeeds() {
        assertDoesNotThrow(() -> new MyRedis(6379));
    }

    @Test
    void constructorWithNullConfig_throwsNullPointerException() {
        assertThrows(NullPointerException.class, () -> new MyRedis((RedisConfig) null));
    }

    @Test
    void startWithCustomRedisConfig_acceptsClientConnectionOnConfiguredPort() throws Exception {
        int customPort;
        try (ServerSocket tempSocket = new ServerSocket(0)) {
            customPort = tempSocket.getLocalPort();
        }

        RedisConfig customConfig = new RedisConfig(customPort);
        MyRedis server = new MyRedis(customConfig);
        assertEquals(customPort, server.port());
        assertEquals(customConfig, server.config());

        AtomicReference<IOException> startupException = new AtomicReference<>();
        Thread serverThread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                startupException.set(e);
            }
        }, "myredis-custom-config-test");
        serverThread.start();

        try {
            try (Socket clientSocket = connectWithRetry(customPort, 2_000, startupException)) {
                assertTrue(clientSocket.isConnected());

                OutputStream out = clientSocket.getOutputStream();
                InputStream in = clientSocket.getInputStream();
                out.write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
                out.flush();

                assertEquals("+PONG\r\n", new String(in.readNBytes(7), StandardCharsets.UTF_8));
            }
        } finally {
            server.stop();
            serverThread.join(2_000);

            assertFalse(serverThread.isAlive(), "Server thread should terminate after stop()");
            assertNull(
                    startupException.get(),
                    () -> "Unexpected server I/O exception: " + startupException.get()
            );
            assertFalse(server.isRunning());
        }
    }

    @Test
    void startWithPropertiesLoadedConfig_acceptsClientConnectionOnConfiguredPort() throws Exception {
        int customPort;
        try (ServerSocket tempSocket = new ServerSocket(0)) {
            customPort = tempSocket.getLocalPort();
        }

        Properties properties = new Properties();
        properties.setProperty(RedisConfig.PORT_PROPERTY, Integer.toString(customPort));
        RedisConfig configFromProps = RedisConfig.fromProperties(properties);

        MyRedis server = new MyRedis(configFromProps);
        AtomicReference<IOException> startupException = new AtomicReference<>();

        Thread serverThread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                startupException.set(e);
            }
        }, "myredis-properties-config-test");
        serverThread.start();

        try {
            try (Socket clientSocket = connectWithRetry(customPort, 2_000, startupException)) {
                assertTrue(clientSocket.isConnected());

                OutputStream out = clientSocket.getOutputStream();
                InputStream in = clientSocket.getInputStream();
                out.write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
                out.flush();

                assertEquals("+PONG\r\n", new String(in.readNBytes(7), StandardCharsets.UTF_8));
            }
        } finally {
            server.stop();
            serverThread.join(2_000);

            assertFalse(serverThread.isAlive(), "Server thread should terminate after stop()");
            assertNull(
                    startupException.get(),
                    () -> "Unexpected server I/O exception: " + startupException.get()
            );
            assertFalse(server.isRunning());
        }
    }

    @Test
    void startOnOccupiedPort_throwsIOException() throws IOException {
        try (ServerSocket occupiedSocket = new ServerSocket(0)) {
            int occupiedPort = occupiedSocket.getLocalPort();
            MyRedis server = new MyRedis(occupiedPort);

            assertThrows(IOException.class, server::start);
        }
    }

    @Test
    void start_acceptsClientConnection() throws Exception {
        int availablePort;
        try (ServerSocket tempSocket = new ServerSocket(0)) {
            availablePort = tempSocket.getLocalPort();
        }

        MyRedis server = new MyRedis(availablePort);
        AtomicReference<IOException> startupException = new AtomicReference<>();

        Thread serverThread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                startupException.set(e);
            }
        }, "myredis-test-server");
        serverThread.start();

        try {
            try (Socket clientSocket = connectWithRetry(availablePort, 2_000, startupException)) {
                assertTrue(clientSocket.isConnected(), "Client should connect to running MyRedis server");
                assertTrue(server.isRunning(), "Server should report running state while active");

                OutputStream out = clientSocket.getOutputStream();
                InputStream in = clientSocket.getInputStream();
                out.write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
                out.flush();

                byte[] response = in.readNBytes(7);
                assertEquals("+PONG\r\n", new String(response, StandardCharsets.UTF_8));
            }
        } finally {
            server.stop();
            serverThread.join(2_000);

            assertFalse(
                    serverThread.isAlive(),
                    "Server thread should terminate after stop()"
            );
            assertNull(
                    startupException.get(),
                    () -> "Unexpected server I/O exception: " + startupException.get()
            );
            assertFalse(
                    server.isRunning(),
                    "Server should report stopped state after stop()"
            );
        }
    }

    @Test
    void stop_isIdempotentWhenCalledMultipleTimes() throws Exception {
        int availablePort;
        try (ServerSocket tempSocket = new ServerSocket(0)) {
            availablePort = tempSocket.getLocalPort();
        }

        MyRedis server = new MyRedis(availablePort);
        AtomicReference<IOException> startupException = new AtomicReference<>();

        Thread serverThread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                startupException.set(e);
            }
        }, "myredis-idempotent-stop-test");
        serverThread.start();

        try {
            try (Socket clientSocket = connectWithRetry(availablePort, 2_000, startupException)) {
                assertTrue(clientSocket.isConnected());
                assertTrue(server.isRunning());
            }

            assertDoesNotThrow(() -> {
                server.stop();
                server.stop();
            });
        } finally {
            server.stop();
            serverThread.join(2_000);
            assertFalse(
                    serverThread.isAlive(),
                    "Server thread should terminate after stop()"
            );
            assertNull(
                    startupException.get(),
                    () -> "Unexpected server I/O exception: " + startupException.get()
            );
            assertFalse(server.isRunning(), "Server should remain in stopped state");
        }
    }

    @Test
    void stopBeforeStart_preventsServerFromStarting() throws IOException {
        int availablePort;
        try (ServerSocket tempSocket = new ServerSocket(0)) {
            availablePort = tempSocket.getLocalPort();
        }

        MyRedis server = new MyRedis(availablePort);
        server.stop();

        assertFalse(server.isRunning(), "Server should not be running after pre-start stop()");
        assertThrows(IllegalStateException.class, server::start,
                "Starting an already-stopped one-shot server should throw IllegalStateException");
        assertFalse(server.isRunning(), "Server should remain stopped after rejected start()");

        // Verify no listening socket was left bound on the port
        try (ServerSocket probeSocket = new ServerSocket(availablePort)) {
            assertTrue(probeSocket.isBound(), "Port should remain unbound when start() is rejected");
        }
    }

    @Test
    void awaitTermination_afterStopBeforeStart_returnsTrue() throws Exception {
        MyRedis server = new MyRedis(6379);

        server.stop();

        assertTrue(
                server.awaitTermination(100, TimeUnit.MILLISECONDS),
                "Termination should already be complete when stopped before startup"
        );
    }

    private static Socket connectWithRetry(
            int port,
            long timeoutMillis,
            AtomicReference<IOException> startupException
    ) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        ConnectException lastException = null;

        while (System.nanoTime() < deadline) {
            if (startupException.get() != null) {
                break;
            }
            Socket socket = new Socket();
            try {
                socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 200);
                socket.setSoTimeout(2_000);
                return socket;
            } catch (ConnectException e) {
                lastException = e;
                socket.close();
                Thread.sleep(15);
            }
        }

        IOException failure = startupException.get();
        if (failure != null) {
            throw new AssertionError("MyRedis failed to start on port " + port, failure);
        }
        throw new AssertionError("Timed out waiting for MyRedis to listen on port " + port, lastException);
    }
}