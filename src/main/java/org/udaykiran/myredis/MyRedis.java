package org.udaykiran.myredis;

import org.udaykiran.myredis.config.RedisConfig;
import org.udaykiran.myredis.server.ClientHandler;
import org.udaykiran.myredis.storage.InMemoryStorage;
import org.udaykiran.myredis.util.DebugLogger;

import java.io.Closeable;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Entry point and TCP lifecycle manager for the MyRedis server.
 *
 * <p>Lifecycle contract:
 * <ul>
 *   <li>Each {@code MyRedis} instance follows a one-shot lifecycle:
 *       {@code NEW -> STARTING -> RUNNING -> STOPPED}.</li>
 *   <li>Calling {@link #stop()} before {@link #start()} permanently transitions the instance
 *       to {@code STOPPED}, causing any subsequent {@link #start()} call to throw
 *       {@link IllegalStateException}.</li>
 *   <li>Closing the listening {@link ServerSocket} stops new connections while leaving
 *       already-accepted virtual-thread client connections independent.</li>
 * </ul>
 */
public class MyRedis {

    private static final long SHUTDOWN_WAIT_TIMEOUT_SECONDS = 5L;

    private enum State {
        NEW,
        STARTING,
        RUNNING,
        STOPPED
    }

    private final RedisConfig config;
    private final InMemoryStorage sharedStorage;
    private final Object lifecycleLock = new Object();
    private final CountDownLatch stoppedLatch = new CountDownLatch(1);

    private State state = State.NEW;
    private ServerSocket serverSocket;
    private Thread shutdownHook;

    /**
     * Creates a server configured from JVM system properties ({@code myredis.port},
     * defaulting to {@value RedisConfig#DEFAULT_PORT}).
     */
    public MyRedis() {
        this(RedisConfig.fromSystemProperties());
    }

    /**
     * Creates a server bound to the specified TCP port.
     */
    public MyRedis(int port) {
        this(new RedisConfig(port));
    }

    /**
     * Creates a server using an explicit {@link RedisConfig} instance.
     */
    public MyRedis(RedisConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.sharedStorage = new InMemoryStorage();
    }

    public static void main(String[] args) {
        try {
            RedisConfig config = RedisConfig.fromSystemProperties();
            MyRedis server = new MyRedis(config);
            server.start();
        } catch (IllegalArgumentException | IOException e) {
            System.err.println("[SERVER] Fatal server error: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * Starts listening for incoming TCP connections and blocks on the accept loop
     * until {@link #stop()} is called or a JVM shutdown signal is received.
     *
     * <p>This is a one-shot operation: if the server has already been started, failed to
     * bind its port, or had {@link #stop()} called, this method throws
     * {@link IllegalStateException}.
     */
    public void start() throws IOException {
        synchronized (lifecycleLock) {
            if (state != State.NEW) {
                throw new IllegalStateException("MyRedis server cannot be started in state " + state);
            }
            state = State.STARTING;
        }

        int targetPort = config.port();
        DebugLogger.log("SERVER", "Initialized shared InMemoryStorage");
        DebugLogger.log("SERVER", "MyRedis starting on port " + targetPort + "...");

        try {
            ServerSocket boundSocket = new ServerSocket(targetPort);
            Thread hook = new Thread(this::handleShutdownHook, "myredis-shutdown-hook");

            synchronized (lifecycleLock) {
                if (state != State.STARTING) {
                    // stop() was called while ServerSocket was being initialized
                    closeQuietly(boundSocket);
                    return;
                }
                this.serverSocket = boundSocket;
                Runtime.getRuntime().addShutdownHook(hook);
                this.shutdownHook = hook;
                state = State.RUNNING;
            }

            acceptClients(boundSocket);
        } finally {
            ServerSocket socketToClose;
            Thread hookToRemove;
            synchronized (lifecycleLock) {
                state = State.STOPPED;
                socketToClose = this.serverSocket;
                this.serverSocket = null;
                hookToRemove = this.shutdownHook;
                this.shutdownHook = null;
            }

            if (socketToClose != null) {
                closeQuietly(socketToClose);
            }
            if (hookToRemove != null) {
                unregisterShutdownHookSafely(hookToRemove);
            }

            DebugLogger.log("SERVER", "MyRedis stopped.");
            stoppedLatch.countDown();
        }
    }

    /**
     * Requests a graceful server stop by transitioning the lifecycle state to
     * {@code STOPPED} and closing the listening {@link ServerSocket} to unblock
     * {@code accept()}.
     *
     * <p>This method does not block waiting for the server thread to exit; callers
     * that need to wait for full teardown should join the server thread or call
     * {@link #awaitTermination(long, TimeUnit)}. Safe to call multiple times or
     * before {@link #start()}.
     */
    public void stop() {
        ServerSocket socketToClose;
        boolean stoppedBeforeStart = false;
        synchronized (lifecycleLock) {
            if (state == State.STOPPED) {
                return;
            }
            if (state == State.NEW) {
                stoppedBeforeStart = true;
            }
            state = State.STOPPED;
            socketToClose = this.serverSocket;
            this.serverSocket = null;
        }

        if (stoppedBeforeStart) {
            stoppedLatch.countDown();
        }

        DebugLogger.log("SERVER", "Shutdown requested...");
        if (socketToClose != null && !socketToClose.isClosed()) {
            try {
                socketToClose.close();
            } catch (IOException e) {
                System.err.println("[SERVER] Error closing ServerSocket during shutdown: " + e.getMessage());
            }
        }
    }

    /**
     * Waits up to the specified timeout for the server's {@link #start()} lifecycle
     * to finish cleanup and exit.
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit must not be null");
        return stoppedLatch.await(timeout, unit);
    }

    /**
     * Returns whether the server is actively accepting new client connections.
     */
    public boolean isRunning() {
        synchronized (lifecycleLock) {
            return state == State.RUNNING;
        }
    }

    /**
     * Returns the immutable configuration used by this server instance.
     */
    public RedisConfig config() {
        return config;
    }

    /**
     * Returns the configured TCP listening port.
     */
    public int port() {
        return config.port();
    }

    /**
     * Accepts incoming client connections on virtual threads until shutdown is requested.
     */
    private void acceptClients(ServerSocket boundSocket) throws IOException {
        while (isRunning()) {
            try {
                Socket clientSocket = boundSocket.accept();

                // Guard against race conditions where stop() runs just as a socket is accepted
                if (!isRunning()) {
                    closeQuietly(clientSocket);
                    break;
                }

                DebugLogger.log("SERVER", "Client connected: " + clientSocket.getRemoteSocketAddress());
                Thread.startVirtualThread(() -> new ClientHandler(clientSocket, sharedStorage).handle());
            } catch (SocketException e) {
                if (!isRunning() || boundSocket.isClosed()) {
                    // Closing ServerSocket from stop() interrupts blocked accept() with SocketException
                    break;
                }
                throw e;
            }
        }
    }

    private void handleShutdownHook() {
        stop();
        try {
            boolean stopped = awaitTermination(
                    SHUTDOWN_WAIT_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS
            );
            if (!stopped) {
                System.err.println("[SERVER] Timed out waiting for server shutdown.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void unregisterShutdownHookSafely(Thread shutdownHook) {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // Expected when the JVM is already executing shutdown hooks
        }
    }

    private static void closeQuietly(Closeable closeable) {
        try {
            closeable.close();
        } catch (IOException ignored) {
            // Best-effort cleanup during shutdown
        }
    }
}