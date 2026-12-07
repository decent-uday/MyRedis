package org.udaykiran.myredis.server;

import org.udaykiran.myredis.command.CommandDispatcher;
import org.udaykiran.myredis.protocol.RespEncoder;
import org.udaykiran.myredis.protocol.RespParser;
import org.udaykiran.myredis.storage.InMemoryStorage;
import org.udaykiran.myredis.util.DebugLogger;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketAddress;
import java.util.List;
import java.util.Objects;

/**
 * Handles a single client TCP connection lifecycle on its dedicated virtual thread.
 *
 * <p>Reads RESP2 commands sequentially from the socket, delegates execution to
 * {@link CommandDispatcher}, and flushes responses until the client disconnects
 * or a protocol/socket error occurs.
 */
public class ClientHandler {

    private final Socket socket;
    private final RespParser parser;
    private final CommandDispatcher dispatcher;

    public ClientHandler(Socket socket, InMemoryStorage storage) {
        this(
                socket,
                new RespParser(),
                new CommandDispatcher(
                        new RespEncoder(),
                        Objects.requireNonNull(storage, "storage must not be null")
                )
        );
    }

    public ClientHandler(Socket socket, RespParser parser, CommandDispatcher dispatcher) {
        this.socket = Objects.requireNonNull(socket, "socket must not be null");
        this.parser = Objects.requireNonNull(parser, "parser must not be null");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher must not be null");
    }

    /**
     * Processes incoming commands over the client socket until EOF or an I/O error.
     */
    public void handle() {
        SocketAddress remoteAddress = socket.getRemoteSocketAddress();
        DebugLogger.log("HANDLER", "Session started for " + remoteAddress);

        try (socket;
             BufferedInputStream in = new BufferedInputStream(socket.getInputStream());
             BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream())) {

            while (true) {
                DebugLogger.log("HANDLER", "Waiting for next command from " + remoteAddress + "...");
                List<byte[]> command = parser.readCommand(in);
                if (command == null) {
                    DebugLogger.log("HANDLER", "Client " + remoteAddress + " disconnected (EOF)");
                    break;
                }

                DebugLogger.log("HANDLER", "Passing " + command.size() + " arg(s) to CommandDispatcher");
                dispatcher.dispatch(command, out);
                out.flush();
                DebugLogger.log("HANDLER", "Flushed response to " + remoteAddress);
            }
        } catch (IOException e) {
            // Keep connection and protocol errors visible even when trace logging is disabled
            System.err.println("[HANDLER] Connection error (" + remoteAddress + "): " + e.getMessage());
        } finally {
            DebugLogger.log("HANDLER", "Session ended for " + remoteAddress);
        }
    }
}