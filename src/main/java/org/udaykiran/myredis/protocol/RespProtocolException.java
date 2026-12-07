package org.udaykiran.myredis.protocol;

import java.io.IOException;

/**
 * Thrown when a RESP2 input stream violates RESP2 syntax or framing rules.
 */
public class RespProtocolException extends IOException {

    public RespProtocolException(String message) {
        super(message);
    }

    public RespProtocolException(String message, Throwable cause) {
        super(message, cause);
    }
}