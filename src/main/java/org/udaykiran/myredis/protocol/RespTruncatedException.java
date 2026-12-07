package org.udaykiran.myredis.protocol;

import java.io.IOException;

/**
 * Thrown when a RESP2 input stream reaches EOF in the middle of a frame.
 */
public class RespTruncatedException extends IOException {

    public RespTruncatedException(String message) {
        super(message);
    }
}