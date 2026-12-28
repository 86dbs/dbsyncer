/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase;

/**
 * GBase 连接器异常
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public class GBaseException extends RuntimeException {

    public GBaseException(String message) {
        super(message);
    }

    public GBaseException(String message, Throwable cause) {
        super(message, cause);
    }

    public GBaseException(Throwable cause) {
        super(cause);
    }
}
