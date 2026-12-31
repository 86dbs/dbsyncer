/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk;

/**
 * 数据表缺少主键异常
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
public final class MissingPrimaryKeyException extends SdkException {

    private static final long serialVersionUID = 1L;

    public MissingPrimaryKeyException(String tableName) {
        super(String.format("表 %s 缺少主键.", tableName));
    }
}
