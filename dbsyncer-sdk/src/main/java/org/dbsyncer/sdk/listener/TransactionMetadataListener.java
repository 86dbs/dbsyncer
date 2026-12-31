/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.listener;

import java.util.Map;
import java.util.function.Consumer;

/**
 * 支持事务结束通知的监听器，回调仅在解析线程内同步访问事务元数据。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
public interface TransactionMetadataListener {

    void setTransactionEndHandler(Consumer<Map<?, ?>> handler);
}
