/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.spi;

import org.dbsyncer.sdk.listener.Listener;

/**
 * 在连接器创建监听器之后、任务初始化之前装配监听器扩展。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
public interface ListenerExtensionService {

    void configure(Listener listener);
}
