/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.common;

/**
 * 增量任务已暂停，当前监听器应终止投递，不能按队列背压重试。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
public final class IncrementPausedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public IncrementPausedException(String message) {
        super(message);
    }
}
