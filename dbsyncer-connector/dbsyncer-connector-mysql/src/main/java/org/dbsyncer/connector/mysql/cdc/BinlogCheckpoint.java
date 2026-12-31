/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.mysql.cdc;

/**
 * 按完整事务确认 MySQL 恢复位点。只保留一个待确认边界和一个正在累积的窗口。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-12-31 00:00
 */
final class BinlogCheckpoint {

    private Window pending;
    private Window current = new Window();
    private String file;
    private long position;

    // 每条真正投递的事件登记一次，包含由物理表派生的 DQL 事件。
    synchronized Runnable register() {
        current.file = null;
        current.remaining++;
        return current;
    }

    synchronized void boundary(String file, long position) {
        if (file == null || file.isEmpty() || position < 4) {
            return;
        }
        current.file = file;
        current.position = position;
        advance();
    }

    private void advance() {
        if (pending != null) {
            if (pending.remaining != 0) {
                return;
            }
            file = pending.file;
            position = pending.position;
            pending = null;
        }
        // 上一窗口仍在写入时合并后续事务，避免随事务数量积压位点对象。
        if (current.file != null) {
            if (current.remaining == 0) {
                file = current.file;
                position = current.position;
            } else {
                pending = current;
                current = new Window();
            }
        }
    }

    synchronized String file() {
        return file;
    }

    synchronized long position() {
        return position;
    }

    /**
     * 同一窗口共享确认回调，无需缓存行数据或逐行维护序号集合。
     *
     * @author wuji
     * @version 1.0.0
     * @date 2026-12-31 00:00
     */
    private final class Window implements Runnable {
        private long remaining;
        private String file;
        private long position;

        @Override
        public void run() {
            synchronized (BinlogCheckpoint.this) {
                if (--remaining == 0) {
                    advance();
                }
            }
        }
    }
}
