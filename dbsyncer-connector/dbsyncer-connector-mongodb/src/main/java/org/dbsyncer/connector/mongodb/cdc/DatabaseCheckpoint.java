/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.mongodb.cdc;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 库级 Change Stream 只有一个位点。单表批次可以乱序完成，仅释放连续确认的前缀。
 * 企业版传入的全局连续水位已经包含此前所有集合的确认。
 */
final class DatabaseCheckpoint {
    private static final int CAPACITY = 4096;
    private final Map<String, String> pending = new LinkedHashMap<>();

    synchronized boolean empty() {
        return pending.isEmpty();
    }

    synchronized boolean full() {
        return pending.size() >= CAPACITY;
    }

    synchronized void register(String token, String collection) {
        pending.put(token, collection);
    }

    synchronized String acknowledge(String token, boolean global) {
        String collection = pending.get(token);
        if (collection == null) {
            return null;
        }
        String committed = null;
        boolean contiguous = true;
        boolean reached = false;
        Iterator<Map.Entry<String, String>> entries = pending.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<String, String> entry = entries.next();
            if (!reached && (global || collection.equals(entry.getValue()))) {
                entry.setValue(null);
            }
            reached |= token.equals(entry.getKey());
            if (entry.getValue() != null) {
                contiguous = false;
            }
            if (contiguous) {
                committed = entry.getKey();
                entries.remove();
            } else if (reached) {
                break;
            }
        }
        return committed;
    }
}
