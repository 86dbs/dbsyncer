package org.dbsyncer.biz;

import org.dbsyncer.sdk.model.Table;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * 无原生排序分页时按有序窗口推进。深分页可重复扫描，堆占用不随 offset 增长。
 *
 * @author wuji
 */
public final class TableWindow {
    private static final int WINDOW_SIZE = 8192;
    private final TreeMap<String, Table> rows = new TreeMap<>();
    private String after;
    private int capacity;
    private long total;

    public void add(String key, Table table) {
        if (after == null) {
            total++;
        } else if (key.compareTo(after) <= 0) {
            return;
        }
        if (rows.size() < capacity || key.compareTo(rows.lastKey()) < 0) {
            rows.put(key, table);
            if (rows.size() > capacity) {
                rows.pollLastEntry();
            }
        }
    }

    public long getTotal() {
        return total;
    }

    public boolean isFirstScan() {
        return after == null;
    }

    public List<Table> read(long offset, int limit, Consumer<TableWindow> scan) {
        List<Table> page = new ArrayList<>(limit);
        do {
            capacity = (int) Math.min(WINDOW_SIZE, offset + limit - page.size());
            rows.clear();
            scan.accept(this);
            if (rows.isEmpty() || offset >= total) {
                break;
            }
            after = rows.lastKey();
            for (Table table : rows.values()) {
                if (offset > 0) {
                    offset--;
                } else {
                    page.add(table);
                }
            }
        } while (page.size() < limit && rows.size() == capacity);
        return page;
    }
}
