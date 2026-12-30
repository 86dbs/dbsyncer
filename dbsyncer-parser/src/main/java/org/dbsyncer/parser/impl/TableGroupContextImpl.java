/**
 * DBSyncer Copyright 2020-2025 All Rights Reserved.
 */
package org.dbsyncer.parser.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.dbsyncer.parser.TableGroupContext;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.model.TableGroupPicker;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.sdk.model.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * @author 穿云
 * @version 1.0.0
 * @date 2025-01-16 23:34
 */
@Component
public final class TableGroupContextImpl implements TableGroupContext {

    private static final Logger logger = LoggerFactory.getLogger(TableGroupContextImpl.class);
    private static final int PAGE_SIZE = 100;
    private static final int PRELOAD_LIMIT = 1000;
    private static final long MAX_WEIGHT = Math.min(Runtime.getRuntime().maxMemory() / 10, 512L << 20);

    @Resource
    private TableGroupProfile tableGroupProfile;

    private final Map<String, RuntimeMapping> tasks = new ConcurrentHashMap<>();
    private final Semaphore loaders = new Semaphore(4);
    private final Cache<SourceKey, List<TableGroupPicker>> cache = Caffeine.newBuilder()
            .maximumWeight(MAX_WEIGHT)
            .weigher((SourceKey key, List<TableGroupPicker> value) -> weight(value))
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .recordStats()
            .build();

    @Override
    public void put(Mapping mapping, List<TableGroup> tableGroups) {
        RuntimeMapping runtime = new RuntimeMapping(mapping);
        Warmup warmup = new Warmup(runtime, tableGroups.size());
        tableGroups.forEach(warmup::accept);
        publish(mapping, runtime, warmup);
    }

    @Override
    public void register(Mapping mapping, int count, Consumer<Table> route) {
        RuntimeMapping runtime = new RuntimeMapping(mapping);
        Warmup warmup = new Warmup(runtime, count);
        if (count <= PRELOAD_LIMIT) {
            tableGroupProfile.scanTask(mapping.getId(), count, group -> {
                warmup.accept(group);
                route.accept(group.getSourceTable());
            });
        } else {
            tableGroupProfile.scanRoutes(mapping.getId(), count, table -> {
                runtime.counts.merge(table.getName(), 1, Integer::sum);
                route.accept(table);
            });
        }
        publish(mapping, runtime, warmup);
    }

    private final class Warmup {
        private final RuntimeMapping runtime;
        private final Map<String, List<TableGroupPicker>> values = new HashMap<>();
        private long remaining;

        Warmup(RuntimeMapping runtime, int count) {
            this.runtime = runtime;
            remaining = count <= PRELOAD_LIMIT ? MAX_WEIGHT / 4 : 0;
        }

        void accept(TableGroup group) {
            String name = group.getSourceTable().getName();
            runtime.counts.merge(name, 1, Integer::sum);
            if (remaining > 0) {
                TableGroupPicker picker = build(runtime.mapping, group);
                remaining -= weight(Collections.singletonList(picker));
                if (remaining <= 0) {
                    values.clear();
                } else {
                    values.computeIfAbsent(name, k -> new ArrayList<>()).add(picker);
                }
            }
        }
    }

    private void publish(Mapping mapping, RuntimeMapping runtime, Warmup warmup) {
        warmup.values.forEach((name, values) -> cache.put(new SourceKey(runtime, name), Collections.unmodifiableList(values)));
        RuntimeMapping old = tasks.put(mapping.getId(), runtime);
        invalidate(old);
    }

    private TableGroupPicker build(Mapping mapping, TableGroup group) {
        return new TableGroupPicker(PickerUtil.mergeTableGroupConfig(mapping, group));
    }

    @Override
    public void update(Mapping mapping, List<TableGroup> groups) {
        RuntimeMapping runtime = tasks.get(mapping.getId());
        if (runtime != null && !groups.isEmpty()) {
            cache.invalidate(new SourceKey(runtime, groups.get(0).getSourceTable().getName()));
        }
    }

    @Override
    public List<TableGroupPicker> getTableGroupPickers(String taskId, String tableName) {
        RuntimeMapping runtime = tasks.get(taskId);
        Integer count = runtime == null ? null : runtime.counts.get(tableName);
        if (count == null) {
            return Collections.emptyList();
        }
        SourceKey key = new SourceKey(runtime, tableName);
        if (count <= PAGE_SIZE) {
            return readPage(key, 0, count);
        }
        // 单个源表扇出很大时，每次消费仅保留当前页。
        return new AbstractList<TableGroupPicker>() {
            private int page = -1;
            private List<TableGroupPicker> current;

            @Override
            public synchronized TableGroupPicker get(int index) {
                if (index < 0 || index >= count) {
                    throw new IndexOutOfBoundsException();
                }
                if (page != index / PAGE_SIZE) {
                    current = readPage(key, index / PAGE_SIZE, count);
                    page = index / PAGE_SIZE;
                }
                return current.get(index % PAGE_SIZE);
            }

            @Override
            public int size() {
                return count;
            }
        };
    }

    // 上层消费器异常后会释放当前批次。配置库暂时不可用时保留该批次，暂停消费直至恢复或任务关闭。
    private List<TableGroupPicker> readPage(SourceKey key, int page, int count) {
        String id = key.runtime.mapping.getId();
        int delay = 1;
        while (tasks.get(id) == key.runtime) {
            try {
                if (count > PAGE_SIZE) {
                    return load(key, page, count);
                }
                return cache.get(key, k -> load(k, 0, count));
            } catch (RuntimeException e) {
                logger.error("读取增量映射失败，{} 秒后重试，任务={}，源表={}", delay, id, key.name, e);
                try {
                    TimeUnit.SECONDS.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("任务加载已中断：" + id, interrupted);
                }
                delay = Math.min(5, delay * 2);
            }
        }
        throw new IllegalStateException("任务已关闭：" + id);
    }

    private List<TableGroupPicker> load(SourceKey key, int page, int count) {
        Mapping mapping = key.runtime.mapping;
        try {
            loaders.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等待映射加载已中断", e);
        }
        try {
            List<TableGroup> groups = tableGroupProfile.loadSourcePage(mapping.getId(), key.name, page + 1, PAGE_SIZE);
            if (groups.size() != Math.min(PAGE_SIZE, count - page * PAGE_SIZE)) {
                throw new IllegalStateException("映射数量已变化，请检查任务：" + mapping.getId() + "/" + key.name);
            }
            List<TableGroupPicker> result = new ArrayList<>(groups.size());
            for (TableGroup group : groups) {
                if (!key.name.equals(group.getSourceTable().getName())) {
                    throw new IllegalStateException("源表名称不匹配：" + key.name);
                }
                result.add(build(mapping, group));
            }
            if (tasks.get(mapping.getId()) != key.runtime) {
                throw new IllegalStateException("任务已重新加载：" + mapping.getId());
            }
            return Collections.unmodifiableList(result);
        } finally {
            loaders.release();
        }
    }

    @Override
    public void clear(String taskId) {
        invalidate(tasks.remove(taskId));
    }

    private void invalidate(RuntimeMapping runtime) {
        if (runtime != null) {
            cache.asMap().keySet().removeIf(key -> key.runtime == runtime);
        }
    }

    // 估算字段、映射、命令及 Picker 辅助索引的权重，所有任务共享同一预算。
    private static int weight(List<TableGroupPicker> values) {
        long bytes = 256;
        for (TableGroupPicker value : values) {
            TableGroup group = value.getTableGroup();
            bytes += 4096L + 1024L * (size(group.getSourceTable().getColumn())
                    + size(group.getTargetTable().getColumn()) + size(group.getFieldMapping()));
            if (group.getCommand() != null) {
                for (String sql : group.getCommand().values()) {
                    bytes += sql == null ? 0 : 2L * sql.length();
                }
            }
        }
        return (int) Math.min(bytes, Integer.MAX_VALUE);
    }

    private static int size(List<?> list) {
        return list == null ? 0 : list.size();
    }

    // 每次启动创建独立实例，旧任务的在途加载不会覆盖新任务。
    private static final class RuntimeMapping {
        final Mapping mapping;
        final Map<String, Integer> counts = new HashMap<>();

        RuntimeMapping(Mapping mapping) {
            this.mapping = mapping;
        }
    }

    private static final class SourceKey {
        final RuntimeMapping runtime;
        final String name;

        SourceKey(RuntimeMapping runtime, String name) {
            this.runtime = runtime;
            this.name = name;
        }

        @Override
        public int hashCode() {
            return 31 * System.identityHashCode(runtime) + name.hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof SourceKey)) {
                return false;
            }
            SourceKey other = (SourceKey) obj;
            return runtime == other.runtime && name.equals(other.name);
        }
    }
}
