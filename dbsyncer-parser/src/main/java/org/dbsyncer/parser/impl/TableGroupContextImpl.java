/**
 * DBSyncer Copyright 2020-2025 All Rights Reserved.
 */
package org.dbsyncer.parser.impl;

import org.dbsyncer.parser.TableGroupContext;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.model.TableGroupPicker;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.sdk.model.Table;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * @author 穿云
 * @version 1.0.0
 * @date 2025-01-16 23:34
 */
public final class TableGroupContextImpl implements TableGroupContext {

    @Resource
    private TableGroupProfile tableGroupProfile;

    private final Map<String, Map<String, List<TableGroupPicker>>> tasks = new ConcurrentHashMap<>();

    @Override
    public void put(Mapping mapping, List<TableGroup> groups) {
        Map<String, List<TableGroupPicker>> index = new ConcurrentHashMap<>();
        groups.forEach(group -> add(index, mapping, group));
        tasks.put(mapping.getId(), index);
    }

    @Override
    public void register(Mapping mapping, int count, Consumer<Table> route) {
        Map<String, List<TableGroupPicker>> index = new ConcurrentHashMap<>();
        tableGroupProfile.scanTask(mapping.getId(), count, group -> {
            route.accept(group.getSourceTable());
            add(index, mapping, group);
        });
        // 扫描完成后再发布，避免读到部分映射。
        tasks.put(mapping.getId(), index);
    }

    private void add(Map<String, List<TableGroupPicker>> index, Mapping mapping, TableGroup group) {
        String source = group.getSourceTable().getName();
        index.computeIfAbsent(source, key -> new ArrayList<>(1)).add(build(mapping, group));
    }

    private TableGroupPicker build(Mapping mapping, TableGroup group) {
        return new TableGroupPicker(PickerUtil.mergeTableGroupConfig(mapping, group));
    }

    @Override
    public void update(Mapping mapping, List<TableGroup> groups) {
        Map<String, List<TableGroupPicker>> index = tasks.get(mapping.getId());
        if (index == null) {
            return;
        }
        // DDL 逐条更新，保留同一源表的其他目标映射和当前读者的快照。
        for (TableGroup group : groups) {
            index.computeIfPresent(group.getSourceTable().getName(), (name, current) -> {
                for (int i = 0; i < current.size(); i++) {
                    if (group.getId().equals(current.get(i).getTableGroup().getId())) {
                        List<TableGroupPicker> updated = new ArrayList<>(current);
                        updated.set(i, build(mapping, group));
                        return updated;
                    }
                }
                return current;
            });
        }
    }

    @Override
    public List<TableGroupPicker> getTableGroupPickers(String taskId, String tableName) {
        Map<String, List<TableGroupPicker>> index = tasks.get(taskId);
        List<TableGroupPicker> values = index == null ? null : index.get(tableName);
        return values == null ? Collections.emptyList() : Collections.unmodifiableList(values);
    }

    @Override
    public void clear(String taskId) {
        tasks.remove(taskId);
    }
}
