/**
 * DBSyncer Copyright 2020-2025 All Rights Reserved.
 */
package org.dbsyncer.parser;

import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.model.TableGroupPicker;
import org.dbsyncer.sdk.model.Table;

import java.util.List;
import java.util.function.Consumer;

/**
 * @Author 穿云
 * @Version 1.0.0
 * @Date 2025-01-16 23:48
 */
public interface TableGroupContext {

    /** 注册任务映射并按配置顺序提供源表路由。 */
    void register(Mapping mapping, int count, Consumer<Table> route);

    void update(Mapping mapping, List<TableGroup> tableGroups);

    List<TableGroupPicker> getTableGroupPickers(String taskId, String tableName);

    /** 获取当前任务实例的重试取消操作。没有重试等待的实现无需处理。 */
    default Runnable retryCancellation(String taskId) {
        return () -> { };
    }

    void clear(String taskId);
}
