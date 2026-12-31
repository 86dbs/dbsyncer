/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.parser.impl;

import org.dbsyncer.common.enums.TaskLevelEnum;
import org.dbsyncer.common.model.Paging;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.NumberUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.common.util.TaskSplitUtil;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.TaskDetailMetaProfile;
import org.dbsyncer.parser.TaskMetaProfile;
import org.dbsyncer.parser.enums.CommandEnum;
import org.dbsyncer.parser.model.Meta;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConfigModelUtil;
import org.dbsyncer.parser.util.SqlResultRowUtil;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.enums.FilterEnum;
import org.dbsyncer.sdk.enums.OperationEnum;
import org.dbsyncer.sdk.enums.SortEnum;
import org.dbsyncer.sdk.enums.StorageEnum;
import org.dbsyncer.sdk.filter.BooleanFilter;
import org.dbsyncer.sdk.filter.Query;
import org.dbsyncer.sdk.filter.impl.StringFilter;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.storage.ExecuteRequest;
import org.dbsyncer.sdk.storage.StorageService;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * {@link TableGroupProfile} 实现（dbsyncer_table_group）。
 *
 * @author wuji
 * @version 1.0.0
 */
@Component
public final class TableGroupProfileImpl implements TableGroupProfile {

    private static final String RESULT_SELECT_COLUMNS =
            "tg.ID AS tableGroupId, "
                    + "tg.SOURCE_TABLE AS sourceTable, tg.TARGET_TABLE AS targetTable, "
                    + "COALESCE(dm.SUCCESS, 0) AS successTotal, COALESCE(dm.FAIL, 0) AS failTotal, "
                    + "COALESCE(dm.UPDATE_TIME, tg.UPDATE_TIME) AS updateTime";

    private static final String RESULT_FROM_JOIN =
            " FROM dbsyncer_table_group tg "
                    + "LEFT JOIN dbsyncer_meta dm ON dm.TASK_ID = tg.ID AND dm.IS_TASK_DETAIL = 1 ";

    private static final String RESULT_ORDER_SQL =
            " ORDER BY COALESCE(dm.UPDATE_TIME, tg.UPDATE_TIME) DESC,"
                    + " COALESCE(dm.FAIL, 0) DESC,"
                    + " COALESCE(dm.SUCCESS, 0) DESC";

    private static final String[] RESULT_SELECT_ALIASES = {
            ConfigConstant.DATA_TABLE_GROUP_ID,
            ConfigConstant.TABLE_GROUP_SOURCE_TABLE,
            ConfigConstant.TABLE_GROUP_TARGET_TABLE,
            ConfigConstant.DATABASE_SYNC_DETAIL_SUCCESS_TOTAL,
            ConfigConstant.DATABASE_SYNC_DETAIL_FAIL_TOTAL,
            ConfigConstant.CONFIG_MODEL_UPDATE_TIME
    };

    @Resource
    private OperationTemplate operationTemplate;

    @Resource
    private StorageService storageService;

    @Resource
    private TaskMetaProfile taskMetaProfile;

    @Resource
    private TaskDetailMetaProfile taskDetailMetaProfile;

    @Resource
    private TableGroupProfile tableGroupProfile;

    @Override
    public String addTableGroup(TableGroup model) {
        String id = operationTemplate.execute(model, CommandEnum.OPR_ADD);
        addTableGroupDetailMeta(id);
        return id;
    }

    @Override
    public void addTableGroupBatch(List<TableGroup> models) {
        if (CollectionUtils.isEmpty(models)) {
            return;
        }
        TaskSplitUtil.split(models, ConfigConstant.PAGE_SIZE, batch -> {
            List<String> ids = operationTemplate.executeBatch(batch, CommandEnum.OPR_ADD);
            List<Meta> metas = new ArrayList<>(ids.size());
            long now = System.currentTimeMillis();
            for (String id : ids) {
                if (StringUtil.isBlank(id)) {
                    continue;
                }
                Meta meta = new Meta();
                // id 由 OperationTemplate ADD 统一生成雪花；taskId 关联 table_group.id
                meta.setTaskId(id);
                meta.setIsTaskDetail(TaskLevelEnum.TASK_DETAIL.getCode());
                meta.setCreateTime(now);
                meta.setUpdateTime(now);
                metas.add(meta);
            }
            if (!CollectionUtils.isEmpty(metas)) {
                taskMetaProfile.addMetaBatch(metas);
            }
        });
    }

    @Override
    public String editTableGroup(TableGroup model) {
        return operationTemplate.execute(model, CommandEnum.OPR_EDIT);
    }

    @Override
    public void editTableGroupBatch(List<TableGroup> models) {
        if (CollectionUtils.isEmpty(models)) {
            return;
        }
        TaskSplitUtil.split(models, ConfigConstant.PAGE_SIZE, batch ->
                operationTemplate.executeBatch(batch, CommandEnum.OPR_EDIT));
    }

    @Override
    public void removeTableGroup(String id) {
        removeTableGroupDetailMeta(id);
        storageService.remove(StorageEnum.TABLE_GROUP, id);
    }

    @Override
    public void removeTableGroupsByTaskId(String taskId) {
        if (StringUtil.isBlank(taskId)) {
            return;
        }
        // 删除表关联的meta
        tableGroupProfile.scanSummaries(taskId, tableGroups -> {
            List<String> groupIds = tableGroups.stream().map(TableGroup::getId).collect(Collectors.toList());
            // 批量删除表meta数据
            taskDetailMetaProfile.deleteMetaByTableGroupIds(groupIds);
        });

        Query deleteQuery = new Query();
        deleteQuery.setType(StorageEnum.TABLE_GROUP);
        deleteQuery.addFilter(ConfigConstant.TABLE_GROUP_TASK_ID, taskId);
        storageService.delete(deleteQuery);
    }

    @Override
    public TableGroup getTableGroup(String tableGroupId) {
        return operationTemplate.queryObject(TableGroup.class, tableGroupId);
    }

    @Override
    public Paging<TableGroup> queryTableGroup(String mappingId, String searchKey, int pageNum, int pageSize) {
        int safePageSize = pageSize > 0 ? pageSize : ConfigConstant.PAGE_SIZE;
        int safePageNum = Math.max(pageNum, 1);
        if (StringUtil.isBlank(mappingId)) {
            return new Paging<>(safePageNum, safePageSize);
        }
        Query query = new Query(safePageNum, safePageSize);
        query.setType(StorageEnum.TABLE_GROUP);
        query.addOrderBy(ConfigConstant.TABLE_GROUP_SORT_INDEX, SortEnum.DESC);
        if (StringUtil.isBlank(searchKey)) {
            query.addFilter(ConfigConstant.TABLE_GROUP_TASK_ID, mappingId);
        } else {
            BooleanFilter root = new BooleanFilter();
            BooleanFilter taskClause = new BooleanFilter();
            taskClause.add(new StringFilter(ConfigConstant.TABLE_GROUP_TASK_ID, FilterEnum.EQUAL, mappingId, false));
            BooleanFilter searchClause = new BooleanFilter();
            searchClause.add(new StringFilter(ConfigConstant.TABLE_GROUP_SOURCE_TABLE, FilterEnum.LIKE, searchKey, false));
            searchClause.or(new StringFilter(ConfigConstant.TABLE_GROUP_TARGET_TABLE, FilterEnum.LIKE, searchKey, false));
            root.add(taskClause, OperationEnum.AND);
            root.add(searchClause, OperationEnum.AND);
            query.setBooleanFilter(root);
        }
        Paging paging = storageService.query(query);
        Paging<TableGroup> result = new Paging<>(safePageNum, safePageSize);
        if (paging == null) {
            return result;
        }
        result.setTotal(paging.getTotal());
        if (CollectionUtils.isEmpty(paging.getData())) {
            return result;
        }
        List<TableGroup> groups = new ArrayList<>(paging.getData().size());
        for (Object item : paging.getData()) {
            TableGroup group = ConfigModelUtil.parseFromRow((Map) item, TableGroup.class);
            if (group != null) {
                groups.add(group);
            }
        }
        result.setData(groups);
        return result;
    }

    @Override
    public Paging queryTableGroupResults(String mappingId, String detailStatus, int pageNum, int pageSize) {
        Assert.hasText(mappingId, "同步任务ID不能为空");
        int safePageNum = Math.max(pageNum, 1);
        int safePageSize = pageSize > 0 ? pageSize : ConfigConstant.PAGE_SIZE;

        List<Object> args = new ArrayList<>();
        String where = buildTableGroupResultWhere(mappingId, detailStatus, args);
        long total = queryTableGroupResultCount(where, args);
        Paging paging = new Paging(safePageNum, safePageSize);
        paging.setTotal(total);
        if (total <= 0) {
            paging.setData(Collections.emptyList());
            return paging;
        }
        String sql = "SELECT " + RESULT_SELECT_COLUMNS + RESULT_FROM_JOIN + where + RESULT_ORDER_SQL;
        List<Map<String, Object>> rows = storageService.queryList(
                ExecuteRequest.of(sql, args.toArray()).page(safePageNum, safePageSize));
        List<Map<String, Object>> data = new ArrayList<>(rows == null ? 0 : rows.size());
        if (!CollectionUtils.isEmpty(rows)) {
            for (Map<String, Object> row : rows) {
                data.add(SqlResultRowUtil.toAliasRow(row, RESULT_SELECT_ALIASES));
            }
        }
        paging.setData(data);
        return paging;
    }

    private String buildTableGroupResultWhere(String mappingId, String detailStatus, List<Object> args) {
        StringBuilder where = new StringBuilder("WHERE tg.TASK_ID = ? ");
        args.add(mappingId);
        if (StringUtil.equals("fail", detailStatus)) {
            where.append("AND COALESCE(dm.FAIL, 0) > 0 ");
        } else if (StringUtil.equals("success", detailStatus)) {
            where.append("AND COALESCE(dm.FAIL, 0) = 0 ");
        }
        return where.toString();
    }

    private long queryTableGroupResultCount(String where, List<Object> args) {
        String sql = "SELECT COUNT(1) AS cnt " + RESULT_FROM_JOIN + where;
        List<Map<String, Object>> rows = storageService.queryList(ExecuteRequest.of(sql, args.toArray()));
        if (CollectionUtils.isEmpty(rows)) {
            return 0L;
        }
        Object cnt = rows.get(0).get("cnt");
        if (cnt == null) {
            cnt = rows.get(0).values().iterator().next();
        }
        return NumberUtil.toLong(String.valueOf(cnt));
    }

    @Override
    public void pageScanTableGroups(String mappingId, int pageSize, Consumer<List<TableGroup>> pageConsumer) {
        if (StringUtil.isBlank(mappingId) || pageConsumer == null) {
            return;
        }
        int size = pageSize > 0 ? pageSize : ConfigConstant.PAGE_SIZE;
        TableGroup after = null;
        while (true) {
            List<TableGroup> page = loadTaskPage(mappingId, after, size);
            if (page.isEmpty()) {
                return;
            }
            int count = page.size();
            TableGroup last = page.get(count - 1);
            after = new TableGroup();
            after.setIndex(last.getIndex());
            after.setId(last.getId());
            pageConsumer.accept(page);
            if (count < size) {
                return;
            }
        }
    }

    @Override
    public List<TableGroup> listTableGroupsBySql(ExecuteRequest query) {
        if (query == null) {
            return Collections.emptyList();
        }
        List<Map<String, Object>> rows = storageService.queryList(query);
        if (CollectionUtils.isEmpty(rows)) {
            return Collections.emptyList();
        }
        List<TableGroup> result = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            TableGroup group = ConfigModelUtil.parseFromRow(row, TableGroup.class);
            if (group != null) {
                result.add(group);
            }
        }
        return result;
    }

    private static final String GROUP_SELECT = "SELECT ID AS id, SORT_INDEX AS sortIndex, JSON AS json FROM dbsyncer_table_group WHERE TASK_ID=?";
    // H2 要求 ORDER BY 与索引前缀一致，并需要独立范围条件定位深页。
    private static final String GROUP_ORDER = " ORDER BY TASK_ID DESC, SORT_INDEX DESC, ID DESC";
    private static final String SOURCE_ORDER = " ORDER BY TASK_ID DESC, SOURCE_TABLE DESC, SORT_INDEX DESC, ID DESC";
    private static final String AFTER = " AND SORT_INDEX<=? AND (SORT_INDEX<? OR ID<?)";

    @Override
    public List<TableGroup> loadSourcePage(String taskId, String source, int page, int size) {
        String sql = GROUP_SELECT + " AND SOURCE_TABLE=?" + SOURCE_ORDER;
        return loadRuntimePage(ExecuteRequest.of(sql, taskId, source).page(page, size));
    }

    @Override
    public List<TableGroup> loadTaskPage(String taskId, TableGroup after, int size) {
        ExecuteRequest request = after == null ? ExecuteRequest.of(GROUP_SELECT + GROUP_ORDER, taskId)
                : ExecuteRequest.of(GROUP_SELECT + AFTER + GROUP_ORDER,
                        taskId, after.getIndex(), after.getIndex(), after.getId());
        return loadRuntimePage(request.page(1, size));
    }

    @Override
    public void compactIndexes(String taskId) {
        List<String> ordered = new ArrayList<>();
        scanSummaries(taskId, page -> page.forEach(group -> ordered.add(group.getId())));
        loadSorted(taskId, ordered.toArray(new String[0]), (page, index) -> {
            List<TableGroup> dirty = new ArrayList<>();
            for (TableGroup group : page) {
                if (group.getIndex() != index) {
                    group.setIndex(index);
                    dirty.add(group);
                }
                index--;
            }
            editTableGroupBatch(dirty);
        });
    }

    @Override
    public void scanSorted(String taskId, String[] ids, BiConsumer<List<TableGroup>, Integer> consumer) {
        if (ids == null || ids.length == 0) {
            return;
        }
        validateIds(taskId, ids);
        loadSorted(taskId, ids, consumer);
    }

    private void loadSorted(String taskId, String[] ids, BiConsumer<List<TableGroup>, Integer> consumer) {
        // 排序号会边读边写，不能按旧排序号翻页。
        for (int start = 0; start < ids.length; start += 100) {
            int end = Math.min(start + 100, ids.length);
            Map<String, TableGroup> groups = new HashMap<>();
            for (TableGroup group : loadRuntimePage(idQuery(GROUP_SELECT, taskId, ids, start, end))) {
                groups.put(group.getId(), group);
            }
            List<TableGroup> page = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                TableGroup group = groups.get(ids[i]);
                Assert.notNull(group, "映射已变化，请刷新后重试");
                page.add(group);
            }
            consumer.accept(page, ids.length - start);
        }
    }

    private void validateIds(String taskId, String[] ids) {
        HashSet<String> seen = new HashSet<>();
        String sql = "SELECT ID AS id FROM dbsyncer_table_group WHERE TASK_ID=?";
        for (int start = 0; start < ids.length; start += 500) {
            int end = Math.min(start + 500, ids.length);
            List<Map<String, Object>> rows = storageService.queryList(idQuery(sql, taskId, ids, start, end));
            Assert.isTrue(rows.size() == end - start, "无效或重复的表映射");
            for (Map<String, Object> row : rows) {
                Assert.isTrue(seen.add(String.valueOf(row.get("id"))), "重复的表映射");
            }
            for (int i = start; i < end; i++) {
                Assert.isTrue(seen.contains(ids[i]), "无效的表映射");
            }
        }
    }

    private ExecuteRequest idQuery(String sql, String taskId, String[] ids, int start, int end) {
        int count = end - start;
        Object[] args = new Object[count + 1];
        args[0] = taskId;
        System.arraycopy(ids, start, args, 1, count);
        return ExecuteRequest.of(sql + " AND ID IN (" + String.join(",", Collections.nCopies(count, "?")) + ")", args);
    }

    @Override
    public void scanSummaries(String taskId, Consumer<List<TableGroup>> consumer) {
        String sql = "SELECT ID AS id, SORT_INDEX AS sortIndex, SOURCE_TOTAL AS sourceTotal,"
                + " SOURCE_CONNECTOR_ID AS srcId, TARGET_CONNECTOR_ID AS dstId,"
                + " SOURCE_DATABASE AS srcDb, TARGET_DATABASE AS dstDb,"
                + " SOURCE_SCHEMA AS srcSchema, TARGET_SCHEMA AS dstSchema,"
                + " SOURCE_TABLE AS src, TARGET_TABLE AS dst FROM dbsyncer_table_group WHERE TASK_ID=?";
        Map<String, Object> cursor = null;
        while (true) {
            List<Map<String, Object>> rows = storageService.queryList(cursorQuery(sql, taskId, cursor).page(1, 500));
            if (rows.isEmpty()) {
                return;
            }
            List<TableGroup> groups = new ArrayList<>(rows.size());
            for (Map<String, Object> row : rows) {
                TableGroup group = new TableGroup();
                group.setId((String) row.get("id"));
                group.setIndex(((Number) row.get("sortIndex")).intValue());
                Number total = (Number) row.get("sourceTotal");
                group.setSourceTotal(total == null ? 0 : total.longValue());
                group.setSourceConnectorId((String) row.get("srcId"));
                group.setTargetConnectorId((String) row.get("dstId"));
                group.setSourceDatabase((String) row.get("srcDb"));
                group.setTargetDatabase((String) row.get("dstDb"));
                group.setSourceSchema((String) row.get("srcSchema"));
                group.setTargetSchema((String) row.get("dstSchema"));
                Table source = new Table();
                source.setName((String) row.get("src"));
                group.setSourceTable(source);
                Table target = new Table();
                target.setName((String) row.get("dst"));
                group.setTargetTable(target);
                groups.add(group);
            }
            consumer.accept(groups);
            cursor = rows.get(rows.size() - 1);
            if (rows.size() < 500) {
                return;
            }
        }
    }

    private ExecuteRequest cursorQuery(String sql, String taskId, Map<String, Object> cursor) {
        if (cursor == null) {
            return ExecuteRequest.of(sql + GROUP_ORDER, taskId);
        }
        return ExecuteRequest.of(sql + AFTER + GROUP_ORDER,
                taskId, cursor.get("sortIndex"), cursor.get("sortIndex"), cursor.get("id"));
    }

    @Override
    public void scanRoutes(String taskId, int count, Consumer<Table> consumer) {
        // 类型和自定义主表只存在 JSON 中。仅反序列化路由字段，跳过列、转换和命令。
        Map<String, Object> cursor = null;
        for (int remaining = count; remaining > 0;) {
            int size = Math.min(100, remaining);
            ExecuteRequest request = cursorQuery(GROUP_SELECT, taskId, cursor);
            List<Map<String, Object>> rows = storageService.queryList(request.page(1, size));
            Assert.state(rows.size() == size, "任务表映射已变化：" + taskId);
            for (Map<String, Object> row : rows) {
                RouteProjection route = ConfigModelUtil.parseFromRow(row, RouteProjection.class);
                Assert.state(route != null && route.sourceTable != null, "无效的源表路由");
                Table table = new Table();
                table.setName(route.sourceTable.name);
                table.setType(route.sourceTable.type);
                if (route.sourceTable.extInfo != null) {
                    table.setExtInfo(route.sourceTable.extInfo);
                }
                consumer.accept(table);
            }
            cursor = rows.get(size - 1);
            remaining -= size;
        }
    }

    public static final class RouteProjection {
        public SourceProjection sourceTable;
    }

    public static final class SourceProjection {
        public String name;
        public String type;
        public Properties extInfo;
    }

    private List<TableGroup> loadRuntimePage(ExecuteRequest request) {
        List<Map<String, Object>> rows = storageService.queryList(request);
        List<TableGroup> groups = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            TableGroup group = ConfigModelUtil.parseFromRow(row, TableGroup.class);
            Assert.state(group != null && group.getSourceTable() != null, "无效的运行时表映射");
            // 游标以存储列为准，兼容历史配置 JSON 中未同步的排序号。
            group.setId((String) row.get("id"));
            group.setIndex(((Number) row.get("sortIndex")).intValue());
            groups.add(group);
        }
        return groups;
    }

    @Override
    public int getTableGroupCount(String mappingId) {
        if (StringUtil.isBlank(mappingId)) {
            return 0;
        }
        Query condition = new Query();
        condition.addFilter(ConfigConstant.TABLE_GROUP_TASK_ID, mappingId);
        return operationTemplate.count(StorageEnum.TABLE_GROUP, condition);
    }

    @Override
    public boolean existTableGroup(String taskId, String sourceTable, String targetTable) {
        if (StringUtil.isBlank(taskId) || StringUtil.isBlank(sourceTable) || StringUtil.isBlank(targetTable)) {
            return false;
        }
        Query condition = new Query();
        condition.addFilter(ConfigConstant.TABLE_GROUP_TASK_ID, taskId);
        condition.addFilter(ConfigConstant.TABLE_GROUP_SOURCE_TABLE, sourceTable);
        condition.addFilter(ConfigConstant.TABLE_GROUP_TARGET_TABLE, targetTable);
        return operationTemplate.count(StorageEnum.TABLE_GROUP, condition) > 0;
    }

    @Override
    public Map.Entry<String, String> findExistingTablePair(String taskId, String[] sources, String[] targets) {
        Assert.isTrue(sources.length == targets.length, "数据源表和目标源表关系必须为一组");
        // 仅查表名，按完整关系配对，不能对两列分别使用 IN。
        final int batchSize = 500;
        for (int start = 0; start < sources.length; start += batchSize) {
            int count = Math.min(batchSize, sources.length - start);
            Object[] args = new Object[1 + count * 2];
            args[0] = taskId;
            for (int i = 0; i < count; i++) {
                args[1 + i * 2] = sources[start + i];
                args[2 + i * 2] = targets[start + i];
            }
            String sql = "SELECT SOURCE_TABLE AS src, TARGET_TABLE AS dst FROM dbsyncer_table_group"
                    + " WHERE TASK_ID=? AND (SOURCE_TABLE, TARGET_TABLE) IN ("
                    + String.join(",", Collections.nCopies(count, "(?,?)")) + ") LIMIT 1";
            List<Map<String, Object>> rows = storageService.queryList(ExecuteRequest.of(sql, args));
            if (!rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                return new AbstractMap.SimpleImmutableEntry<>((String) row.get("src"), (String) row.get("dst"));
            }
        }
        return null;
    }

    private void addTableGroupDetailMeta(String tableGroupId) {
        if (StringUtil.isBlank(tableGroupId)) {
            return;
        }
        Meta existing = taskMetaProfile.getMetaDetail(tableGroupId);
        if (existing != null) {
            return;
        }
        Meta meta = new Meta();
        meta.setTaskId(tableGroupId);
        meta.setIsTaskDetail(TaskLevelEnum.TASK_DETAIL.getCode());
        long now = System.currentTimeMillis();
        meta.setCreateTime(now);
        meta.setUpdateTime(now);
        taskMetaProfile.addMeta(meta);
    }

    @Override
    public void addTableGroupBatchWithoutMeta(List<TableGroup> models) {
        if (CollectionUtils.isEmpty(models)) {
            return;
        }
        long now = System.currentTimeMillis();
        for (TableGroup model : models) {
            if (model == null) {
                continue;
            }
            // 配置包 NDJSON 可能缺 createTime/updateTime，库列 NOT NULL
            if (model.getCreateTime() == null) {
                model.setCreateTime(now);
            }
            if (model.getUpdateTime() == null) {
                model.setUpdateTime(now);
            }
        }
        TaskSplitUtil.split(models, ConfigConstant.PAGE_SIZE, batch ->
                operationTemplate.executeBatch(batch, CommandEnum.OPR_ADD));
    }

    @Override
    public int countTableGroups() {
        return operationTemplate.count(StorageEnum.TABLE_GROUP, null);
    }

    @Override
    public void pageScanTableGroupsByTaskId(Consumer<TableGroup> consumer) {
        if (consumer == null) {
            return;
        }
        Query query = new Query();
        query.setType(StorageEnum.TABLE_GROUP);
        query.setPageSize(ConfigConstant.PAGE_SIZE);
        query.addOrderBy(ConfigConstant.TABLE_GROUP_TASK_ID, SortEnum.ASC);
        while (true) {
            Paging paging = storageService.query(query);
            if (paging == null || CollectionUtils.isEmpty(paging.getData())) {
                break;
            }
            List<Map> data = (List<Map>) paging.getData();
            for (Map row : data) {
                TableGroup tg = ConfigModelUtil.parseFromRow(row, TableGroup.class);
                if (tg != null && StringUtil.isNotBlank(tg.getTaskId())) {
                    consumer.accept(tg);
                }
            }
            query.setPageNum(query.getPageNum() + 1);
        }
    }

    private void removeTableGroupDetailMeta(String tableGroupId) {
        if (StringUtil.isBlank(tableGroupId)) {
            return;
        }
        Meta byRef = taskMetaProfile.getMetaDetail(tableGroupId);
        if (byRef != null && StringUtil.isNotBlank(byRef.getId())) {
            taskMetaProfile.removeMeta(byRef.getId());
        }
    }

}
