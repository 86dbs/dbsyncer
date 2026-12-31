/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.biz.checker.impl.tablegroup;

import org.dbsyncer.biz.BizException;
import org.dbsyncer.biz.MappingTableCatalog;
import org.dbsyncer.biz.RepeatedTableGroupException;
import org.dbsyncer.biz.checker.AbstractChecker;
import org.dbsyncer.common.model.ConfigModel;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.JsonUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.parser.MappingProfile;
import org.dbsyncer.parser.ParserComponent;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.model.FieldMapping;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.parser.util.ConnectorServiceContextUtil;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.sdk.connector.DefaultConnectorServiceContext;
import org.dbsyncer.sdk.connector.database.CatalogQuery;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.MetaInfo;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.ValidateSyncTask;
import org.dbsyncer.sdk.util.PrimaryKeyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2020-01-08 15:17
 */
@Component
public class TableGroupChecker extends AbstractChecker {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private ParserComponent parserComponent;

    @Resource
    private MappingProfile mappingProfile;

    @Resource
    private TableGroupProfile tableGroupProfile;

    @Resource
    private MappingTableCatalog tableCatalog;

    @Override
    public ConfigModel checkAddConfigModel(Map<String, String> params) {
        return checkAddConfigModel(params, false);
    }

    /** 自动匹配已经从两端目录确认表名和类型，仍需校验重复关系、字段及主键。 */
    public TableGroup checkAddConfigModel(Map<String, String> params, boolean matched) {
        return buildTableGroup(params, matched, false);
    }

    protected TableGroup buildTableGroup(Map<String, String> params, boolean matched, boolean pairsChecked) {
        logger.debug("mappingId={}, sourceTable={}, targetTable={}", params.get("mappingId"), params.get("sourceTable"), params.get("targetTable"));
        String mappingId = params.get("mappingId");
        String sourceTable = params.get("sourceTable");
        String targetTable = params.get("targetTable");
        String sourceType = params.get("sourceType");
        String targetType = params.get("targetType");
        String sourceTablePK = params.get("sourceTablePK");
        String targetTablePK = params.get("targetTablePK");
        String fieldMappings = params.get("fieldMappings");
        Assert.hasText(mappingId, "tableGroup mappingId is empty.");
        Assert.hasText(sourceTable, "tableGroup sourceTable is empty.");
        Assert.hasText(targetTable, "tableGroup targetTable is empty.");
        Assert.hasText(sourceType, "tableGroup sourceType is empty.");
        Assert.hasText(targetType, "tableGroup targetType is empty.");
        Mapping mapping = mappingProfile.get(mappingId);
        Assert.notNull(mapping, "mapping can not be null.");

        if (!pairsChecked) {
            checkRepeatedTable(mappingId, sourceTable, targetTable);
        }

        // 获取连接器信息
        TableGroup tableGroup = new TableGroup();
        tableGroup.setTaskId(mappingId);
        Table source = matched && !isCustom(sourceType) ? physicalTable(sourceTable, sourceType) : resolveTable(
                ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, true),
                mapping.getSourceTable(), sourceTable, sourceType);
        Table target = matched && !isCustom(targetType) ? physicalTable(targetTable, targetType) : resolveTable(
                ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, false),
                mapping.getTargetTable(), targetTable, targetType);
        tableGroup.setSourceTable(updateTableColumn(mapping, ConnectorInstanceUtil.SOURCE_SUFFIX, sourceTablePK, source));
        tableGroup.setTargetTable(updateTableColumn(mapping, ConnectorInstanceUtil.TARGET_SUFFIX, targetTablePK, target));

        // 修改基本配置
        this.modifyConfigModel(tableGroup, params);

        // 匹配相似字段映射关系
        if (StringUtil.isNotBlank(fieldMappings)) {
            matchFieldMapping(tableGroup, fieldMappings);
        } else {
            matchFieldMapping(tableGroup);
        }

        // 合并配置
        mergeConfig(mapping, tableGroup);

        return tableGroup;
    }

    @Override
    public ConfigModel checkEditConfigModel(Map<String, String> params) {
        logger.info("params:{}", params);
        Assert.notEmpty(params, "TableGroupChecker check params is null.");
        String id = params.get(ConfigConstant.CONFIG_MODEL_ID);
        TableGroup tableGroup = tableGroupProfile.getTableGroup(id);
        Assert.notNull(tableGroup, "Can not find tableGroup.");
        Mapping mapping = mappingProfile.get(tableGroup.getTaskId());
        Assert.notNull(mapping, "mapping can not be null.");
        String fieldMappingJson = params.get("fieldMapping");
        Assert.hasText(fieldMappingJson, "TableGroupChecker check params fieldMapping is empty");

        // 修改基本配置
        this.modifyConfigModel(tableGroup, params);

        // 修改高级配置：过滤条件/转换配置/插件配置
        this.modifySuperConfigModel(tableGroup, params);

        // 字段映射关系
        setFieldMapping(tableGroup, fieldMappingJson);

        // 合并配置
        mergeConfig(mapping, tableGroup);

        return tableGroup;
    }

    /** 手动提交先整批查重，再加载字段；自动添加保留跳过已有关系的语义。 */
    public void checkSelectedGroups(Map<String, String> params, DefaultConnectorServiceContext source,
                                    DefaultConnectorServiceContext target, boolean skipRepeated,
                                    Consumer<TableGroup> writer) {
        Assert.hasText(params.get("sourceTable"), "请选择数据源表");
        Assert.hasText(params.get("targetTable"), "请选择目标源表");
        Selection sources = new Selection(params.get("sourceTable"));
        Selection targets = new Selection(params.get("targetTable"));
        Assert.isTrue(sources.size() == targets.size(), "数据源表和目标源表关系必须为一组");
        Selection sourceTypes = types(params.get("sourceTypes"), sources.size());
        Selection targetTypes = types(params.get("targetTypes"), targets.size());
        BitSet duplicates = duplicates(sources, targets, skipRepeated);

        // 先校验全部批次，避免最后一批才发现重复或表名错误时前面的映射已写入。
        for (int start = 0; start < sources.size(); start += CatalogQuery.BATCH_SIZE) {
            int end = Math.min(start + CatalogQuery.BATCH_SIZE, sources.size());
            String[] left = sources.slice(start, end);
            String[] right = targets.slice(start, end);
            if (!skipRepeated) {
                Map.Entry<String, String> duplicate = tableGroupProfile.findExistingTablePair(source.getMappingId(), left, right);
                if (duplicate != null) {
                    throw new RepeatedTableGroupException("映射关系已存在：" + duplicate.getKey() + " > " + duplicate.getValue());
                }
            }
            validateSelection(source, left, sourceTypes, params.get("sourceType"), start);
            validateSelection(target, right, targetTypes, params.get("targetType"), start);
        }
        for (int i = 0; i < sources.size(); i++) {
            if (duplicates.get(i)) {
                continue;
            }
            Map<String, String> item = new HashMap<>(params);
            item.put("sourceTable", sources.get(i));
            item.put("targetTable", targets.get(i));
            if (sourceTypes != null) {
                item.put("sourceType", sourceTypes.get(i));
            }
            if (targetTypes != null) {
                item.put("targetType", targetTypes.get(i));
            }
            TableGroup group;
            try {
                group = buildTableGroup(item, true, !skipRepeated);
            } catch (RepeatedTableGroupException e) {
                if (!skipRepeated) {
                    throw e;
                }
                continue;
            }
            writer.accept(group);
        }
    }

    private Selection types(String values, int size) {
        if (StringUtil.isBlank(values)) {
            return null;
        }
        Selection types = new Selection(values);
        Assert.isTrue(types.size() == size, "表名和表类型数量不一致");
        return types;
    }

    /** 只排序行号，按源、目标原文逐一比较；写入仍按用户选择顺序。 */
    private BitSet duplicates(Selection sources, Selection targets, boolean skipRepeated) {
        BitSet duplicates = new BitSet();
        Integer[] order = new Integer[sources.size()];
        for (int i = 0; i < order.length; i++) {
            order[i] = i;
        }
        Comparator<Integer> byPair = (a, b) -> {
            int result = sources.compare(a, b);
            return result == 0 ? targets.compare(a, b) : result;
        };
        Arrays.sort(order, byPair);
        for (int i = 1; i < order.length; i++) {
            int row = order[i];
            if (byPair.compare(order[i - 1], row) == 0) {
                if (!skipRepeated) {
                    throw new RepeatedTableGroupException("本次提交包含重复映射：" + sources.get(row) + " > " + targets.get(row));
                }
                duplicates.set(row);
            }
        }
        return duplicates;
    }

    private void validateSelection(DefaultConnectorServiceContext context, String[] names, Selection types,
                                   String defaultType, int start) {
        Set<String> physical = new HashSet<>();
        for (int i = 0; i < names.length; i++) {
            Assert.hasText(names[i], "表名称不能为空");
            String type = types == null ? defaultType : types.get(start + i);
            Assert.hasText(type, "表类型不能为空");
            if (!isCustom(type)) {
                physical.add(names[i]);
            }
        }
        Map<String, Table> resolved = tableCatalog.resolve(context, physical);
        for (int i = 0; i < names.length; i++) {
            String type = types == null ? defaultType : types.get(start + i);
            Table table = resolved.get(names[i]);
            if (!isCustom(type) && (table == null || !table.getType().equals(type))) {
                throw new BizException("表不存在或类型已变化，请刷新后重试：" + names[i]);
            }
        }
    }

    /** 仅保存原始请求中的分隔位置，避免同时复制数十万份表名和类型字符串。 */
    private static final class Selection {
        private final String text;
        private final int[] starts;

        private Selection(String text) {
            this.text = text;
            int count = 1;
            for (int i = 0; i < text.length(); i++) {
                if (text.charAt(i) == '|') {
                    count++;
                }
            }
            starts = new int[count + 1];
            for (int i = 1; i < count; i++) {
                starts[i] = text.indexOf('|', starts[i - 1]) + 1;
            }
            starts[count] = text.length() + 1;
        }

        private int size() {
            return starts.length - 1;
        }

        private String get(int row) {
            return text.substring(starts[row], starts[row + 1] - 1);
        }

        private String[] slice(int start, int end) {
            String[] values = new String[end - start];
            for (int i = start; i < end; i++) {
                values[i - start] = get(i);
            }
            return values;
        }

        private int compare(int a, int b) {
            int left = starts[a];
            int right = starts[b];
            int leftEnd = starts[a + 1] - 1;
            int rightEnd = starts[b + 1] - 1;
            while (left < leftEnd && right < rightEnd) {
                int diff = text.charAt(left++) - text.charAt(right++);
                if (diff != 0) {
                    return diff;
                }
            }
            return Integer.compare(leftEnd - left, rightEnd - right);
        }
    }

    protected boolean isCustom(String type) {
        return TableTypeEnum.SQL.getCode().equals(type) || TableTypeEnum.SEMI.getCode().equals(type);
    }

    protected Table physicalTable(String name, String type) {
        Table table = new Table();
        table.setName(name);
        table.setType(type);
        return table;
    }

    protected Table resolveTable(DefaultConnectorServiceContext context, List<Table> tables, String name, String type) {
        if (isCustom(type)) {
            Table custom = findTable(tables, name, type);
            return JsonUtil.jsonToObj(JsonUtil.objToJson(custom), Table.class);
        }
        Table table = tableCatalog.find(context, name, type);
        if (table == null) {
            throw new BizException("TableName not found.");
        }
        return table;
    }

    public Table findTable(List<Table> tables, String tableName, String type) {
        if (!CollectionUtils.isEmpty(tables)) {
            Optional<Table> first = tables.stream().filter(table->table.getName().equals(tableName) && table.getType().equals(type)).findFirst();
            if (first.isPresent()) {
                return first.get();
            }
        }
        throw new BizException("TableName not found.");
    }

    /**
     * 刷新表字段
     */
    public void refreshTableFields(TableGroup tableGroup) {
        Mapping mapping = mappingProfile.get(tableGroup.getTaskId());
        Assert.notNull(mapping, "mapping can not be null.");

        Table sourceTable = tableGroup.getSourceTable();
        Table targetTable = tableGroup.getTargetTable();
        List<String> sourceTablePks = sourceTable.getColumn().stream().filter(Field::isPk).map(Field::getName).collect(Collectors.toList());
        List<String> targetTablePks = targetTable.getColumn().stream().filter(Field::isPk).map(Field::getName).collect(Collectors.toList());
        updateTableColumn(mapping, ConnectorInstanceUtil.SOURCE_SUFFIX, StringUtil.join(sourceTablePks, ","), sourceTable);
        updateTableColumn(mapping, ConnectorInstanceUtil.TARGET_SUFFIX, StringUtil.join(targetTablePks, ","), targetTable);
    }

    public void mergeConfig(Mapping mapping, TableGroup tableGroup) {
        // 合并高级配置
        TableGroup group = PickerUtil.mergeTableGroupConfig(mapping, tableGroup);
        Map<String, String> command = parserComponent.getCommand(mapping, group);
        tableGroup.setCommand(command);
    }

    /**
     * 订正校验任务：合并任务级过滤等与表组配置后
     *
     * @param task       订正校验任务
     * @param tableGroup 已持久化的表组
     */
    public void mergeConfig(ValidateSyncTask task, TableGroup tableGroup) {
        TableGroup group = PickerUtil.mergeTableGroupConfig(task, tableGroup);
        Map<String, String> command = parserComponent.getCommand(task, group);
        tableGroup.setCommand(command);
    }

    private Table updateTableColumn(Mapping mapping, String suffix, String primaryKeyStr, Table table) {
        boolean isSource = StringUtil.equals(ConnectorInstanceUtil.SOURCE_SUFFIX, suffix);
        DefaultConnectorServiceContext context = ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, isSource);
        updateTableColumn(context, primaryKeyStr, table);
        return table;
    }

    public Table updateTableColumn(DefaultConnectorServiceContext context, String primaryKeyStr, Table table) {
        context.addTablePattern(table);
        List<MetaInfo> metaInfos = parserComponent.getMetaInfo(context);
        MetaInfo metaInfo = CollectionUtils.isEmpty(metaInfos) ? null : metaInfos.get(0);
        Assert.notNull(metaInfo, "无法获取连接器表信息");
        // 自定义主键
        if (StringUtil.isNotBlank(primaryKeyStr) && !CollectionUtils.isEmpty(metaInfo.getColumn())) {
            String[] pks = StringUtil.split(primaryKeyStr, StringUtil.COMMA);
            Arrays.stream(pks).forEach(pk-> {
                for (Field field : metaInfo.getColumn()) {
                    if (StringUtil.equalsIgnoreCase(field.getName(), pk)) {
                        field.setPk(true);
                        break;
                    }
                }
            });
        }
        table.setColumn(metaInfo.getColumn());
        return table;
    }

    public void checkRepeatedTable(String mappingId, String sourceTable, String targetTable) {
        if (tableGroupProfile.existTableGroup(mappingId, sourceTable, targetTable)) {
            final String error = String.format("映射关系已存在.%s > %s", sourceTable, targetTable);
            logger.error(error);
            throw new RepeatedTableGroupException(error);
        }
    }

    public void matchFieldMapping(TableGroup tableGroup) {
        List<Field> sCol = tableGroup.getSourceTable().getColumn();
        List<Field> tCol = tableGroup.getTargetTable().getColumn();
        if (CollectionUtils.isEmpty(sCol) || CollectionUtils.isEmpty(tCol)) {
            return;
        }

        Map<String, Field> m1 = new LinkedHashMap<>();
        Map<String, Field> m2 = new LinkedHashMap<>();
        shuffleColumn(sCol, m1);
        shuffleColumn(tCol, m2);

        // 模糊匹配相似字段
        AtomicBoolean existSourcePKFieldMapping = new AtomicBoolean();
        AtomicBoolean existTargetPKFieldMapping = new AtomicBoolean();
        m1.forEach((s, f1)->m2.computeIfPresent(s, (t, f2)-> {
            tableGroup.getFieldMapping().add(new FieldMapping(f1, f2));
            if (f1.isPk()) {
                existSourcePKFieldMapping.set(true);
            }
            if (f2.isPk()) {
                existTargetPKFieldMapping.set(true);
            }
            return f2;
        }));

        // 沒有主键映射关系，取第一个主键作为映射关系
        if (!existSourcePKFieldMapping.get() || !existTargetPKFieldMapping.get()) {
            List<String> sourceTablePrimaryKeys = PrimaryKeyUtil.findTablePrimaryKeys(tableGroup.getSourceTable());
            List<String> targetTablePrimaryKeys = PrimaryKeyUtil.findTablePrimaryKeys(tableGroup.getTargetTable());
            Assert.isTrue(!CollectionUtils.isEmpty(sourceTablePrimaryKeys) && !CollectionUtils.isEmpty(targetTablePrimaryKeys), "数据源表和目标源表必须包含主键.");
            String sPK = sourceTablePrimaryKeys.stream().findFirst().get().toUpperCase();
            String tPK = targetTablePrimaryKeys.stream().findFirst().get().toUpperCase();
            tableGroup.getFieldMapping().add(new FieldMapping(m1.get(sPK), m2.get(tPK)));
        }
    }

    public void matchFieldMapping(TableGroup tableGroup, String fieldMappings) {
        // A1|A2,B1|B2,|C2
        List<Field> sCol = tableGroup.getSourceTable().getColumn();
        List<Field> tCol = tableGroup.getTargetTable().getColumn();
        if (CollectionUtils.isEmpty(sCol) || CollectionUtils.isEmpty(tCol) || StringUtil.isBlank(fieldMappings)) {
            return;
        }

        Map<String, Field> sMap = sCol.stream().collect(Collectors.toMap(Field::getName, filed->filed));
        Map<String, Field> tMap = tCol.stream().collect(Collectors.toMap(Field::getName, filed->filed));
        List<FieldMapping> fieldMappingList = tableGroup.getFieldMapping();
        Set<String> exist = new HashSet<>();
        String[] fieldMapping = StringUtil.split(fieldMappings, StringUtil.COMMA);
        for (String mapping : fieldMapping) {
            String[] m = StringUtil.split(mapping, StringUtil.VERTICAL_LINE);
            if (m.length == 2) {
                String sName = m[0];
                String tName = m[1];
                if (!exist.contains(mapping) && sMap.containsKey(sName) && tMap.containsKey(tName)) {
                    fieldMappingList.add(new FieldMapping(sMap.get(sName), tMap.get(tName)));
                    exist.add(mapping);
                }
                continue;
            }

            // |C2,C3|
            if (m.length == 1) {
                String name = m[0];
                if (StringUtil.startsWith(mapping, StringUtil.VERTICAL_LINE)) {
                    if (!exist.contains(mapping)) {
                        tMap.computeIfPresent(name, (k, field)-> {
                            fieldMappingList.add(new FieldMapping(null, field));
                            exist.add(mapping);
                            return field;
                        });
                    }
                    continue;
                }
                if (!exist.contains(mapping)) {
                    sMap.computeIfPresent(name, (k, field)-> {
                        fieldMappingList.add(new FieldMapping(field, null));
                        exist.add(mapping);
                        return field;
                    });
                }
            }
        }
        exist.clear();
    }

    private void shuffleColumn(List<Field> col, Map<String, Field> map) {
        col.forEach(f->map.putIfAbsent(f.getName().toUpperCase(), f));
    }

    /**
     * 解析映射关系
     *
     * @param tableGroup
     * @param json       [{"source":"id","target":"id"}]
     * @return
     */
    public void setFieldMapping(TableGroup tableGroup, String json) {
        List<Map> mappings = JsonUtil.parseList(json);
        if (null == mappings) {
            throw new BizException("映射关系不能为空");
        }

        final Map<String, Field> sMap = PickerUtil.convert2Map(tableGroup.getSourceTable().getColumn());
        final Map<String, Field> tMap = PickerUtil.convert2Map(tableGroup.getTargetTable().getColumn());
        int length = mappings.size();
        List<FieldMapping> list = new ArrayList<>();
        Map row = null;
        Field s = null;
        Field t = null;
        for (int i = 0; i < length; i++) {
            row = mappings.get(i);
            s = sMap.get(row.get("source"));
            t = tMap.get(row.get("target"));
            if (null == s && null == t) {
                continue;
            }

            if (null != t) {
                t.setPk((Boolean) row.get("pk"));
            }
            list.add(new FieldMapping(s, t));
        }
        tableGroup.setFieldMapping(list);
    }

}