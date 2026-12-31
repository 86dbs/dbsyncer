/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.parser.impl;

import org.dbsyncer.common.model.Result;
import org.dbsyncer.common.rsa.RsaManager;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.base.ConnectorFactory;
import org.dbsyncer.parser.ConnectorProfile;
import org.dbsyncer.parser.ParserComponent;
import org.dbsyncer.parser.ParserException;
import org.dbsyncer.parser.SystemConfigProfile;
import org.dbsyncer.parser.model.Connector;
import org.dbsyncer.parser.model.FieldMapping;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.Picker;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.parser.util.ConvertUtil;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.plugin.PluginFactory;
import org.dbsyncer.plugin.enums.ProcessEnum;
import org.dbsyncer.sdk.config.CommandConfig;
import org.dbsyncer.sdk.connector.ConnectorInstance;
import org.dbsyncer.sdk.connector.DefaultConnectorServiceContext;
import org.dbsyncer.sdk.connector.FullPluginContext;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.model.ConnectorConfig;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.Filter;
import org.dbsyncer.sdk.model.MetaInfo;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.Task;
import org.dbsyncer.sdk.model.ValidateSyncTask;
import org.dbsyncer.sdk.plugin.PluginContext;
import org.dbsyncer.sdk.spi.ConnectorService;
import org.dbsyncer.sdk.spi.FullFlushService;
import org.dbsyncer.sdk.util.PrimaryKeyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2019/9/29 22:38
 */
@Component
public class ParserComponentImpl implements ParserComponent {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private ConnectorFactory connectorFactory;

    @Resource
    private PluginFactory pluginFactory;

    @Resource
    private SystemConfigProfile systemConfigProfile;

    @Resource
    private ConnectorProfile connectorProfile;

    @Resource
    private RsaManager rsaManager;

    @Resource
    private FullFlushService fullFlushService;

    @Override
    public List<MetaInfo> getMetaInfo(DefaultConnectorServiceContext context) {
        ConnectorInstance connectorInstance = requireInstance(context.getMappingId(), context.getConnectorId(),
                context.getCatalog(), context.getSchema(), context.getSuffix());
        return connectorFactory.getMetaInfo(connectorInstance, context);
    }

    @Override
    public Map<String, String> getCommand(Mapping mapping, TableGroup tableGroup) {
        return buildConnectorCommand(mapping.getId(), mapping.getSourceConnectorId(), mapping.getTargetConnectorId(),
                mapping.getSourceDatabase(), mapping.getSourceSchema(), mapping.getTargetDatabase(), mapping.getTargetSchema(),
                mapping.isForceUpdate(), tableGroup);
    }

    @Override
    public Map<String, String> getCommand(ValidateSyncTask task, TableGroup tableGroup) {
        return buildConnectorCommand(task.getId(), task.getSourceConnectorId(), task.getTargetConnectorId(),
                task.getSourceDatabase(), task.getSourceSchema(), task.getTargetDatabase(), task.getTargetSchema(), true, tableGroup);
    }

    /**
     * 根据驱动/任务 id 与表组构建连接器命令
     */
    private Map<String, String> buildConnectorCommand(String mappingId, String sourceConnectorId, String targetConnectorId,
                                                      String sourceDatabase, String sourceSchema, String targetDatabase,
                                                      String targetSchema, boolean forceUpdate, TableGroup tableGroup) {
        ConnectorConfig sConnConfig = getConnectorConfig(sourceConnectorId);
        ConnectorConfig tConnConfig = getConnectorConfig(targetConnectorId);
        Table sourceTable = tableGroup.getSourceTable();
        Table targetTable = tableGroup.getTargetTable();
        Table sTable = sourceTable.clone().setColumn(new ArrayList<>());
        Table tTable = targetTable.clone().setColumn(new ArrayList<>());
        List<FieldMapping> fieldMapping = tableGroup.getFieldMapping();
        List<Filter> targetFilter = getTargetFilter(tableGroup, fieldMapping);
        if (!CollectionUtils.isEmpty(fieldMapping)) {
            fieldMapping.forEach(m -> {
                if (null != m.getSource()) {
                    sTable.getColumn().add(m.getSource());
                }
                if (null != m.getTarget()) {
                    tTable.getColumn().add(m.getTarget());
                }
            });
        }
        ConnectorInstance sourceInstance = requireInstance(mappingId, sourceConnectorId, sourceDatabase, sourceSchema,
                ConnectorInstanceUtil.SOURCE_SUFFIX);
        ConnectorInstance targetInstance = requireInstance(mappingId, targetConnectorId, targetDatabase, targetSchema,
                ConnectorInstanceUtil.TARGET_SUFFIX);
        final CommandConfig sourceConfig = new CommandConfig(sConnConfig.getConnectorType(), sourceSchema, sTable, sourceInstance, tableGroup.getFilter());
        sourceConfig.setCatalog(sourceDatabase);
        final CommandConfig targetConfig = new CommandConfig(tConnConfig.getConnectorType(), targetSchema, tTable, targetInstance, targetFilter);
        targetConfig.setCatalog(targetDatabase);
        targetConfig.setForceUpdate(forceUpdate);
        return connectorFactory.getCommand(sourceConfig, targetConfig);
    }

    @Override
    public void execute(Task task, Mapping mapping, TableGroup tableGroup, Executor executor) {
        final String taskId = task.getId();
        final String sourceConnectorId = mapping.getSourceConnectorId();
        final String targetConnectorId = mapping.getTargetConnectorId();

        ConnectorConfig sConfig = getConnectorConfig(sourceConnectorId);
        Assert.notNull(sConfig, "数据源配置不能为空.");
        ConnectorConfig tConfig = getConnectorConfig(targetConnectorId);
        Assert.notNull(tConfig, "目标源配置不能为空.");
        TableGroup group = PickerUtil.mergeTableGroupConfig(mapping, tableGroup);
        Map<String, String> command = group.getCommand();
        Assert.notEmpty(command, "执行命令不能为空.");
        List<FieldMapping> fieldMapping = group.getFieldMapping();
        String sTableName = group.getSourceTable().getName();
        String tTableName = group.getTargetTable().getName();
        Assert.notEmpty(fieldMapping, String.format("数据源表[%s]同步到目标源表[%s], 映射关系不能为空.", sTableName, tTableName));
        // 获取同步字段
        Picker picker = new Picker(group);
        // 游标分页时使用与构建 QUERY_CURSOR 一致的主键列表，避免 findTablePrimaryKeys 返回表上未参与游标的主键（如 id）导致 getLastCursors 多取游标值、参数个数与 SQL 占位符不一致
        boolean enableCursor = StringUtil.isNotBlank(command.get(ConnectorConstant.OPERTION_QUERY_CURSOR));
        List<String> primaryKeys = getPrimaryKeysForCursor(command, group.getSourceTable(), enableCursor);
        final FullPluginContext context = new FullPluginContext();

        context.setSourceConnectorInstance(requireInstance(mapping.getId(), sourceConnectorId, mapping.getSourceDatabase(),
                mapping.getSourceSchema(), ConnectorInstanceUtil.SOURCE_SUFFIX));
        context.setTargetConnectorInstance(requireInstance(mapping.getId(), targetConnectorId, mapping.getTargetDatabase(),
                mapping.getTargetSchema(), ConnectorInstanceUtil.TARGET_SUFFIX));
        context.setEvent(ConnectorConstant.OPERTION_INSERT);
        context.setCommand(command);
        context.setBatchSize(mapping.getBatchNum());
        context.setPlugin(group.getPlugin());
        context.setPluginExtInfo(group.getPluginExtInfo());
        context.setForceUpdate(mapping.isForceUpdate());
        context.setSourceTable(group.getSourceTable());
        context.setTargetTable(group.getTargetTable());
        context.setTargetFields(picker.getTargetFields());
        context.setSupportedCursor(enableCursor);
        context.setPageSize(mapping.getReadNum());
        setRsaConfig(context);
        ConnectorService sourceConnector = connectorFactory.getConnectorService(context.getSourceConnectorInstance().getConfig());
        ConnectorService targetConnector = connectorFactory.getConnectorService(context.getTargetConnectorInstance().getConfig());
        picker.setSourceResolver(sourceConnector.getSchemaResolver());
        Map<String, Field> targetFieldMap = picker.getTargetFieldMap();
        // 0、插件前置处理
        pluginFactory.process(context, ProcessEnum.BEFORE);

        for (; ; ) {
            if (!task.isRunning()) {
                logger.warn("任务被中止:{}", taskId);
                break;
            }

            // 1、获取数据源数据
            context.setArgs(new ArrayList<>());
            context.setCursors(task.getCursors());
            context.setPageIndex(task.getPageIndex());
            Result reader = connectorFactory.reader(context);
            List<Map> source = reader.getSuccessData();
            if (CollectionUtils.isEmpty(source)) {
                logger.info("完成全量同步任务:{}, [{}] >> [{}]", taskId, sTableName, tTableName);
                break;
            }
            // 分页 SQL 无结束上界，本页可能越过 endCursors；必须先截断再写，否则 success 会超过片预算
            source = PrimaryKeyUtil.trimToEndInclusive(source, primaryKeys, task.getEndCursors());
            if (CollectionUtils.isEmpty(source)) {
                break;
            }
            boolean hitEnd = PrimaryKeyUtil.reachedEnd(PrimaryKeyUtil.getLastCursors(source, primaryKeys), task.getEndCursors());

            // 2、映射字段
            List<Map> target = picker.pickTargetData(source);

            // 3、参数转换
            ConvertUtil.convert(group.getConvert(), target);

            // 4、插件转换
            context.setSourceList(source);
            context.setTargetList(target);
            pluginFactory.process(context, ProcessEnum.CONVERT);

            // 5、写入目标源
            Result result = writeBatch(context, executor);

            // 6、更新结果
            task.setPageIndex(task.getPageIndex() + 1);
            task.setCursors(PrimaryKeyUtil.getLastCursors(source, primaryKeys));
            result.setTableGroupId(tableGroup.getId());
            result.setTargetTableGroupName(tTableName);
            fullFlushService.flush(task, result, targetConnector.getSchemaResolver(), targetFieldMap);
            // 7、同步完成后通知插件做后置处理
            pluginFactory.process(context, ProcessEnum.AFTER);

            // 8、释放本批数据引用，避免 context 长期持有大 List（如 10000 条），减轻 LinkedList 保留内存
            if (context.getSourceList() != null) {
                context.getSourceList().clear();
            }
            if (context.getTargetList() != null) {
                context.getTargetList().clear();
            }
            if (hitEnd) {
                break;
            }
        }
    }

    @Override
    public Result writeBatch(PluginContext context, Executor executor) {
        Result result = new Result();
        // 终止同步数据到目标源库
        if (context.isTerminated()) {
            result.getSuccessData().addAll(context.getTargetList());
            return result;
        }

        int batchSize = context.getBatchSize();
        List<Map> targetList = context.getTargetList();
        int total = targetList.size();
        // 单次任务
        if (batchSize <= 0 || total <= batchSize) {
            return connectorFactory.writer(context);
        }

        // 仅提交一次。即使中途提交失败，也必须等待在途写入退出才能释放上下文。
        List<CompletableFuture<Void>> writes = new ArrayList<>();
        Iterator<Map> rows = targetList.iterator();
        try {
            while (rows.hasNext()) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new ParserException("批量写入提交已中断");
                }
                List<Map> batch = new ArrayList<>(batchSize);
                while (rows.hasNext() && batch.size() < batchSize) {
                    batch.add(rows.next());
                }
                PluginContext child = (PluginContext) context.clone();
                child.setTargetList(batch);
                writes.add(CompletableFuture.runAsync(() -> {
                    Result written = connectorFactory.writer(child);
                    result.addSuccessData(written.getSuccessData());
                    result.addFailData(written.getFailData());
                    result.getError().append(written.getError());
                }, executor));
            }
        } catch (CloneNotSupportedException | RuntimeException e) {
            awaitWrites(writes, e);
            throw new ParserException("提交写入批次失败", e);
        }
        awaitWrites(writes, null);
        if (Thread.currentThread().isInterrupted()) {
            throw new ParserException("等待批量写入时中断");
        }
        return result;
    }

    private void awaitWrites(List<CompletableFuture<Void>> writes, Throwable submissionFailure) {
        try {
            // join 等全部子批次完成并保留中断状态，异常不能作为正常写入结果返回。
            CompletableFuture.allOf(writes.toArray(new CompletableFuture<?>[0])).join();
        } catch (CompletionException e) {
            if (submissionFailure == null) {
                throw new ParserException("子批次写入失败", e.getCause());
            }
            submissionFailure.addSuppressed(e);
        }
    }

    private void setRsaConfig(FullPluginContext context) {
        if (systemConfigProfile.getSystemConfig().isEnableOpenAPI()) {
            context.setRsaManager(rsaManager);
            context.setRsaConfig(systemConfigProfile.getSystemConfig().getRsaConfig());
        }
    }

    /**
     * 游标分页时使用与构建 QUERY_CURSOR 一致的主键列表；非游标或未配置时使用表主键。
     * 避免 findTablePrimaryKeys(sourceTable) 返回表上全部主键（含未参与游标的 id）导致 getLastCursors 多取游标值、参数与 SQL 占位符不一致。
     *
     * @param command      执行命令（含 CURSOR_PK_NAMES 时表示游标实际使用的主键）
     * @param sourceTable  源表
     * @param enableCursor 是否支持游标
     * @return 用于 getLastCursors 的主键名列表
     */
    private List<String> getPrimaryKeysForCursor(Map<String, String> command, Table sourceTable, boolean enableCursor) {
        if (enableCursor) {
            String cursorPkNames = command.get(ConnectorConstant.CURSOR_PK_NAMES);
            if (StringUtil.isNotBlank(cursorPkNames)) {
                return Arrays.stream(cursorPkNames.split(StringUtil.COMMA)).map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
            }
        }
        // 不支持游标查询，或非结构化连接器场景
        return PrimaryKeyUtil.findTablePrimaryKeys(sourceTable);
    }

    /**
     * 获取连接配置
     */
    private ConnectorConfig getConnectorConfig(String connectorId) {
        return connectorProfile.getConnector(connectorId).getConfig();
    }

    /**
     * 获取任务级连接，池中没有时按配置建连。
     *
     * @param uniqueId    任务 ID
     * @param connectorId 连接器 ID
     * @param catalog     目录
     * @param schema      模式
     * @param suffix      源/目标后缀
     * @return 连接实例
     */
    private ConnectorInstance requireInstance(String uniqueId, String connectorId, String catalog, String schema, String suffix) {
        String instanceId = ConnectorInstanceUtil.buildConnectorInstanceId(uniqueId, connectorId, suffix);
        if (connectorFactory.contains(instanceId)) {
            return connectorFactory.connect(instanceId);
        }
        Connector connector = connectorProfile.getConnector(connectorId);
        Assert.notNull(connector, "连接器不存在");
        return connectorFactory.connect(instanceId, connector.getConfig(), catalog, schema);
    }

    /**
     * 根据源条件 组装目标表条件
     */
    private static List<Filter> getTargetFilter(TableGroup tableGroup, List<FieldMapping> fieldMapping) {
        List<Filter> filter = tableGroup.getFilter();
        List<Filter> targetFilter = new ArrayList<>();
        if (!CollectionUtils.isEmpty(filter)) {
            filter.forEach(f -> {
                Field matchedField = fieldMapping.stream()
                        .filter(m -> m.getSource().getName().equals(f.getName()))
                        .map(FieldMapping::getTarget)                 // 获取目标字段
                        .findFirst()
                        .orElse(null);
                if (matchedField != null) {
                    Filter tmp = new Filter();
                    tmp.setName(matchedField.getName());
                    tmp.setFilter(f.getFilter());
                    tmp.setValue(f.getValue());
                    tmp.setOperation(f.getOperation());
                    targetFilter.add(tmp);
                }
            });
        }
        return targetFilter;
    }

}