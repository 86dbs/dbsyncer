/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.manager.impl;

import org.dbsyncer.common.config.IncrementRecoveryConfig;
import org.dbsyncer.common.enums.CommonTaskStatusEnum;
import org.dbsyncer.common.rsa.RsaManager;
import org.dbsyncer.common.scheduled.ScheduledTaskJob;
import org.dbsyncer.common.scheduled.ScheduledTaskService;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.base.ConnectorFactory;
import org.dbsyncer.manager.AbstractPuller;
import org.dbsyncer.manager.ManagerException;
import org.dbsyncer.parser.ConnectorProfile;
import org.dbsyncer.parser.LogService;
import org.dbsyncer.parser.LogType;
import org.dbsyncer.parser.SystemConfigProfile;
import org.dbsyncer.parser.TableGroupContext;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.TaskMetaProfile;
import org.dbsyncer.parser.consumer.ParserConsumer;
import org.dbsyncer.parser.enums.ParserEnum;
import org.dbsyncer.parser.event.RefreshOffsetEvent;
import org.dbsyncer.parser.model.Connector;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.Meta;
import org.dbsyncer.parser.model.Picker;
import org.dbsyncer.parser.model.SystemConfig;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.parser.util.FullTableProgressUtil;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.sdk.config.ListenerConfig;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.enums.ListenerTypeEnum;
import org.dbsyncer.sdk.enums.ModelEnum;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.listener.AbstractListener;
import org.dbsyncer.sdk.listener.AbstractQuartzListener;
import org.dbsyncer.sdk.listener.Listener;
import org.dbsyncer.sdk.model.ChangedOffset;
import org.dbsyncer.sdk.model.ConnectorConfig;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.TableGroupQuartzCommand;
import org.dbsyncer.sdk.spi.BufferActuatorRouterService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 增量同步
 *
 * @author AE86
 * @version 1.0.0
 * @date 2020-04-26 15:28
 */
@Component
public final class IncrementPuller extends AbstractPuller implements ApplicationListener<RefreshOffsetEvent>, ScheduledTaskJob {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private BufferActuatorRouterService bufferActuatorRouter;

    @Resource
    private ScheduledTaskService scheduledTaskService;

    @Resource
    private RsaManager rsaManager;

    @Resource
    private ConnectorFactory connectorFactory;

    @Resource
    private SystemConfigProfile systemConfigProfile;

    @Resource
    private ConnectorProfile connectorProfile;

    @Resource
    private TableGroupProfile tableGroupProfile;

    @Resource
    private TaskMetaProfile taskMetaProfile;

    @Resource
    private LogService logService;

    @Resource
    private TableGroupContext tableGroupContext;

    @Resource
    private IncrementRecoveryConfig incrementRecoveryConfig;

    @Resource
    private ParserConsumer parserConsumer;

    private final Map<String, Listener> map = new ConcurrentHashMap<>();

    @PostConstruct
    private void init() {
        scheduledTaskService.start(3000, this);
    }

    @Override
    public void start(Mapping mapping) {
        start(mapping, false);
    }

    @Override
    public void start(Mapping mapping, boolean autoRecovery) {
        final String mappingId = mapping.getId();
        Connector connector = connectorProfile.getConnector(mapping.getSourceConnectorId());
        Assert.notNull(connector, "连接器不能为空.");
        Connector targetConnector = connectorProfile.getConnector(mapping.getTargetConnectorId());
        Assert.notNull(targetConnector, "目标连接器不能为空.");
        Assert.isTrue(tableGroupProfile.getTableGroupCount(mappingId) > 0, "表映射关系不能为空，请先添加源表到目标表关系.");
        List<TableGroup> list = loadSortedTableGroups(mappingId);
        Meta meta = taskMetaProfile.getMeta(mappingId);
        Assert.notNull(meta, "Meta不能为空.");

        Thread worker = new Thread(() -> {
            try {
                Listener listener = map.computeIfAbsent(mappingId, k -> {
                    logger.info("开始增量同步：{}, {}", mappingId, mapping.getName());
                    long now = Instant.now().toEpochMilli();
                    meta.setStartTime(now);
                    meta.setUpdateTime(now);
                    taskMetaProfile.updateMeta(meta);
                    tableGroupContext.put(mapping, list);
                    return buildListener(mapping, connector, targetConnector, list, meta);
                });
                startListener(mapping, mappingId, listener, autoRecovery);
            } catch (Exception e) {
                close(mappingId);
                publishClosedEvent(mappingId);
                logService.log(LogType.TableGroupLog.INCREMENT_FAILED, String.format("启动驱动失败：[%s], %s", mapping.getName(), e.getMessage()));
                logger.error("运行异常，结束增量同步：{}", mappingId, e);
            }
        });
        worker.setName("increment-worker-" + mapping.getId());
        worker.setDaemon(false);
        worker.start();
    }

    /**
     * 启动监听。自动恢复（服务重启）时，为避免数据库晚于本服务启动导致 CDC 监听连接失败，
     * 按 {@link IncrementRecoveryConfig} 配置的次数与间隔重试；手动启动仅尝试一次。
     */
    private void startListener(Mapping mapping, String taskId, Listener listener, boolean autoRecovery) throws Exception {
        int maxAttempts = autoRecovery ? incrementRecoveryConfig.getRetryTimes() : 1;
        for (int i = 1; i <= maxAttempts; i++) {
            try {
                listener.start();
                if (i > 1) {
                    logger.info("增量同步重试启动成功，任务名称:{}, 第{}次", mapping.getName(), i);
                }
                return;
            } catch (Exception e) {
                // 最后一次仍失败，或等待期间任务已关闭，则不再重试
                if (i >= maxAttempts) {
                    throw e;
                }
                logger.error("增量同步启动失败，任务名称:{} {}ms后重试", mapping.getName(), incrementRecoveryConfig.getRetryInterval(), e);
                TimeUnit.MILLISECONDS.sleep(incrementRecoveryConfig.getRetryInterval());
                if (!map.containsKey(taskId)) {
                    logger.info("增量同步任务已关闭，终止重试：{}, {}", taskId, mapping.getName());
                    return;
                }
            }
        }
    }

    /**
     * 捕获并保存当前增量位点，同时重置全量进度（全量+增量模式使用）
     *
     * @param mapping 驱动
     */
    public void captureAndSaveOffset(Mapping mapping) {
        Connector connector = connectorProfile.getConnector(mapping.getSourceConnectorId());
        Assert.notNull(connector, "连接器不能为空.");
        Connector targetConnector = connectorProfile.getConnector(mapping.getTargetConnectorId());
        Assert.notNull(targetConnector, "目标连接器不能为空.");
        Assert.isTrue(tableGroupProfile.getTableGroupCount(mapping.getId()) > 0, "表映射关系不能为空，请先添加源表到目标表关系.");
        List<TableGroup> list = loadSortedTableGroups(mapping.getId());
        Meta meta = taskMetaProfile.getMeta(mapping.getId());
        Assert.notNull(meta, "Meta不能为空.");
        Listener listener = buildListener(mapping, connector, targetConnector, list, meta);
        Map<String, String> snapshot = meta.getSnapshot();
        snapshot.putAll(listener.captureSnapshot());
        snapshot.put(ParserEnum.FULL_INCREMENT_PHASE.getCode(), ModelEnum.FULL.getCode());
        snapshot.put(ParserEnum.PAGE_INDEX.getCode(), String.valueOf(ParserEnum.PAGE_INDEX.getDefaultValue()));
        snapshot.put(ParserEnum.CURSOR.getCode(), StringUtil.EMPTY);
        snapshot.put(ParserEnum.TABLE_GROUP_INDEX.getCode(), String.valueOf(ParserEnum.TABLE_GROUP_INDEX.getDefaultValue()));
        snapshot.remove(ParserEnum.TABLE_PROGRESS.getCode());
        FullTableProgressUtil.clearAll(taskMetaProfile, tableGroupProfile, mapping.getId());
        meta.getSuccess().set(0);
        meta.getFail().set(0);
        taskMetaProfile.updateMeta(meta);
        logger.info("全量+增量模式已保存增量位点：{}, {}", mapping.getName(), snapshot);
    }

    @Override
    public void close(String taskId) {
        map.compute(taskId, (k, listener) -> {
            if (listener != null) {
                listener.close();
            }
            bufferActuatorRouter.unbind(taskId);
            tableGroupContext.clear(taskId);
            if (shouldPublishClosedAfterStop(taskId)) {
                publishClosedEvent(taskId);
            }
            logger.info("关闭成功:{}", taskId);
            return null;
        });
    }

    @Override
    public List<String> getTaskId() {
        return new ArrayList<>(map.keySet());
    }

    /**
     * 用户停止后 Meta 为 STOPPING，需 ClosedEvent 收口；本机围栏停止不发。
     *
     * @param taskId
     * @return true 应发布 ClosedEvent
     */
    private boolean shouldPublishClosedAfterStop(String taskId) {
        if (StringUtil.isBlank(taskId)) {
            return false;
        }
        Meta meta = taskMetaProfile.getMeta(taskId);
        return meta != null && meta.getState() == CommonTaskStatusEnum.STOPPING.getCode();
    }

    @Override
    public void onApplicationEvent(RefreshOffsetEvent event) {
        ChangedOffset offset = event.getChangedOffset();
        if (offset != null && map.containsKey(offset.getTaskId())) {
            map.get(offset.getTaskId()).refreshEvent(offset);
        }
    }

    @Override
    public void run() {
        // 定时同步增量信息
        map.values().forEach(Listener::flushEvent);
    }

    private Listener buildListener(Mapping mapping, Connector connector, Connector targetConnector, List<TableGroup> list, Meta meta) {
        ConnectorConfig connectorConfig = connector.getConfig();
        ListenerConfig listenerConfig = mapping.getListener();
        String listenerType = listenerConfig.getListenerType();
        if (ListenerTypeEnum.isAgent(listenerType)) {
            AgentCaptureListener agentListener = new AgentCaptureListener();
            ParserConsumer consumer = parserConsumer.clone();
            consumer.build(meta.getTaskId(), list, mapping.getChannelSize());
            agentListener.register(consumer);
            agentListener.setSnapshot(meta.getSnapshot());
            agentListener.setTaskId(meta.getId());
            // 日志不在这里跟，但写入和插件仍按源/目标连接取实例。
            String sourceInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), connector.getId(), ConnectorInstanceUtil.SOURCE_SUFFIX);
            String targetInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), targetConnector.getId(), ConnectorInstanceUtil.TARGET_SUFFIX);
            connectorFactory.connect(sourceInstanceId, connector.getConfig(), mapping.getSourceDatabase(), mapping.getSourceSchema());
            connectorFactory.connect(targetInstanceId, targetConnector.getConfig(), mapping.getTargetDatabase(), mapping.getTargetSchema());
            agentListener.init();
            return agentListener;
        }

        Listener listener = connectorFactory.getListener(connectorConfig.getConnectorType(), listenerType);
        if (null == listener) {
            throw new ManagerException(String.format("Unsupported listener type \"%s\".", connectorConfig.getConnectorType()));
        }
        ParserConsumer consumer = parserConsumer.clone();
        consumer.build(meta.getTaskId(), list, mapping.getChannelSize());
        listener.register(consumer);

        // 默认定时抽取
        if (ListenerTypeEnum.isTiming(listenerType) && listener instanceof AbstractQuartzListener) {
            AbstractQuartzListener quartzListener = (AbstractQuartzListener) listener;
            List<TableGroupQuartzCommand> quartzCommands = list.stream().map(t -> {
                final TableGroup group = PickerUtil.mergeTableGroupConfig(mapping, t);
                final Picker picker = new Picker(group);
                List<Field> fields = picker.getSourceFields();
                Assert.notEmpty(fields, "表字段映射关系不能为空：" + group.getSourceTable().getName() + " > " + group.getTargetTable().getName());
                return new TableGroupQuartzCommand(t.getSourceTable(), fields, t.getTargetTable(), t.getCommand(), group.getPlugin(), group.getPluginExtInfo());
            }).collect(Collectors.toList());
            quartzListener.setMappingName(mapping.getName());
            quartzListener.setReadNum(mapping.getReadNum());
            quartzListener.setCommands(quartzCommands);
        }

        if (listener instanceof AbstractListener) {
            AbstractListener abstractListener = (AbstractListener) listener;
            Set<String> filterTable = new HashSet<>();
            List<Table> sourceTable = new ArrayList<>();
            List<Table> customTable = new ArrayList<>();
            list.forEach(t -> addSourceTable(sourceTable, customTable, filterTable, t.getSourceTable()));
            abstractListener.setDatabase(mapping.getSourceDatabase());
            abstractListener.setSchema(mapping.getSourceSchema());
            abstractListener.setConnectorService(connectorFactory.getConnectorService(connectorConfig.getConnectorType()));
            String sourceInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), connector.getId(), ConnectorInstanceUtil.SOURCE_SUFFIX);
            String targetInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), targetConnector.getId(), ConnectorInstanceUtil.TARGET_SUFFIX);
            abstractListener.setConnectorInstance(connectorFactory.connect(sourceInstanceId, connector.getConfig(), mapping.getSourceDatabase(), mapping.getSourceSchema()));
            abstractListener.setTargetConnectorInstance(connectorFactory.connect(targetInstanceId, targetConnector.getConfig(), mapping.getTargetDatabase(), mapping.getTargetSchema()));
            abstractListener.setScheduledTaskService(scheduledTaskService);
            setRsaConfig(abstractListener);
            abstractListener.setConnectorConfig(connectorConfig);
            abstractListener.setListenerConfig(listenerConfig);
            abstractListener.setFilterTable(filterTable);
            abstractListener.setSourceTable(sourceTable);
            abstractListener.setCustomTable(customTable);
            abstractListener.setSnapshot(meta.getSnapshot());
            abstractListener.setTaskId(meta.getId());
        }

        listener.init();
        return listener;
    }

    private void setRsaConfig(AbstractListener listener) {
        SystemConfig systemConfig = systemConfigProfile.getSystemConfig();
        if (systemConfig.isEnableOpenAPI()) {
            listener.setRsaManager(rsaManager);
            listener.setRsaConfig(systemConfig.getRsaConfig());
        }
    }

    private void addSourceTable(List<Table> sourceTable, List<Table> customTable, Set<String> filterTable, Table table) {
        switch (TableTypeEnum.getTableType(table.getType())) {
            case TABLE:
            case VIEW:
            case MATERIALIZED_VIEW:
                if (!filterTable.contains(table.getName())) {
                    sourceTable.add(table);
                    filterTable.add(table.getName());
                }
                break;
            case SQL:
            case SEMI:
                if (!filterTable.contains(table.getName())) {
                    customTable.add(table);
                    filterTable.add(table.getName());
                    Object mainTable = table.getExtInfo().get(ConnectorConstant.CUSTOM_TABLE_MAIN);
                    if (mainTable instanceof String) {
                        filterTable.add(String.valueOf(mainTable));
                    }
                }
                break;
            default:
                break;
        }
    }

    /**
     * 按页拉取表映射（sortIndex 降序），供监听器注册使用。
     */
    private List<TableGroup> loadSortedTableGroups(String mappingId) {
        List<TableGroup> list = new ArrayList<>();
        tableGroupProfile.pageScanTableGroups(mappingId, ConfigConstant.PAGE_SIZE, list::addAll);
        return list;
    }

}