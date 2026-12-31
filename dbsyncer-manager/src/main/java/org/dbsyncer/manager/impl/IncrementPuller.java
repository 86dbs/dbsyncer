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
import org.dbsyncer.parser.model.TableGroupPicker;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.parser.util.FullTableProgressUtil;
import org.dbsyncer.parser.util.PickerUtil;
import org.dbsyncer.sdk.config.ListenerConfig;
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
import org.dbsyncer.sdk.listener.TableMetadataProvider;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.TableGroupQuartzCommand;
import org.dbsyncer.sdk.spi.BufferActuatorRouterService;
import org.dbsyncer.sdk.spi.ListenerExtensionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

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
    private ListenerExtensionService listenerExtensionService;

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
        int count = tableGroupProfile.getTableGroupCount(mappingId);
        Assert.isTrue(count > 0, "表映射关系不能为空，请先添加源表到目标表关系.");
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
                    return buildListener(mapping, connector, targetConnector, count, meta, true);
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
        int count = tableGroupProfile.getTableGroupCount(mapping.getId());
        Assert.isTrue(count > 0, "表映射关系不能为空，请先添加源表到目标表关系.");
        Meta meta = taskMetaProfile.getMeta(mapping.getId());
        Assert.notNull(meta, "Meta不能为空.");
        Listener listener = buildListener(mapping, connector, targetConnector, count, meta, false);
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
            tableGroupContext.clear(taskId);
            bufferActuatorRouter.unbind(taskId);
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

    private Listener buildListener(Mapping mapping, Connector connector, Connector targetConnector,
                                   int count, Meta meta, boolean register) {
        Routes routes = new Routes(mapping.getId(), register);
        if (register) {
            tableGroupContext.register(mapping, count, routes::add);
        } else {
            tableGroupProfile.scanRoutes(mapping.getId(), count, routes::add);
        }
        ConnectorConfig connectorConfig = connector.getConfig();
        ListenerConfig listenerConfig = mapping.getListener();
        String listenerType = listenerConfig.getListenerType();
        if (ListenerTypeEnum.isAgent(listenerType)) {
            AgentCaptureListener agentListener = new AgentCaptureListener();
            ParserConsumer consumer = parserConsumer.clone();
            consumer.bind(meta.getTaskId(), routes.names, mapping.getChannelSize());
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
        listenerExtensionService.configure(listener);
        ParserConsumer consumer = parserConsumer.clone();
        consumer.bind(meta.getTaskId(), routes.names, mapping.getChannelSize());
        listener.register(consumer);

        // 默认定时抽取
        if (ListenerTypeEnum.isTiming(listenerType) && listener instanceof AbstractQuartzListener) {
            AbstractQuartzListener quartzListener = (AbstractQuartzListener) listener;
            quartzListener.setMappingName(mapping.getName());
            quartzListener.setReadNum(mapping.getReadNum());
            quartzListener.setCommands(new QuartzCommands(mapping, count));
        }

        if (listener instanceof AbstractListener) {
            AbstractListener abstractListener = (AbstractListener) listener;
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
            abstractListener.setFilterTable(routes.filter);
            abstractListener.setMetadataProvider(routes);
            abstractListener.setSourceTable(routes.tables(routes.physical));
            abstractListener.setCustomTable(routes.tables(routes.custom));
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

    private final class Routes implements TableMetadataProvider {
        private final String taskId;
        private final boolean registered;
        private final List<String> names = bufferActuatorRouter.requiresSourceTableNames() ? new ArrayList<>() : null;
        private final List<String> physical = new ArrayList<>();
        private final List<String> custom = new ArrayList<>();
        private final Set<String> filter = new HashSet<>();

        Routes(String taskId, boolean registered) {
            this.taskId = taskId;
            this.registered = registered;
        }

        void add(Table table) {
            String name = table.getName();
            if (names != null) {
                names.add(name);
            }
            if (!filter.add(name)) {
                return;
            }
            TableTypeEnum type = TableTypeEnum.getTableType(table.getType());
            if (type == TableTypeEnum.SQL || type == TableTypeEnum.SEMI) {
                custom.add(name);
                Object main = table.getExtInfo().get(ConnectorConstant.CUSTOM_TABLE_MAIN);
                if (main instanceof String) {
                    filter.add((String) main);
                }
            } else {
                physical.add(name);
            }
        }

        @Override
        public Table getSourceTable(String name) {
            if (!filter.contains(name)) {
                return null;
            }
            if (registered) {
                List<TableGroupPicker> pickers = tableGroupContext.getTableGroupPickers(taskId, name);
                return pickers.isEmpty() ? null : pickers.get(0).getTableGroup().getSourceTable();
            }
            List<TableGroup> groups = tableGroupProfile.loadSourcePage(taskId, name, 1, 1);
            return groups.isEmpty() ? null : groups.get(0).getSourceTable();
        }

        // 保留 SDK 原有 List 接口，旧监听器遍历时才解析字段。
        List<Table> tables(List<String> keys) {
            return new AbstractList<Table>() {
                @Override
                public Table get(int index) {
                    return getSourceTable(keys.get(index));
                }

                @Override
                public int size() {
                    return keys.size();
                }
            };
        }
    }

    /** 保留定时监听器按下标读取位点的约定，只保留一页命令。 */
    private final class QuartzCommands extends AbstractList<TableGroupQuartzCommand> {
        private final Mapping mapping;
        private final int count;
        private final List<TableGroupQuartzCommand> commands = new ArrayList<>();
        private int start;
        private TableGroup after;

        QuartzCommands(Mapping mapping, int count) {
            this.mapping = mapping;
            this.count = count;
        }

        @Override
        public synchronized TableGroupQuartzCommand get(int index) {
            if (index < 0 || index >= count) {
                throw new IndexOutOfBoundsException();
            }
            if (index < start) {
                start = 0;
                commands.clear();
                after = null;
            }
            while (index >= start + commands.size()) {
                int next = start + commands.size();
                int size = Math.min(100, count - next);
                List<TableGroup> page = tableGroupProfile.loadTaskPage(mapping.getId(), after, size);
                Assert.state(page.size() == size, "定时任务映射已变化：" + mapping.getId());
                List<TableGroupQuartzCommand> loaded = new ArrayList<>(size);
                for (TableGroup tableGroup : page) {
                    TableGroup group = PickerUtil.mergeTableGroupConfig(mapping, tableGroup);
                    List<Field> fields = new Picker(group).getSourceFields();
                    Assert.notEmpty(fields, "表字段映射关系不能为空：" + group.getSourceTable().getName() + " > " + group.getTargetTable().getName());
                    loaded.add(new TableGroupQuartzCommand(tableGroup.getSourceTable(), fields, tableGroup.getTargetTable(),
                            tableGroup.getCommand(), group.getPlugin(), group.getPluginExtInfo()));
                }
                commands.clear();
                commands.addAll(loaded);
                start = next;
                after = page.get(size - 1);
            }
            return commands.get(index - start);
        }

        @Override
        public int size() {
            return count;
        }
    }
}
