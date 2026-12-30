/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.biz.checker.impl.mapping;

import org.dbsyncer.biz.checker.AbstractChecker;
import org.dbsyncer.biz.checker.MappingConfigChecker;
import org.dbsyncer.biz.checker.impl.tablegroup.TableGroupChecker;
import org.dbsyncer.common.enums.TaskLevelEnum;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.NumberUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.base.ConnectorFactory;
import org.dbsyncer.manager.impl.PreloadTemplate;
import org.dbsyncer.parser.MappingProfile;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.TaskMetaProfile;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.Meta;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.sdk.config.ListenerConfig;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.enums.EditionEnum;
import org.dbsyncer.sdk.enums.ListenerTypeEnum;
import org.dbsyncer.sdk.enums.ModelEnum;
import org.dbsyncer.sdk.spi.LicenseService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2020/1/8 15:17
 */
@Component
public class MappingChecker extends AbstractChecker {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private MappingProfile mappingProfile;

    @Resource
    private TaskMetaProfile taskMetaProfile;

    @Resource
    private TableGroupProfile tableGroupProfile;

    @Resource
    private Map<String, MappingConfigChecker> map;

    @Resource
    private TableGroupChecker tableGroupChecker;

    @Resource
    private PreloadTemplate preloadTemplate;

    @Resource
    private ConnectorFactory connectorFactory;

    @Resource
    private LicenseService licenseService;

    @Override
    public Mapping checkAddConfigModel(Map<String, String> params) {
        logger.debug("处理同步任务配置，任务 ID={}", params.get(ConfigConstant.CONFIG_MODEL_ID));
        String name = params.get(ConfigConstant.CONFIG_MODEL_NAME);
        Assert.hasText(name, "驱动名称不能为空");

        Mapping mapping = new Mapping();
        mapping.setName(name);
        mapping.setModel(ModelEnum.FULL.getCode());
        mapping.setListener(new ListenerConfig(ListenerTypeEnum.LOG.getType()));
        mapping.setParams(new HashMap<>());

        // 修改基本配置
        this.modifyConfigModel(mapping, params);

        // 修改连接配置
        updateConnector(params, mapping);

        // 创建meta
        addMeta(mapping);

        return mapping;
    }

    @Override
    public Mapping checkEditConfigModel(Map<String, String> params) {
        logger.debug("处理同步任务配置，任务 ID={}", params.get(ConfigConstant.CONFIG_MODEL_ID));
        Assert.notEmpty(params, "MappingChecker check params is null.");
        String id = params.get(ConfigConstant.CONFIG_MODEL_ID);
        Mapping mapping = mappingProfile.get(id);
        Assert.notNull(mapping, "Can not find mapping.");

        // 修改基本配置
        this.modifyConfigModel(mapping, params);

        // 同步方式(仅支持全量或增量同步方式)
        String model = params.get("model");
        mapping.setModel(ModelEnum.getModelEnum(model).getCode());

        // 全量配置
        mapping.setReadNum(NumberUtil.toInt(params.get("readNum"), mapping.getReadNum()));
        mapping.setBatchNum(NumberUtil.toInt(params.get("batchNum"), mapping.getBatchNum()));
        mapping.setThreadNum(NumberUtil.toInt(params.get("threadNum"), mapping.getThreadNum()));
        mapping.setForceUpdate(StringUtil.isNotBlank(params.get("forceUpdate")));
        applyChannelSize(mapping, params);

        // 增量配置(日志/定时)
        String incrementStrategy = params.get("incrementStrategy");
        Assert.hasText(incrementStrategy, "MappingChecker check params incrementStrategy is empty");
        String type = StringUtil.toLowerCaseFirstOne(incrementStrategy).concat("ConfigChecker");
        MappingConfigChecker checker = map.get(type);
        Assert.notNull(checker, "Checker can not be null.");
        checker.modify(mapping, params);

        // 自定义监听事件配置
        updateListenerConfig(mapping.getListener(), params);

        // 修改高级配置：过滤条件/转换配置/插件配置
        this.modifySuperConfigModel(mapping, params);
        // 修改连接配置
        updateConnector(params, mapping);

        // 合并关联的映射关系配置
        batchMergeConfig(mapping, params);

        return mapping;
    }

    /**
     * 执行器数配置
     *
     * @param mapping 驱动
     * @param params  请求参数
     */
    private void applyChannelSize(Mapping mapping, Map<String, String> params) {
        if (licenseService.getEditionEnum() == EditionEnum.COMMUNITY) {
            return;
        }
        String raw = params.get("channelSize");
        mapping.setChannelSize(NumberUtil.toInt(raw));
    }

    private void updateConnector(Map<String, String> params, Mapping mapping) {
        String sourceConnectorId = params.get("sourceConnectorId");
        String sourceDatabase = params.get("sourceDatabase");
        String sourceSchema = params.get("sourceSchema");
        String targetConnectorId = params.get("targetConnectorId");
        String targetDatabase = params.get("targetDatabase");
        String targetSchema = params.get("targetSchema");
        Assert.hasText(sourceConnectorId, "数据源不能为空.");
        Assert.hasText(targetConnectorId, "目标源不能为空.");

        // 连接器或库名/schema 变更时释放旧实例，避免池中仍持有过期 catalog
        String sId = mapping.getSourceConnectorId();
        if (StringUtil.isNotBlank(sId) && (connectorOrDatabaseChanged(sId, mapping.getSourceDatabase(), mapping.getSourceSchema(),
                sourceConnectorId, sourceDatabase, sourceSchema))) {
            String sourceInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), sId, ConnectorInstanceUtil.SOURCE_SUFFIX);
            connectorFactory.disconnect(sourceInstanceId);
        }

        String tId = mapping.getTargetConnectorId();
        if (StringUtil.isNotBlank(tId) && (connectorOrDatabaseChanged(tId, mapping.getTargetDatabase(), mapping.getTargetSchema(),
                targetConnectorId, targetDatabase, targetSchema))) {
            String targetInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), tId, ConnectorInstanceUtil.TARGET_SUFFIX);
            connectorFactory.disconnect(targetInstanceId);
        }

        mapping.setSourceConnectorId(sourceConnectorId);
        mapping.setSourceDatabase(sourceDatabase);
        mapping.setSourceSchema(sourceSchema);
        mapping.setTargetConnectorId(targetConnectorId);
        mapping.setTargetDatabase(targetDatabase);
        mapping.setTargetSchema(targetSchema);
        preloadTemplate.reConnect(mapping);
    }

    /**
     * 连接器 ID 或库名/schema 任一变更即视为需拆除旧连接实例。blank 与 null 按空串比较。
     */
    private static boolean connectorOrDatabaseChanged(String oldConnectorId, String oldDatabase, String oldSchema,
                                                      String newConnectorId, String newDatabase, String newSchema) {
        return !StringUtil.equals(oldConnectorId, newConnectorId)
                || !StringUtil.equals(StringUtil.getIfBlank(oldDatabase, StringUtil.EMPTY), StringUtil.getIfBlank(newDatabase, StringUtil.EMPTY))
                || !StringUtil.equals(StringUtil.getIfBlank(oldSchema, StringUtil.EMPTY), StringUtil.getIfBlank(newSchema, StringUtil.EMPTY));
    }

    public void addMeta(Mapping mapping) {
        Meta meta = new Meta();
        // 任务级 Meta：taskId=任务ID，isTaskDetail=0；主键由 modifyConfigModel 生成雪花；明细分片靠 taskId
        meta.setTaskId(mapping.getId());
        meta.setIsTaskDetail(TaskLevelEnum.TASK.getCode());
        this.modifyConfigModel(meta, new HashMap<>());
        taskMetaProfile.addMeta(meta);
    }

    /**
     * 修改监听器配置
     *
     * @param listener
     * @param params
     */
    private void updateListenerConfig(ListenerConfig listener, Map<String, String> params) {
        Assert.notNull(listener, "ListenerConfig can not be null.");

        listener.setEnableUpdate(StringUtil.isNotBlank(params.get("enableUpdate")));
        listener.setEnableInsert(StringUtil.isNotBlank(params.get("enableInsert")));
        listener.setEnableDelete(StringUtil.isNotBlank(params.get("enableDelete")));
        listener.setEnableDDL(StringUtil.isNotBlank(params.get("enableDDL")));
    }

    private void batchMergeConfig(Mapping mapping, Map<String, String> params) {
        String sortedIds = params == null ? null : params.get("sortedTableGroupIds");
        if (StringUtil.isNotBlank(sortedIds)) {
            String[] ids = StringUtil.split(sortedIds, StringUtil.VERTICAL_LINE);
            tableGroupProfile.scanSorted(mapping.getId(), ids, (page, index) -> mergePage(mapping, page, index));
        } else {
            tableGroupProfile.pageScanTableGroups(mapping.getId(), 100, page -> mergePage(mapping, page, null));
        }
    }

    private void mergePage(Mapping mapping, List<TableGroup> page, Integer startIndex) {
        List<TableGroup> dirty = new ArrayList<>(page.size());
        for (int i = 0; i < page.size(); i++) {
            TableGroup group = page.get(i);
            int oldIndex = group.getIndex();
            Map<String, String> before = copyCommand(group.getCommand());
            if (startIndex != null) {
                group.setIndex(startIndex - i);
            }
            tableGroupChecker.mergeConfig(mapping, group);
            if (oldIndex != group.getIndex() || !commandEquals(before, group.getCommand())) {
                dirty.add(group);
            }
        }
        tableGroupProfile.editTableGroupBatch(dirty);
    }

    private Map<String, String> copyCommand(Map<String, String> command) {
        if (command == null || command.isEmpty()) {
            return null;
        }
        return new HashMap<>(command);
    }

    private boolean commandEquals(Map<String, String> before, Map<String, String> after) {
        if (before == after) {
            return true;
        }
        boolean beforeEmpty = before == null || before.isEmpty();
        boolean afterEmpty = after == null || after.isEmpty();
        if (beforeEmpty && afterEmpty) {
            return true;
        }
        if (beforeEmpty || afterEmpty) {
            return false;
        }
        return before.equals(after);
    }
}
