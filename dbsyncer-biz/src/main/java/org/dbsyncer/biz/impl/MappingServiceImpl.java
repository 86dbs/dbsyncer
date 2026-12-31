/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.biz.impl;

import org.dbsyncer.biz.BizException;
import org.dbsyncer.biz.GroupSearchFilter;
import org.dbsyncer.biz.GroupService;
import org.dbsyncer.biz.MappingService;
import org.dbsyncer.biz.MappingTableCatalog;
import org.dbsyncer.biz.ResourceAclService;
import org.dbsyncer.biz.TableGroupService;
import org.dbsyncer.biz.UserConfigService;
import org.dbsyncer.biz.checker.impl.mapping.MappingChecker;
import org.dbsyncer.biz.enums.ResourceAclActionEnum;
import org.dbsyncer.biz.task.MappingCountTask;
import org.dbsyncer.biz.task.MappingMatchTableTask;
import org.dbsyncer.biz.vo.MappingCustomTableVO;
import org.dbsyncer.biz.vo.MappingListConnectorConfigVO;
import org.dbsyncer.biz.vo.MappingListConnectorVO;
import org.dbsyncer.biz.vo.MappingListMetaVO;
import org.dbsyncer.biz.vo.MappingListVO;
import org.dbsyncer.biz.vo.MappingVO;
import org.dbsyncer.biz.vo.MetaVO;
import org.dbsyncer.biz.vo.TableVO;
import org.dbsyncer.common.dispatch.DispatchTaskService;
import org.dbsyncer.common.enums.CommonTaskStatusEnum;
import org.dbsyncer.common.enums.CommonTaskTypeEnum;
import org.dbsyncer.common.model.Paging;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.JsonUtil;
import org.dbsyncer.common.util.NumberUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.base.ConnectorFactory;
import org.dbsyncer.manager.impl.PreloadTemplate;
import org.dbsyncer.parser.CaptureTaskRelProfile;
import org.dbsyncer.parser.ConnectorProfile;
import org.dbsyncer.parser.MappingProfile;
import org.dbsyncer.parser.NoticeRuleProfile;
import org.dbsyncer.parser.TableGroupContext;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.TaskMetaProfile;
import org.dbsyncer.parser.TaskProfile;
import org.dbsyncer.parser.enums.ParserEnum;
import org.dbsyncer.parser.model.CaptureTaskRel;
import org.dbsyncer.parser.model.Connector;
import org.dbsyncer.parser.model.Mapping;
import org.dbsyncer.parser.model.Meta;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.parser.util.ConnectorServiceContextUtil;
import org.dbsyncer.plugin.model.MappingStopContent;
import org.dbsyncer.sdk.connector.ConfigValidator;
import org.dbsyncer.sdk.connector.ConnectorInstance;
import org.dbsyncer.sdk.connector.DefaultConnectorServiceContext;
import org.dbsyncer.sdk.constant.AgentOffsetConstant;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.enums.ListenerTypeEnum;
import org.dbsyncer.sdk.enums.ModelEnum;
import org.dbsyncer.sdk.model.CaptureRemoteTask;
import org.dbsyncer.sdk.model.ConnectorConfig;
import org.dbsyncer.sdk.model.MetaInfo;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.spi.ClusterService;
import org.dbsyncer.sdk.spi.ConnectorService;
import org.dbsyncer.storage.impl.SnowflakeIdWorker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * @author AE86
 * @version 1.0.0
 * @date 2019/10/17 23:20
 */
@Service
public class MappingServiceImpl extends BaseServiceImpl implements MappingService {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private MappingChecker mappingChecker;

    @Resource
    private TableGroupService tableGroupService;

    @Resource
    private SnowflakeIdWorker snowflakeIdWorker;

    @Resource
    private ConnectorProfile connectorProfile;

    @Resource
    private MappingProfile mappingProfile;

    @Resource
    private TaskMetaProfile taskMetaProfile;

    @Resource
    private TableGroupProfile tableGroupProfile;

    @Resource
    private DispatchTaskService dispatchTaskService;

    @Resource
    private ClusterService clusterService;

    @Resource
    private CaptureTaskRelProfile captureTaskRelProfile;

    @Resource
    private TaskProfile taskProfile;

    @Resource
    private ConnectorFactory connectorFactory;

    @Resource
    private TableGroupContext tableGroupContext;

    @Resource
    private PreloadTemplate preloadTemplate;

    @Resource
    private MappingCountTask mappingCountTask;

    @Resource
    private MappingMatchTableTask mappingMatchTableTask;

    @Resource
    private GroupService groupService;

    @Resource
    private ResourceAclService resourceAclService;

    @Resource
    private NoticeRuleProfile noticeRuleProfile;

    @Resource
    private MappingTableCatalog tableCatalog;

    @Override
    public String add(Map<String, String> params) {
        Mapping model = mappingChecker.checkAddConfigModel(params);

        String id = mappingProfile.add(model);
        // 初始化源端和目标端连接，按需读取表目录
        refreshMappingTables(id);
        Mapping mapping = mappingProfile.get(id);
        resourceAclService.grantOwner(params.get(UserConfigService.CURRENT_USER_NAME),
                ConfigConstant.MAPPING, id);

        // 匹配相似表 / 自定义表映射（异步落库后统一 MappingCountTask）
        if (StringUtil.isNotBlank(params.get("autoMatchTable"))) {
            submitMappingMatchTableTask(mapping, null);
            return id;
        }
        String tableGroups = params.get("tableGroups");
        if (StringUtil.isNotBlank(tableGroups)) {
            submitMappingMatchTableTask(mapping, tableGroups);
            return id;
        }
        // 无表映射时仍提交统计（total=0）
        submitMappingCountTask(mapping, null);
        return id;
    }

    @Override
    public String copy(String id, String username) {
        Mapping mapping = mappingProfile.get(id);
        Assert.notNull(mapping, "The mapping id is invalid.");

        String json = JsonUtil.objToJson(mapping);
        Mapping newMapping = JsonUtil.jsonToObj(json, Mapping.class);
        newMapping.setName(mapping.getName() + "(复制)");
        newMapping.setId(String.valueOf(snowflakeIdWorker.nextId()));
        newMapping.setUpdateTime(Instant.now().toEpochMilli());
        mappingChecker.addMeta(newMapping);

        mappingProfile.add(newMapping);
        preloadTemplate.reConnect(newMapping);

        // 复制映射表关系
        tableGroupProfile.pageScanTableGroups(mapping.getId(), 100, groupList -> {
            if (CollectionUtils.isEmpty(groupList)) {
                return;
            }
            List<TableGroup> copies = new ArrayList<>(groupList.size());
            for (TableGroup tableGroup : groupList) {
                if (tableGroup == null) {
                    continue;
                }
                String tableGroupJson = JsonUtil.objToJson(tableGroup);
                TableGroup newTableGroup = JsonUtil.jsonToObj(tableGroupJson, TableGroup.class);
                newTableGroup.setId(String.valueOf(snowflakeIdWorker.nextId()));
                newTableGroup.setTaskId(newMapping.getId());
                copies.add(newTableGroup);
            }
            tableGroupProfile.addTableGroupBatch(copies);
        });
        resourceAclService.grantOwner(username, ConfigConstant.MAPPING, newMapping.getId());
        return newMapping.getId();
    }

    @Override
    public String edit(Map<String, String> params) {
        String id = params.get(ConfigConstant.CONFIG_MODEL_ID);
        Mapping mapping = assertMappingExist(id);
        String metaSnapshot = params.get("metaSnapshot");
        synchronized (LOCK) {
            assertRunning(mapping.getId());
            Mapping model = mappingChecker.checkEditConfigModel(params);
            // 校验通过后再清空运行结果，避免校验失败时不可逆抹掉历史明细
            mappingProfile.clearRunData(id);
            mappingProfile.update(model);
            // 异步查源库 COUNT 并汇总 Meta.total
            submitMappingCountTask(mapping, metaSnapshot);
        }
        return id;
    }

    @Override
    public String remove(String id) {
        Mapping mapping = assertMappingExist(id);
        String taskId = mapping.getId();
        synchronized (LOCK) {
            assertRunning(taskId);
            // 条件删除 table_group + 明细 Meta，并物理 DROP 明细分表（不重建空表）
            mappingProfile.dropTaskDetailTable(id);
            tableGroupProfile.removeTableGroupsByTaskId(taskId);

            // 删除任务级 meta
            taskMetaProfile.removeMeta(taskId);

            // 删除同步表映射关系
            tableGroupContext.clear(taskId);

            // 释放连接池
            String sourceInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), mapping.getSourceConnectorId(), ConnectorInstanceUtil.SOURCE_SUFFIX);
            String targetInstanceId = ConnectorInstanceUtil.buildConnectorInstanceId(mapping.getId(), mapping.getTargetConnectorId(), ConnectorInstanceUtil.TARGET_SUFFIX);
            connectorFactory.disconnect(sourceInstanceId);
            connectorFactory.disconnect(targetInstanceId);

            // 删除同步任务
            releaseCapture(mapping);
            mappingProfile.delete(id);
            groupService.bind(null, ConfigConstant.MAPPING, id);
            resourceAclService.revokeAllForResource(ConfigConstant.MAPPING, id);
            noticeRuleProfile.removeByScopeId(ConfigConstant.MAPPING, id);
        }
        return "同步任务删除成功";
    }

    @Override
    public MappingVO getMapping(String id) {
        Mapping mapping = mappingProfile.get(id);
        return convertMapping2Vo(mapping);
    }

    @Override
    public MappingCustomTableVO getMappingCustomTable(String id, String type) {
        Mapping mapping = mappingProfile.get(id);
        MappingCustomTableVO vo = new MappingCustomTableVO();
        vo.setId(mapping.getId());
        vo.setName(mapping.getName());
        boolean isSource = StringUtil.equals("source", type);
        List<Table> tables = isSource ? mapping.getSourceTable() : mapping.getTargetTable();
        String connectorId = isSource ? mapping.getSourceConnectorId() : mapping.getTargetConnectorId();
        ConnectorConfig config = connectorProfile.getConnector(connectorId).getConfig();
        ConnectorService<?, ?> connectorService = connectorFactory.getConnectorService(config);
        vo.setConnectorConfig(config);
        vo.setExtendedType(connectorService.getExtendedTableType().getCode());

        if (!CollectionUtils.isEmpty(tables)) {
            List<TableVO> customTables = new ArrayList<>();
            for (Table table : tables) {
                TableVO custom = new TableVO();
                BeanUtils.copyProperties(table, custom);
                customTables.add(custom);
            }
            customTables.sort(Comparator.comparing(Table::getName));
            vo.setCustomTables(customTables);
        }
        // 元信息
        vo.setMeta(taskMetaProfile.getMeta(mapping.getId()));
        return vo;
    }

    @Override
    public Paging<MappingListVO> search(Map<String, String> params) {
        int pageNum = NumberUtil.toInt(params.get("pageNum"), 1);
        int pageSize = NumberUtil.toInt(params.get("pageSize"), 10);
        String searchKey = params.get("searchKey");
        GroupSearchFilter groupFilter = groupService.resolveSearchFilter(params.get(ConfigConstant.GROUP_REL_GROUP_ID), ConfigConstant.MAPPING);
        Set<String> allowedIds = resourceAclService.resolveAllowedIds(
                params.get(UserConfigService.CURRENT_USER_NAME), ConfigConstant.MAPPING, ResourceAclActionEnum.READ.getCode());
        groupFilter = resourceAclService.applyToSearchFilter(groupFilter, allowedIds);
        groupFilter = applyCaptureTaskFilter(groupFilter, params.get(ConfigConstant.CAPTURE_TASK_ID));
        Paging<MappingListVO> result = new Paging<>(pageNum, pageSize);
        if (groupFilter.isEmptyResult()) {
            return result;
        }
        Paging<Mapping> paging = mappingProfile.query(pageNum, pageSize, searchKey, groupFilter.getIds());
        if (paging == null) {
            return result;
        }
        result.setTotal(paging.getTotal());
        if (CollectionUtils.isEmpty(paging.getData())) {
            return result;
        }
        List<MappingListVO> rows = new ArrayList<>(paging.getData().size());

        List<String> taskIds = paging.getData().stream()
                .filter(Objects::nonNull)
                .map(Mapping::getId)
                .filter(StringUtil::isNotBlank)
                .collect(Collectors.toList());

        Map<String, Meta> taskMetaMap = taskMetaProfile.getTaskMetaMap(taskIds);

        for (Mapping mapping : paging.getData()) {
            if (mapping == null) {
                continue;
            }
            try {
                rows.add(convertMapping2ListVo(mapping, taskMetaMap.get(mapping.getId())));
            } catch (Exception e) {
                logger.error("转换同步任务列表行失败, 已跳过. mappingId:{}, name:{}, taskId:{}, error:{}",
                        mapping.getId(), mapping.getName(), mapping.getId(), e.getMessage());
            }
        }
        result.setData(rows);
        return result;
    }

    @Override
    public Paging searchTableGroupResult(Map<String, String> params) {
        String mappingId = params.get(ConfigConstant.CONFIG_MODEL_ID);
        if (StringUtil.isBlank(mappingId)) {
            mappingId = params.get("id");
        }
        Assert.hasText(mappingId, "同步任务ID不能为空.");
        assertMappingExist(mappingId);

        int pageNum = NumberUtil.toInt(params.get("pageNum"), 1);
        int pageSize = NumberUtil.toInt(params.get("pageSize"), 10);
        String detailStatus = params.get("detailStatus");
        return tableGroupProfile.queryTableGroupResults(mappingId, detailStatus, pageNum, pageSize);
    }

    @Override
    public String start(String id) {
        Mapping mapping = assertMappingExist(id);
        //校验映射关系是否存在
        assertTableGroupExist(id);
        final String taskId = mapping.getId();
        synchronized (LOCK) {
            assertRunning(taskId);
            Assert.isTrue(!dispatchTaskService.isRunning(taskId), "同步任务表映射正在匹配或统计中，请稍候再启动");
            // 如果已经完成了，重置状态
            clearMetaIfFinished(mapping);
            // 标记运行中
            preloadTemplate.changeMetaState(taskId, CommonTaskStatusEnum.RUNNING);

            try {
                clusterService.start(mapping, false);
                bindCaptureRel(mapping);
            } catch (Exception e) {
                // rollback
                preloadTemplate.changeMetaState(taskId, CommonTaskStatusEnum.READY);
                throw new BizException(e.getMessage());
            }

        }
        return "同步任务启动成功";
    }

    @Override
    public String stop(String id) {
        Mapping mapping = assertMappingExist(id);
        synchronized (LOCK) {
            if (!isRunning(mapping.getId())) {
                throw new BizException("同步任务已停止.");
            }
            preloadTemplate.changeMetaState(mapping.getId(), CommonTaskStatusEnum.STOPPING);
            clusterService.stop(mapping.getId(), CommonTaskTypeEnum.MAPPING);
            releaseCapture(mapping);
            // 发送关闭通知消息
            MappingStopContent content = new MappingStopContent();
            content.setTitle("手动停止同步任务");
            content.setName(mapping.getName());
            content.setModel(ModelEnum.getModelEnum(mapping.getModel()));
            content.setResourceType(ConfigConstant.MAPPING);
            content.setResourceId(mapping.getId());
            sendNotifyMessage(content);
        }
        return "同步任务停止成功";
    }

    @Override
    public String refreshMappingTables(String id) {
        Mapping mapping = mappingProfile.get(id);
        Assert.notNull(mapping, "The mapping id is invalid.");
        tableCatalog.connect(ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, true));
        tableCatalog.connect(ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, false));
        return "刷新同步任务表成功";
    }

    @Override
    public Paging<Table> searchTables(Map<String, String> params) {
        Mapping task = assertMappingExist(params.get(ConfigConstant.CONFIG_MODEL_ID));
        boolean source = !"target".equals(params.get(ConfigConstant.CONFIG_MODEL_TYPE));
        return tableCatalog.search(ConnectorServiceContextUtil.buildConnectorServiceContext(task, source),
                source ? task.getSourceTable() : task.getTargetTable(), params, source, false);
    }

    @Override
    public List<Table> searchCustomTable(Map<String, String> params) {
        Map<String, String> query = new HashMap<>(params);
        query.put("exclude", "1");
        query.putIfAbsent("pageSize", "200");
        return new ArrayList<>(searchTables(query).getData());
    }

    @Override
    public String saveCustomTable(Map<String, String> params) {
        String id = params.get(ConfigConstant.CONFIG_MODEL_ID);
        synchronized (LOCK) {
            Mapping mapping = assertMappingExist(id);
            assertRunning(mapping.getId());
            saveCustomTable(mapping, params);
            mappingProfile.update(mapping);
        }
        return id;
    }

    @Override
    public String removeCustomTable(Map<String, String> params) {
        String id = params.get(ConfigConstant.CONFIG_MODEL_ID);
        synchronized (LOCK) {
            Mapping mapping = assertMappingExist(id);
            assertRunning(mapping.getId());
            removeCustomTable(mapping, params);
            mappingProfile.update(mapping);
        }
        return id;
    }

    /**
     * 提交统计同比任务总数任务
     */
    private void submitMappingCountTask(Mapping mapping, String metaSnapshot) {
        if (ModelEnum.isFull(mapping.getModel())) {
            MappingCountTask task = (MappingCountTask) mappingCountTask.clone();
            task.setMappingId(mapping.getId());
            task.setMetaSnapshot(metaSnapshot);
            dispatchTaskService.execute(task);
        } else {
            // 只复位 Meta
            tableGroupService.resetMeta(mapping, metaSnapshot);
        }
    }

    /**
     * 提交异步表映射任务（相似表或自定义 tableGroups；结束后继续 MappingCountTask）。
     *
     * @param tableGroups 自定义映射文本；null/空表示按同名表自动匹配
     */
    private void submitMappingMatchTableTask(Mapping mapping, String tableGroups) {
        MappingMatchTableTask task = (MappingMatchTableTask) mappingMatchTableTask.clone();
        task.setMappingId(mapping.getId());
        task.setTableGroups(tableGroups);
        dispatchTaskService.execute(task);
    }

    private MappingVO convertMapping2Vo(Mapping mapping) {
        Assert.notNull(mapping, "Mapping can not be null.");
        Meta resolved = resolveMappingMeta(mapping);
        Assert.notNull(resolved, String.format("Meta can not be null. mappingId:%s, taskId:%s",
                mapping.getId(), mapping.getId()));

        String model = mapping.getModel();
        MetaVO metaVo = new MetaVO(ModelEnum.getModelEnum(model).getName(), mapping.getName());
        BeanUtils.copyProperties(resolved, metaVo);
        metaVo.setCounting(dispatchTaskService.isRunning(mapping.getId()));

        Connector s = connectorProfile.getConnector(mapping.getSourceConnectorId());
        Connector t = connectorProfile.getConnector(mapping.getTargetConnectorId());
        MappingVO vo = new MappingVO(s, t, metaVo);
        BeanUtils.copyProperties(mapping, vo);
        // Agent 编辑页展示 redo 位点键（无值时补空，便于查看/修改）
        enrichAgentSnapshotForView(mapping, metaVo);
        // 全量表列表体积大，下拉/搜索走 searchTables 分页；VO 不回传
        vo.setSourceTable(null);
        vo.setTargetTable(null);
        return vo;
    }

    /**
     * Agent 模式：编辑页展示核心 redo 位点（scn/sequence/block）；offset/path 仅有值时展示（仅视图副本，不回写 Meta）。
     */
    private void enrichAgentSnapshotForView(Mapping mapping, MetaVO metaVo) {
        if (mapping == null || mapping.getListener() == null || metaVo == null
                || !ListenerTypeEnum.isAgent(mapping.getListener().getListenerType())) {
            return;
        }
        Map<String, String> snapshot = metaVo.getSnapshot();
        Map<String, String> view = snapshot == null ? new LinkedHashMap<>(8) : new LinkedHashMap<>(snapshot);
        putAgentOffsetIfAbsent(view, AgentOffsetConstant.REDO_SCN);
        putAgentOffsetIfAbsent(view, AgentOffsetConstant.REDO_SEQUENCE);
        putAgentOffsetIfAbsent(view, AgentOffsetConstant.REDO_BLOCK);
        removeAgentOffsetIfBlank(view, AgentOffsetConstant.REDO_OFFSET);
        removeAgentOffsetIfBlank(view, AgentOffsetConstant.REDO_PATH);
        metaVo.setSnapshot(view);
    }

    private static void putAgentOffsetIfAbsent(Map<String, String> snapshot, String key) {
        if (!snapshot.containsKey(key)) {
            snapshot.put(key, StringUtil.EMPTY);
        }
    }

    private static void removeAgentOffsetIfBlank(Map<String, String> snapshot, String key) {
        if (StringUtil.isBlank(snapshot.get(key))) {
            snapshot.remove(key);
        }
    }

    /**
     * 列表行：只组装展示所需字段。
     */
    private MappingListVO convertMapping2ListVo(Mapping mapping, Meta meta) {
        Assert.notNull(mapping, "Mapping can not be null.");
        Meta resolved = meta != null ? meta : resolveMappingMeta(mapping);
        Assert.notNull(resolved, String.format("Meta can not be null. mappingId:%s, taskId:%s",
                mapping.getId(), mapping.getId()));

        MappingListVO vo = new MappingListVO();
        vo.setId(mapping.getId());
        vo.setName(mapping.getName());
        vo.setModel(mapping.getModel());
        vo.setSourceConnector(toListConnector(connectorProfile.getConnector(mapping.getSourceConnectorId())));
        vo.setTargetConnector(toListConnector(connectorProfile.getConnector(mapping.getTargetConnectorId())));
        vo.setMeta(toListMeta(resolved, mapping.getId()));
        return vo;
    }

    private MappingListConnectorVO toListConnector(Connector connector) {
        MappingListConnectorVO vo = new MappingListConnectorVO();
        if (connector == null) {
            return vo;
        }
        vo.setName(connector.getName());
        ConnectorConfig config = connector.getConfig();
        if (config != null && StringUtil.isNotBlank(config.getConnectorType())) {
            vo.setConfig(new MappingListConnectorConfigVO(config.getConnectorType()));
        }
        return vo;
    }

    private MappingListMetaVO toListMeta(Meta meta, String mappingId) {
        MappingListMetaVO vo = new MappingListMetaVO();
        vo.setState(meta.getState());
        vo.setUpdateTime(meta.getUpdateTime());
        vo.setStartTime(meta.getStartTime());
        vo.setTotal(meta.getTotal().get());
        vo.setSuccess(meta.getSuccess().get());
        vo.setFail(meta.getFail().get());
        vo.setCounting(dispatchTaskService.isRunning(mappingId));
        vo.setSnapshot(slimListSnapshot(meta.getSnapshot()));
        return vo;
    }

    /**
     * 列表阶段展示所需 snapshot 键；其余位点信息不回传。
     */
    private Map<String, String> slimListSnapshot(Map<String, String> snapshot) {
        if (CollectionUtils.isEmpty(snapshot)) {
            return Collections.emptyMap();
        }
        ParserEnum[] keys = {
                ParserEnum.FULL_INCREMENT_PHASE,
                ParserEnum.TABLE_GROUP_INDEX,
                ParserEnum.PAGE_INDEX,
                ParserEnum.CURSOR
        };
        Map<String, String> slim = new HashMap<>(keys.length);
        for (ParserEnum key : keys) {
            String value = snapshot.get(key.getCode());
            if (StringUtil.isNotBlank(value)) {
                slim.put(key.getCode(), value);
            }
        }
        return slim;
    }

    /**
     * 获取同步任务任务级 Meta
     */
    private Meta resolveMappingMeta(Mapping mapping) {
        Meta meta = taskMetaProfile.getMeta(mapping.getId());
        if (meta != null) {
            return meta;
        }
        logger.warn("同步任务 Meta 缺失，尝试重建. mappingId:{}, name:{}, taskId:{}", mapping.getId(), mapping.getName(), mapping.getId());
        mappingChecker.addMeta(mapping);
        mappingProfile.update(mapping);
        return taskMetaProfile.getMeta(mapping.getId());
    }

    /**
     * 检查是否存在同步任务
     */
    private Mapping assertMappingExist(String mappingId) {
        Mapping mapping = mappingProfile.get(mappingId);
        Assert.notNull(mapping, "同步任务不存在.");
        return mapping;
    }

    /**
     * 检查映射关系
     */
    private void assertTableGroupExist(String mappingId) {
        Assert.isTrue(tableGroupProfile.getTableGroupCount(mappingId) > 0, "映射关系不能为空");
    }

    private void clearMetaIfFinished(Mapping mapping) {
        if (ModelEnum.isIncrement(mapping.getModel())) {
            return;
        }
        String taskId = mapping.getId();
        Meta meta = taskMetaProfile.getMeta(taskId);
        Assert.notNull(meta, "Mapping meta can not be null.");
        long total = meta.getTotal().get();
        long processed = meta.getSuccess().get() + meta.getFail().get();
        // 完成任务则重置状态，便于再次全量（要求 total>0，避免 0==0 误判）
        if (!CommonTaskStatusEnum.isRunning(meta.getState()) && total > 0 && processed >= total) {
            taskMetaProfile.resetMeta(taskId);
            taskProfile.deleteRunData(taskId);
        }
    }

    private void saveCustomTable(Mapping mapping, Map<String, String> params) {
        String type = params.get(ConfigConstant.CONFIG_MODEL_TYPE);
        String operator = params.get("operator");
        String customTable = params.get("customTable");
        boolean isSource = StringUtil.equals("source", type);
        DefaultConnectorServiceContext context = ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, isSource);

        ConnectorInstance connectorInstance = tableCatalog.connect(context);
        ConnectorService connectorService = connectorFactory.getConnectorService(connectorInstance.getConfig());
        ConfigValidator configValidator = connectorService.getConfigValidator();
        Assert.notNull(configValidator, "ConfigValidator can not be null.");
        Table newTable = configValidator.modifyExtendedTable(connectorService, params);
        Assert.notNull(newTable, "解析自定义表异常");

        context.addTablePattern(newTable);
        List<MetaInfo> metaInfos = connectorService.getMetaInfo(connectorInstance, context);
        Assert.notEmpty(metaInfos, "执行SQL异常");
        Assert.notEmpty(metaInfos.get(0).getColumn(), "获取字段信息异常");

        List<Table> tables = getCustomTables(mapping, isSource);
        String newTableName = newTable.getName();
        boolean add = "add".equals(operator);
        if (add || !StringUtil.equals(customTable, newTableName)) {
            boolean duplicate = tables.stream().anyMatch(table -> newTableName.equals(table.getName()));
            DefaultConnectorServiceContext lookup = ConnectorServiceContextUtil.buildConnectorServiceContext(mapping, isSource);
            if (duplicate || tableCatalog.find(lookup, newTableName, null) != null) {
                throw new BizException("物理表、视图或自定义表名称重复，请更换");
            }
        }
        if (!add && !tables.removeIf(table -> table.getName().equals(customTable))) {
            throw new BizException("自定义表不存在");
        }
        tables.add(newTable);
        tables.sort(Comparator.comparing(Table::getName));
        setCustomTables(mapping, isSource, tables);
    }

    private List<Table> getCustomTables(Mapping mapping, boolean isSource) {
        List<Table> tables = isSource ? mapping.getSourceTable() : mapping.getTargetTable();
        return tables == null ? new ArrayList<>() : new ArrayList<>(tables);
    }

    private void setCustomTables(Mapping mapping, boolean isSource, List<Table> tables) {
        if (isSource) {
            mapping.setSourceTable(tables);
        } else {
            mapping.setTargetTable(tables);
        }
    }

    /**
     * 按远端采集任务筛选同步任务：查 {@code dbsyncer_capture_task_rel} 得到 taskId，再与分组/ACL 结果求交。
     */
    private GroupSearchFilter applyCaptureTaskFilter(GroupSearchFilter base, String captureTaskIdParam) {
        if (base == null || base.isEmptyResult()) {
            return base;
        }
        String captureTaskId = StringUtil.trim(captureTaskIdParam);
        if (StringUtil.isBlank(captureTaskId)) {
            return base;
        }
        List<CaptureTaskRel> rels = captureTaskRelProfile.listByCaptureTaskId(captureTaskId);
        if (CollectionUtils.isEmpty(rels)) {
            return GroupSearchFilter.EMPTY;
        }
        Set<String> matched = rels.stream()
                .filter(Objects::nonNull)
                .map(CaptureTaskRel::getTaskId)
                .filter(StringUtil::isNotBlank)
                .collect(Collectors.toCollection(HashSet::new));
        if (matched.isEmpty()) {
            return GroupSearchFilter.EMPTY;
        }
        if (!base.hasIdFilter()) {
            return new GroupSearchFilter(false, new ArrayList<>(matched));
        }
        List<String> intersected = base.getIds().stream()
                .filter(matched::contains)
                .collect(Collectors.toList());
        if (intersected.isEmpty()) {
            return GroupSearchFilter.EMPTY;
        }
        return new GroupSearchFilter(false, intersected);
    }

    private void bindCaptureRel(Mapping mapping) {
        if (mapping.getListener() == null || !ListenerTypeEnum.isAgent(mapping.getListener().getListenerType())) {
            return;
        }
        String captureTaskId = StringUtil.trim(mapping.getListener().getCaptureTaskId());
        Assert.hasText(captureTaskId, "请选择远端采集任务");
        CaptureRemoteTask remote = taskProfile.getTask(captureTaskId, CaptureRemoteTask.class);
        if (remote == null || !ConfigConstant.CAPTURE_REMOTE.equals(remote.getType())) {
            throw new BizException("只能关联远端采集任务");
        }
        captureTaskRelProfile.removeByTaskId(mapping.getId());
        CaptureTaskRel rel = new CaptureTaskRel();
        rel.setCaptureTaskId(captureTaskId);
        rel.setTaskId(mapping.getId());
        long now = System.currentTimeMillis();
        rel.setCreateTime(now);
        rel.setUpdateTime(now);
        if (!captureTaskRelProfile.add(rel)) {
            throw new BizException("同步任务已关联采集任务");
        }
        // Schema 订阅与 Runtime 启停由本机 ensureRemote/releaseRemote 负责，此处只落关联表
        Assert.hasText(StringUtil.trim(mapping.getSourceSchema()), "同步任务源 Schema 不能为空");
    }

    private void releaseCapture(Mapping mapping) {
        // Runtime 回收由本机 releaseRemote 负责，此处只清关联表
        captureTaskRelProfile.removeByTaskId(mapping.getId());
    }

    private void removeCustomTable(Mapping mapping, Map<String, String> params) {
        String type = params.get(ConfigConstant.CONFIG_MODEL_TYPE);
        String tableName = params.get("customTable");
        Assert.hasText(tableName, "无自定义表.");
        boolean isSource = StringUtil.equals("source", type);
        List<Table> tables = getCustomTables(mapping, isSource);
        Iterator<Table> iterator = tables.iterator();
        while (iterator.hasNext()) {
            Table t = iterator.next();
            if (StringUtil.equals(t.getName(), tableName)) {
                iterator.remove();
                setCustomTables(mapping, isSource, tables);
                return;
            }
        }
    }

}