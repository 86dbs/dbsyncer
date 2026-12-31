/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.biz.task;

import org.dbsyncer.biz.MappingTableCatalog;
import org.dbsyncer.biz.ValidateSyncService;
import org.dbsyncer.common.dispatch.AbstractDispatchTask;
import org.dbsyncer.common.enums.DispatchTaskEnum;
import org.dbsyncer.parser.ValidateSyncProfile;
import org.dbsyncer.parser.util.ConnectorServiceContextUtil;
import org.dbsyncer.sdk.model.ValidateSyncTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

/**
 * 订正校验任务异步匹配相似表
 *
 * @author AE86
 * @version 1.0.0
 * @date 2026/4/8
 */
@Service
public final class ValidateSyncMatchTableTask extends AbstractDispatchTask {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private ValidateSyncService validateSyncService;

    @Resource
    private ValidateSyncProfile validateSyncProfile;

    @Resource
    private MappingTableCatalog tableCatalog;

    private String taskId;

    @Override
    public DispatchTaskEnum getType() {
        return DispatchTaskEnum.VALIDATE_SYNC_MATCH_TABLE;
    }

    @Override
    public String getUniqueId() {
        return taskId;
    }

    @Override
    public void execute() {
        ValidateSyncTask task = validateSyncProfile.get(taskId);
        if (task == null) {
            logger.warn("ValidateSyncTask not found, skip match table, taskId={}", taskId);
            return;
        }
        tableCatalog.match(ConnectorServiceContextUtil.buildConnectorServiceContext(task, true),
                ConnectorServiceContextUtil.buildConnectorServiceContext(task, false),
                (sources, targets) -> validateSyncService.addMatchedTables(taskId, sources, targets),
                () -> validateSyncService.finishMatchedTables(taskId));
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

}
