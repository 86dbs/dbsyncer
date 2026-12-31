/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.biz;

import org.dbsyncer.biz.vo.ValidateSyncListVO;
import org.dbsyncer.biz.vo.ValidateSyncTaskVO;
import org.dbsyncer.common.model.Paging;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.sdk.model.Table;

import java.util.List;
import java.util.Map;

public interface ValidateSyncService {

    /**
     * 获取任务
     */
    ValidateSyncTaskVO get(String id);

    /**
     * 添加任务
     */
    String add(Map<String, String> params);

    /**
     * 修改任务
     */
    String edit(Map<String, String> params);

    /**
     * 复制任务
     *
     * @param id       源任务 ID
     * @param username 操作者用户名（用于授予新资源 ACL）
     */
    String copy(String id, String username);

    /**
     * 删除任务
     */
    String delete(String id);

    /**
     * 启动任务
     */
    String start(String id);

    /**
     * 停止任务
     */
    String stop(String id);

    /**
     * 搜索任务（列表轻量字段，不含完整配置/连接器敏感信息）
     */
    Paging<ValidateSyncListVO> search(Map<String, String> params);

    /**
     * 搜索表关系
     */
    Paging<TableGroup> searchTableGroup(Map<String, String> params);

    /**
     * 分页搜索校验任务表（用于下拉框远程搜索）
     */
    Paging<Table> searchTables(Map<String, String> params);

    /**
     * 获取结果
     */
    Object result(String id);

    /**
     * 刷新表列表
     */
    String refreshTables(String id);

    /**
     * 刷新表字段
     */
    String refreshFields(String id);

    /**
     * 分页查询校验结果明细
     *
     * @param params 包含 taskId、pageNum、pageSize；可选 lite=true 列表不查 CONTENT
     * @return 分页结果
     */
    Paging searchResult(Map<String, String> params);

    /**
     * 按明细主键查询单条（含完整 CONTENT）。
     *
     * @param taskId 校验任务ID(明细分表定位)
     * @param id     明细 ID
     * @return 单条 Map，不存在返回 null
     */
    Object getValidateResultDetail(String taskId, String id);

    /**
     * 对单条校验明细中尚未订正的差异执行手动订正。
     *
     * @param taskId   校验任务ID(明细分表定位)
     * @param detailId 明细主键
     * @return 更新后的明细
     */
    Object manualReviseDetail(String taskId, String detailId);

    String addTableGroup(Map<String, String> params);

    /**
     * 批量新增表映射；遇重复跳过；收尾只对齐一次明细（匹配相似表等场景）。
     */
    void addTableGroupBatch(Map<String, String> params);

    /** 按批保存已经确认的同名表，最后统一同步明细。 */
    int addMatchedTables(String taskId, List<String> sources, List<String> targets);

    void finishMatchedTables(String taskId);

    String editTableGroup(Map<String, String> params);

    String removeTableGroup(String id, String ids);
}
