/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.spi;

import org.dbsyncer.sdk.listener.ChangedEvent;
import org.dbsyncer.sdk.model.BufferActuatorMetric;

import java.util.List;

/**
 * 增量缓存执行器路由
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-08-12
 */
public interface BufferActuatorRouterService {

    /** 动态分流时可省去绑定阶段的完整表名列表。 */
    default boolean requiresSourceTableNames() {
        return true;
    }

    /**
     * 绑定同步任务的增量执行器。
     *
     * @param taskId           同步任务ID
     * @param sourceTableNames 源表名列表
     * @param channelSize      执行器数
     */
    void bind(String taskId, List<String> sourceTableNames, int channelSize);

    /**
     * 解绑并停止该驱动下的执行器。
     *
     * @param taskId 同步任务ID
     */
    void unbind(String taskId);

    /**
     * 投递增量变更事件。
     *
     * @param taskId 同步任务ID
     * @param event  变更事件
     */
    void execute(String taskId, ChangedEvent event);

    /**
     * 路由内所有执行器队列堆积总数（不含通用执行器）。
     *
     * @return 堆积数
     */
    long getQueueSize();

    /**
     * 路由内所有执行器队列容量总和（不含通用执行器）。
     *
     * @return 容量
     */
    long getQueueCapacity();

    /**
     * 执行器监控快照。
     *
     * @return 快照列表，无执行器时返回空列表
     */
    List<BufferActuatorMetric> listMetrics();
}
