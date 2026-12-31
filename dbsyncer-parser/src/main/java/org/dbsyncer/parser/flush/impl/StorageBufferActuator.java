/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.parser.flush.impl;

import org.dbsyncer.common.config.StorageConfig;
import org.dbsyncer.parser.ParserException;
import org.dbsyncer.parser.flush.AbstractBufferActuator;
import org.dbsyncer.parser.model.StorageRequest;
import org.dbsyncer.parser.model.StorageResponse;
import org.dbsyncer.sdk.enums.StorageEnum;
import org.dbsyncer.sdk.storage.StorageService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executor;

/**
 * 持久化执行器
 *
 * @author AE86
 * @version 1.0.0
 * @date 2023-03-27 16:50
 */
@Component
public final class StorageBufferActuator extends AbstractBufferActuator<StorageRequest, StorageResponse> {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    @Resource
    private StorageConfig storageConfig;

    @Resource
    private StorageService storageService;

    @Resource
    private Executor storageExecutor;

    @PostConstruct
    private void init() {
        Assert.isTrue(storageConfig.getBufferPullCount() > 0, "dbsyncer.storage.buffer-pull-count 必须大于 0");
        Assert.isTrue(storageConfig.getBufferWriterCount() > 0, "dbsyncer.storage.buffer-writer-count 必须大于 0");
        setConfig(storageConfig);
        buildConfig();
    }

    @Override
    protected String getPartitionKey(StorageRequest request) {
        return request.getTaskDetailShardId();
    }

    @Override
    protected void partition(StorageRequest request, StorageResponse response) {
        response.setTaskDetailShardId(request.getTaskDetailShardId());
        response.getDataList().add(request.getRow());
    }

    @Override
    public void pull(StorageResponse response) {
        String shardId = response.getTaskDetailShardId();
        // process 返回后会清空响应，异步任务独立持有本轮数据。
        List<Map> rows = new ArrayList<>(response.getDataList());
        int writerCount = getBufferWriterCount();
        storageExecutor.execute(() -> writeBatches(shardId, rows, writerCount));
    }

    private void writeBatches(String shardId, List<Map> rows, int writerCount) {
        int start = 0;
        while (start < rows.size()) {
            int end = start + Math.min(writerCount, rows.size() - start);
            try {
                storageService.addBatch(StorageEnum.TASK_DETAIL, shardId, rows.subList(start, end));
            } catch (RuntimeException e) {
                // 已成功的批次不重复提交，后续独立明细继续写入。
                logger.error("任务明细写入失败，分片={}，起始位置={}，条数={}", shardId, start, end - start, e);
            }
            start = end;
        }
    }

    @Override
    protected boolean shouldRetryOffer(StorageRequest request) {
        // 已生成的明细在任务停止后仍需入队。
        return true;
    }

    @Override
    protected void offerFailed(BlockingQueue<StorageRequest> queue, StorageRequest request) {
        // 主动消费一轮，避免生产者与定时消费共用调度线程时互相等待。
        do {
            if (Thread.currentThread().isInterrupted()) {
                throw new ParserException("任务明细入队被中断，分片=" + request.getTaskDetailShardId());
            }
            run();
        } while (!queue.offer(request));
    }

    @Override
    public Executor getExecutor() {
        return storageExecutor;
    }
}