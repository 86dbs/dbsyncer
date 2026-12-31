/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.biz.impl;

import org.dbsyncer.biz.BizException;
import org.dbsyncer.common.util.JsonUtil;
import org.dbsyncer.parser.model.TableGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** 整库编辑请求内的临时映射快照。小任务仅使用一批内存，大任务按行压缩，结束时删除。 */
final class TableGroupSpool implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableGroupSpool.class);
    private static final int BATCH_SIZE = BaseServiceImpl.ManualBatch.SIZE;

    private final List<TableGroup> buffer = new ArrayList<>(BATCH_SIZE);
    private Path file;
    private BufferedWriter writer;
    private boolean finished;

    void append(TableGroup group) {
        if (finished) {
            throw new IllegalStateException("临时表映射已封存");
        }
        if (buffer.size() == BATCH_SIZE) {
            spill();
        }
        buffer.add(group);
    }

    private void spill() {
        try {
            if (file == null) {
                file = Files.createTempFile("dbsyncer-mapping-", ".gz");
                writer = new BufferedWriter(new OutputStreamWriter(
                        new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8));
            }
            for (TableGroup group : buffer) {
                writer.write(JsonUtil.objToJson(group));
                writer.newLine();
            }
            buffer.clear();
        } catch (IOException e) {
            throw new BizException("保存临时表映射失败", e);
        }
    }

    void finish() {
        if (writer != null) {
            spill();
            try {
                writer.close();
                writer = null;
            } catch (IOException e) {
                throw new BizException("完成临时表映射失败", e);
            }
        }
        finished = true;
    }

    void replay(Consumer<List<TableGroup>> consumer) {
        if (!finished) {
            throw new IllegalStateException("临时表映射尚未封存");
        }
        if (file == null) {
            if (!buffer.isEmpty()) {
                consumer.accept(buffer);
            }
            return;
        }
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                new GZIPInputStream(Files.newInputStream(file)), StandardCharsets.UTF_8))) {
            String line;
            List<TableGroup> page = new ArrayList<>(BATCH_SIZE);
            while ((line = reader.readLine()) != null) {
                page.add(JsonUtil.jsonToObj(line, TableGroup.class));
                if (page.size() == BATCH_SIZE) {
                    consumer.accept(page);
                    page = new ArrayList<>(BATCH_SIZE);
                }
            }
            if (!page.isEmpty()) {
                consumer.accept(page);
            }
        } catch (IOException e) {
            throw new BizException("读取临时表映射失败", e);
        }
    }

    @Override
    public void close() {
        try {
            if (writer != null) {
                writer.close();
            }
        } catch (IOException e) {
            LOGGER.warn("关闭临时表映射失败", e);
        } finally {
            if (file != null) {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    LOGGER.warn("清理临时表映射失败：{}", file, e);
                }
            }
        }
    }
}
