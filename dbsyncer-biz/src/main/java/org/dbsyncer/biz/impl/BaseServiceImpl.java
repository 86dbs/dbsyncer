/**
 * DBSyncer Copyright 2020-2024 All Rights Reserved.
 */
package org.dbsyncer.biz.impl;

import org.dbsyncer.biz.RepeatedTableGroupException;
import org.dbsyncer.common.enums.CommonTaskStatusEnum;
import org.dbsyncer.parser.TableGroupProfile;
import org.dbsyncer.parser.TaskMetaProfile;
import org.dbsyncer.parser.model.Meta;
import org.dbsyncer.parser.model.TableGroup;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.model.NoticeContent;
import org.dbsyncer.sdk.notice.MessageService;
import org.dbsyncer.sdk.util.PrimaryKeyUtil.MissingPrimaryKeyException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Consumer;

public class BaseServiceImpl {

    private static final Logger LOGGER = LoggerFactory.getLogger(BaseServiceImpl.class);

    @Resource
    private TaskMetaProfile taskMetaProfile;

    @Resource
    private MessageService messageService;

    /**
     * 驱动启停锁
     */
    protected static final Object LOCK = new Object();

    protected boolean isRunning(String taskId) {
        Meta meta = taskMetaProfile.getMeta(taskId);
        if (null != meta) {
            int state = meta.getState();
            return CommonTaskStatusEnum.isRunning(state);
        }
        return false;
    }

    protected void assertRunning(String taskId) {
        synchronized (LOCK) {
            Assert.isTrue(!isRunning(taskId), "任务正在运行, 请先停止.");
        }
    }

    /**
     * 发送通知消息
     */
    protected void sendNotifyMessage(NoticeContent content) {
        messageService.sendMessage(content);
    }

    protected Map<String, String> matchedParams(String source, String target) {
        Map<String, String> params = new HashMap<>();
        params.put("sourceTable", source);
        params.put("targetTable", target);
        params.put("sourceType", TableTypeEnum.TABLE.getCode());
        params.put("targetType", TableTypeEnum.TABLE.getCode());
        return params;
    }

    /** 手动映射包含字段、主键和命令。只保留当前批次的完整对象，统计任务只需要 ID。 */
    protected static final class ManualBatch implements Consumer<TableGroup> {
        static final int SIZE = 100;
        private final TableGroupProfile profile;
        private final List<TableGroup> pending = new ArrayList<>(SIZE);
        private final List<String> ids;
        private final int baseIndex;
        private int saved;
        private String firstId;

        ManualBatch(TableGroupProfile profile, String taskId, boolean collectIds) {
            this.profile = profile;
            this.baseIndex = profile.getTableGroupCount(taskId);
            this.ids = collectIds ? new ArrayList<>() : null;
        }

        @Override
        public void accept(TableGroup group) {
            group.setIndex(baseIndex + saved + pending.size() + 1);
            pending.add(group);
            if (pending.size() == SIZE) {
                flush();
            }
        }

        void flush() {
            if (pending.isEmpty()) {
                return;
            }
            profile.addTableGroupBatch(pending);
            if (saved == 0) {
                firstId = pending.get(0).getId();
            }
            if (ids != null) {
                for (TableGroup group : pending) {
                    ids.add(group.getId());
                }
            }
            saved += pending.size();
            pending.clear();
        }

        int count() {
            return saved;
        }

        List<String> ids() {
            return ids;
        }

        String result() {
            return saved == 0 ? "" : saved == 1 ? firstId : String.valueOf(saved);
        }
    }

    /** 一批只保留 PAGE_SIZE 组字段，全部批次结束后由目录匹配器统一汇总。 */
    protected int writeMatchedTables(String taskId, List<String> sources, List<String> targets,
                                     TableGroupProfile tableGroupProfile, Object lock,
                                     BiFunction<String, String, TableGroup> create) {
        Assert.isTrue(sources.size() == targets.size(), "数据源表和目标源表关系必须为一组");
        int added = 0;
        for (int start = 0; start < sources.size(); start += ConfigConstant.PAGE_SIZE) {
            int end = Math.min(start + ConfigConstant.PAGE_SIZE, sources.size());
            synchronized (lock) {
                assertRunning(taskId);
                int baseIndex = tableGroupProfile.getTableGroupCount(taskId);
                List<TableGroup> batch = new ArrayList<>(end - start);
                int skipped = 0;
                String firstFailure = null;
                for (int i = start; i < end; i++) {
                    try {
                        TableGroup group = create.apply(sources.get(i), targets.get(i));
                        group.setIndex(baseIndex + batch.size() + 1);
                        batch.add(group);
                    } catch (RepeatedTableGroupException ignored) {
                        // 支持中断后重新匹配。
                    } catch (MissingPrimaryKeyException e) {
                        // 仅自动匹配跳过无主键表，保留手动添加时的校验提示。
                        if (skipped == 0) {
                            firstFailure = sources.get(i) + " -> " + targets.get(i) + "，" + e.getMessage();
                        }
                        skipped++;
                    }
                }
                if (skipped > 0) {
                    LOGGER.warn("自动匹配任务 {} 本批跳过 {} 组缺少主键的映射，首组：{}", taskId, skipped, firstFailure);
                }
                if (!batch.isEmpty()) {
                    tableGroupProfile.addTableGroupBatch(batch);
                    added += batch.size();
                }
            }
        }
        return added;
    }
}
