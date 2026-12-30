/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.sdk.util;

import org.dbsyncer.common.enums.CommonTaskStatusEnum;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.sdk.enums.DatabaseSyncDetailTypeEnum;
import org.dbsyncer.sdk.model.CommonTaskSnapshot;
import org.dbsyncer.sdk.model.DatabaseSyncTask;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

/**
 * 整库迁移任务进度：按组合模式计算（仅结构 / 仅数据 / 都同步）。
 * <p>结构+数据都开时分阶段：结构未完按结构表进度 0~100；结构完成后按数据行级进度重新从 0~100。
 * <p>数据阶段按「表等权」汇总各表行级完成度，避免仅少数表回写 sourceTotal 时全局分母偏小导致进度虚高。
 *
 * @author wuji
 * @version 1.0.0
 */
public final class DatabaseSyncProgressUtil {

    private static final BigDecimal HUNDRED = new BigDecimal("100");
    private static final BigDecimal ONE = BigDecimal.ONE;

    private DatabaseSyncProgressUtil() {
    }

    /**
     * 计算进度百分比 0~100。
     *
     * @param task                任务配置（开关）
     * @param tableGroupSize      表映射总数
     * @param roundDone           任务级 Meta 是否本轮已完成（STATE=DONE）
     * @param tableSnapshots      各表明细 Meta 快照（可含 null）
     * @param syncedRowsPerTable  各表已同步行（与 snapshots 同序，可空）
     * @param sourceTotalPerTable 各表源端总行（与 snapshots 同序，可空；无缓存为 0）
     */
    public static BigDecimal calculateProgressPercent(DatabaseSyncTask task, int tableGroupSize,
                                                      boolean roundDone,
                                                      List<CommonTaskSnapshot> tableSnapshots,
                                                      List<Long> syncedRowsPerTable,
                                                      List<Long> sourceTotalPerTable) {
        return calculateProgressPercent(task, tableGroupSize, roundDone, countSchemaDoneTables(tableSnapshots),
                tableWeightedDataRatio(tableSnapshots, syncedRowsPerTable, sourceTotalPerTable, tableGroupSize));
    }

    /** 供分页汇总调用，数据进度为每表完成比例之和除以表总数。 */
    public static BigDecimal calculateProgressPercent(DatabaseSyncTask task, int tableGroupSize, boolean roundDone,
                                                      int schemaDone, BigDecimal dataPart) {
        if (task == null) {
            return null;
        }
        if (roundDone) {
            return new BigDecimal("100.00");
        }
        boolean schema = task.isEnableCopySchema();
        boolean data = task.isEnableCopyData();
        if (!schema && !data) {
            return null;
        }
        if (schema && !data) {
            return ratioPercent(schemaDone, tableGroupSize);
        }
        if (!schema) {
            return dataPart.multiply(HUNDRED).setScale(2, RoundingMode.HALF_UP);
        }
        // 都同步：结构阶段满 100 后再进入数据阶段（数据进度重新从 0 计）
        BigDecimal schemaPart = ratio(schemaDone, tableGroupSize);
        if (schemaPart.compareTo(ONE) < 0) {
            return schemaPart.multiply(HUNDRED).setScale(2, RoundingMode.HALF_UP);
        }
        return dataPart.multiply(HUNDRED).setScale(2, RoundingMode.HALF_UP);
    }

    /**
     * 列表展示的已完成表数：启用阶段均已完成的表。
     */
    public static int countCompletedTables(DatabaseSyncTask task, int totalTableCount, boolean roundDone,
                                           List<CommonTaskSnapshot> tableSnapshots) {
        if (task == null) {
            return 0;
        }
        if (roundDone && totalTableCount > 0) {
            return totalTableCount;
        }
        if (totalTableCount <= 0 || CollectionUtils.isEmpty(tableSnapshots)) {
            return 0;
        }
        int count = 0;
        for (CommonTaskSnapshot tableSnapshot : tableSnapshots) {
            if (isTableFullyDone(task, tableSnapshot)) {
                count++;
            }
        }
        return Math.min(count, totalTableCount);
    }

    /**
     * 数据进度：每张表等权。单表完成度 = 已完成 1；有 sourceTotal 则 synced/source；否则 0。
     */
    private static BigDecimal tableWeightedDataRatio(List<CommonTaskSnapshot> tableSnapshots,
                                                     List<Long> syncedRowsPerTable,
                                                     List<Long> sourceTotalPerTable,
                                                     int tableGroupSize) {
        if (tableGroupSize <= 0) {
            return BigDecimal.ZERO;
        }
        if (CollectionUtils.isEmpty(tableSnapshots)) {
            return BigDecimal.ZERO;
        }
        boolean hasPerTable = !CollectionUtils.isEmpty(syncedRowsPerTable)
                && !CollectionUtils.isEmpty(sourceTotalPerTable)
                && syncedRowsPerTable.size() == tableSnapshots.size()
                && sourceTotalPerTable.size() == tableSnapshots.size();
        if (!hasPerTable) {
            return ratio(countDataDoneTables(tableSnapshots), tableGroupSize);
        }
        BigDecimal sum = BigDecimal.ZERO;
        int n = Math.min(tableGroupSize, tableSnapshots.size());
        for (int i = 0; i < n; i++) {
            sum = sum.add(singleTableDataRatio(tableSnapshots.get(i),
                    syncedRowsPerTable.get(i), sourceTotalPerTable.get(i)));
        }
        return sum.divide(BigDecimal.valueOf(tableGroupSize), 6, RoundingMode.HALF_UP);
    }

    public static BigDecimal singleTableDataRatio(CommonTaskSnapshot snapshot, Long syncedRows, Long sourceTotal) {
        if (snapshot != null
                && DatabaseSyncDetailTypeEnum.isDataPhaseDone(snapshot.getStep(), snapshot.getStatus())) {
            return ONE;
        }
        long source = sourceTotal == null ? 0L : Math.max(0L, sourceTotal);
        if (source <= 0L) {
            return BigDecimal.ZERO;
        }
        long synced = syncedRows == null ? 0L : Math.max(0L, syncedRows);
        return ratio(Math.min(synced, source), source);
    }

    private static BigDecimal ratioPercent(long completed, long total) {
        return ratio(completed, total).multiply(HUNDRED).setScale(2, RoundingMode.HALF_UP);
    }

    private static BigDecimal ratio(long completed, long total) {
        if (total <= 0) {
            return BigDecimal.ZERO;
        }
        long capped = Math.min(Math.max(completed, 0L), total);
        return BigDecimal.valueOf(capped)
                .divide(BigDecimal.valueOf(total), 6, RoundingMode.HALF_UP);
    }

    public static int countSchemaDoneTables(List<CommonTaskSnapshot> tableSnapshots) {
        if (CollectionUtils.isEmpty(tableSnapshots)) {
            return 0;
        }
        int count = 0;
        for (CommonTaskSnapshot tableSnapshot : tableSnapshots) {
            if (tableSnapshot != null
                    && DatabaseSyncDetailTypeEnum.isSchemaPhaseDone(tableSnapshot.getStep(), tableSnapshot.getStatus())) {
                count++;
            }
        }
        return count;
    }

    public static int countDataDoneTables(List<CommonTaskSnapshot> tableSnapshots) {
        if (CollectionUtils.isEmpty(tableSnapshots)) {
            return 0;
        }
        int count = 0;
        for (CommonTaskSnapshot tableSnapshot : tableSnapshots) {
            if (tableSnapshot != null
                    && DatabaseSyncDetailTypeEnum.isDataPhaseDone(tableSnapshot.getStep(), tableSnapshot.getStatus())) {
                count++;
            }
        }
        return count;
    }

    public static boolean isTableFullyDone(DatabaseSyncTask task, CommonTaskSnapshot tableSnapshot) {
        if (tableSnapshot == null) {
            return false;
        }
        if (task.isEnableCopySchema()
                && !DatabaseSyncDetailTypeEnum.isSchemaPhaseDone(tableSnapshot.getStep(), tableSnapshot.getStatus())) {
            return false;
        }
        if (task.isEnableCopyData()
                && !DatabaseSyncDetailTypeEnum.isDataPhaseDone(tableSnapshot.getStep(), tableSnapshot.getStatus())) {
            return false;
        }
        return task.isEnableCopySchema() || task.isEnableCopyData();
    }

    /**
     * 任务级 Meta.state 是否为本轮已完成（与 {@link org.dbsyncer.common.enums.CommonTaskStatusEnum#DONE} 同码）。
     */
    public static boolean isRoundDone(Integer metaState) {
        return CommonTaskStatusEnum.isDone(metaState);
    }
}
