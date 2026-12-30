/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.biz.model;

import org.dbsyncer.sdk.enums.DatabaseSyncDetailTypeEnum;
import org.dbsyncer.sdk.model.CommonTaskSnapshot;
import org.dbsyncer.sdk.model.DatabaseSyncTask;
import org.dbsyncer.sdk.util.DatabaseSyncProgressUtil;

import java.math.BigDecimal;
import java.math.RoundingMode;

/** 整库列表只保留累计值，不保留每张表的快照。 */
public final class TableProgressBundle {

    private final DatabaseSyncTask task;
    private final int tableCount;
    private int samples;
    private int completed;
    private int schemaDone;
    private long syncedRows;
    private long sourceTotal;
    private BigDecimal dataSum = BigDecimal.ZERO;

    public TableProgressBundle(DatabaseSyncTask task, int tableCount) {
        this.task = task;
        this.tableCount = tableCount;
    }

    public void addTable(CommonTaskSnapshot snapshot, long synced, long total) {
        syncedRows += Math.max(0L, synced);
        sourceTotal += Math.max(0L, total);
        if (DatabaseSyncProgressUtil.isTableFullyDone(task, snapshot)) {
            completed++;
        }
        if (snapshot != null && DatabaseSyncDetailTypeEnum.isSchemaPhaseDone(snapshot.getStep(), snapshot.getStatus())) {
            schemaDone++;
        }
        if (samples++ < tableCount && task.isEnableCopyData()) {
            dataSum = dataSum.add(DatabaseSyncProgressUtil.singleTableDataRatio(snapshot, synced, total));
        }
    }

    public BigDecimal progress(boolean done) {
        BigDecimal data = tableCount <= 0 ? BigDecimal.ZERO
                : dataSum.divide(BigDecimal.valueOf(tableCount), 6, RoundingMode.HALF_UP);
        return DatabaseSyncProgressUtil.calculateProgressPercent(task, tableCount, done, schemaDone, data);
    }

    public int completed(boolean done) {
        return done ? tableCount : Math.min(tableCount, completed);
    }

    public int getSchemaDone() {
        return schemaDone;
    }

    public long sumSyncedRows() {
        return syncedRows;
    }

    public long sumSourceTotal() {
        return sourceTotal;
    }
}
