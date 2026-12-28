/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */

import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.RandomUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.connector.database.DatabaseConnectorInstance;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

/**
 * 增量压测源库批量 DML：对源表 {@code pt_load_*} 执行增删改，驱动增量同步。
 * <p>通过 {@link #SOURCE_TYPE} 切换 mysql / oracle；Oracle 默认写 {@code XHTB}（同步目标一般为 {@code XHTB2}）。
 *
 * @author wuji
 * @version 1.0.0
 * @date 2026-08-12
 */
public class LoadTestSourceBatchTest {

    private static final String TABLE_PREFIX = "pt_load_";
    private static final String DATABASE = "dbsyncer_load_src";
    private static final String SOURCE_TYPE_MYSQL = "mysql";
    private static final String SOURCE_TYPE_ORACLE = "oracle";
    /**
     * 源库类型，改这里即可切换：{@link #SOURCE_TYPE_MYSQL} / {@link #SOURCE_TYPE_ORACLE}
     */
    private static final String SOURCE_TYPE = SOURCE_TYPE_ORACLE;
    private static final int DEFAULT_TABLE_COUNT = 200;
    private static final int DEFAULT_ROWS_PER_TABLE = 3000;
    private static final int DEFAULT_BATCH_SIZE = 4000;
    private static final int DEFAULT_THREADS = 20;
    private static final String STR = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    private final Logger logger = LoggerFactory.getLogger(getClass());

    /**
     * 批量 INSERT。
     */
    @Test
    public void batchInsert() throws InterruptedException {
        runBatch(DmlType.INSERT, tableCount(), rowsPerTable());
    }

    /**
     * 批量 UPDATE。
     */
    @Test
    public void batchUpdate() throws InterruptedException {
        seedIfEmpty();
        runBatch(DmlType.UPDATE, tableCount(), rowsPerTable());
    }

    /**
     * 批量 DELETE。
     */
    @Test
    public void batchDelete() throws InterruptedException {
        seedIfEmpty();
        runBatch(DmlType.DELETE, tableCount(), rowsPerTable());
    }

    /**
     * 混合 DML（6:3:1），多表轮询。
     */
    @Test
    public void batchMixDml() throws InterruptedException {
        for (int i = 0; i < 2; i++) {
            runBatch(DmlType.MIX, tableCount(), rowsPerTable());
        }

    }

    private void seedIfEmpty() throws InterruptedException {
        final DatabaseConnectorInstance connectorInstance = new DatabaseConnectorInstance(createLoadSrcConfig());
        String table = tableName(1);
        Long count = connectorInstance.execute(template -> template.queryForObject(
                "SELECT COUNT(*) FROM " + tableRef(table), Long.class));
        if (count != null && count > 0) {
            return;
        }
        logger.info("表 {} 无数据，先 seed INSERT", table);
        runBatch(DmlType.INSERT, tableCount(), Math.min(500, rowsPerTable()));
    }

    private void runBatch(DmlType type, int tableCount, int rowsPerTable) throws InterruptedException {
        final DatabaseConnectorInstance connectorInstance = new DatabaseConnectorInstance(createLoadSrcConfig());
        long begin = Instant.now().toEpochMilli();
        final int threadSize = threads();
        final ExecutorService pool = Executors.newFixedThreadPool(threadSize);
        List<String> tables = tableNames(tableCount);
        logger.info("开始 {}，source={}，表数={}，每表行数={}，batch={}，threads={}",
                type, SOURCE_TYPE, tables.size(), rowsPerTable, batchSize(), threadSize);

        for (int t = 0; t < tables.size(); t++) {
            String table = tables.get(t);
            List<Object[]> insertData = new ArrayList<>();
            List<Object[]> updateData = new ArrayList<>();
            List<Object[]> deleteData = new ArrayList<>();
            for (int row = 0; row < rowsPerTable; row++) {
                long id = rowId(t, row);
                DmlType op = resolveOp(type);
                List<Object[]> target = selectBuffer(op, insertData, updateData, deleteData);
                target.add(buildArgs(op, id));
                if (target.size() >= batchSize()) {
                    batchUpdate(connectorInstance, pool, sql(op, table), target, batchSize());
                    target.clear();
                }
            }
            flushRemain(connectorInstance, pool, table, insertData, updateData, deleteData);
        }

        pool.shutdown();
        logger.info("{} 完成，约 {} 行，耗时 {} 秒", type, tableCount * rowsPerTable,
                (Instant.now().toEpochMilli() - begin) / 1000);
    }

    private void flushRemain(DatabaseConnectorInstance connectorInstance, ExecutorService pool, String table,
                             List<Object[]> insertData, List<Object[]> updateData, List<Object[]> deleteData)
            throws InterruptedException {
        if (!CollectionUtils.isEmpty(insertData)) {
            batchUpdate(connectorInstance, pool, sql(DmlType.INSERT, table), insertData, batchSize());
            insertData.clear();
        }
        if (!CollectionUtils.isEmpty(updateData)) {
            batchUpdate(connectorInstance, pool, sql(DmlType.UPDATE, table), updateData, batchSize());
            updateData.clear();
        }
        if (!CollectionUtils.isEmpty(deleteData)) {
            batchUpdate(connectorInstance, pool, sql(DmlType.DELETE, table), deleteData, batchSize());
            deleteData.clear();
        }
    }

    private void batchUpdate(DatabaseConnectorInstance connectorInstance, ExecutorService pool, String sql,
                             List<Object[]> dataList, int batchSize) throws InterruptedException {
        int total = dataList.size();
        int taskSize = total % batchSize == 0 ? total / batchSize : total / batchSize + 1;
        final CountDownLatch latch = new CountDownLatch(taskSize);
        int offset = 0;
        for (int i = 0; i < taskSize; i++) {
            List<Object[]> slice = dataList.stream().skip(offset).limit(batchSize).collect(Collectors.toList());
            offset += batchSize;
            pool.submit(() -> {
                try {
                    connectorInstance.execute(databaseTemplate -> databaseTemplate.batchUpdate(sql, slice));
                } catch (Exception e) {
                    logger.error(e.getMessage(), e);
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
    }

    private static List<Object[]> selectBuffer(DmlType op, List<Object[]> insertData, List<Object[]> updateData,
                                               List<Object[]> deleteData) {
        if (op == DmlType.UPDATE) {
            return updateData;
        }
        if (op == DmlType.DELETE) {
            return deleteData;
        }
        return insertData;
    }

    private static Object[] buildArgs(DmlType type, long id) {
        switch (type) {
            case INSERT:
                return new Object[]{id, randomPayload(32)};
            case UPDATE:
                return new Object[]{randomPayload(32), id};
            case DELETE:
                return new Object[]{id};
            default:
                throw new IllegalStateException("unsupported: " + type);
        }
    }

    private static DmlType resolveOp(DmlType type) {
        if (type != DmlType.MIX) {
            return type;
        }
        double r = ThreadLocalRandom.current().nextDouble();
        if (r < 0.6) {
            return DmlType.INSERT;
        }
        if (r < 0.9) {
            return DmlType.UPDATE;
        }
        return DmlType.DELETE;
    }

    private static String sql(DmlType type, String table) {
        if (isOracle()) {
            return oracleSql(type, table);
        }
        String fq = tableRef(table);
        switch (type) {
            case INSERT:
                return "INSERT INTO " + fq + " (`id`, `payload`) VALUES (?, ?)"
                        + " ON DUPLICATE KEY UPDATE `payload` = VALUES(`payload`)";
            case UPDATE:
                return "UPDATE " + fq + " SET `payload` = ? WHERE `id` = ?";
            case DELETE:
                return "DELETE FROM " + fq + " WHERE `id` = ?";
            default:
                throw new IllegalStateException("unsupported: " + type);
        }
    }

    private static String oracleSql(DmlType type, String table) {
        String fq = tableRef(table);
        switch (type) {
            case INSERT:
                // 主键冲突时更新 payload，便于并发重复跑
                return "MERGE INTO " + fq + " t USING (SELECT ? AS id, ? AS payload FROM dual) s"
                        + " ON (t.id = s.id)"
                        + " WHEN MATCHED THEN UPDATE SET t.payload = s.payload"
                        + " WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (s.id, s.payload)";
            case UPDATE:
                return "UPDATE " + fq + " SET payload = ? WHERE id = ?";
            case DELETE:
                return "DELETE FROM " + fq + " WHERE id = ?";
            default:
                throw new IllegalStateException("unsupported: " + type);
        }
    }

    private static String tableRef(String table) {
        if (isOracle()) {
            return oracleSchema() + "." + table.toUpperCase();
        }
        return "`" + DATABASE + "`.`" + table + "`";
    }

    private static List<String> tableNames(int tableCount) {
        List<String> names = new ArrayList<>(tableCount);
        for (int i = 1; i <= tableCount; i++) {
            names.add(tableName(i));
        }
        return names;
    }

    private static String tableName(int index) {
        return TABLE_PREFIX + String.format("%03d", index);
    }

    private static long rowId(int tableIndex, int rowIndex) {
        return (tableIndex + 1L) * 1_000_000L + rowIndex + 1;
    }

    private static String randomPayload(int len) {
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            int r = RandomUtil.nextInt(0, STR.length());
            sb.append(StringUtil.substring(STR, r, r + 1));
        }
        return sb.toString();
    }

    private static int tableCount() {
        return intProperty("loadtest.source.table.count", DEFAULT_TABLE_COUNT);
    }

    private static int rowsPerTable() {
        return intProperty("loadtest.source.rows.per.table", DEFAULT_ROWS_PER_TABLE);
    }

    private static int batchSize() {
        return intProperty("loadtest.source.batch.size", DEFAULT_BATCH_SIZE);
    }

    private static int threads() {
        return intProperty("loadtest.source.threads", DEFAULT_THREADS);
    }

    private static int intProperty(String key, int defaultValue) {
        String value = System.getProperty(key);
        if (StringUtil.isBlank(value)) {
            return defaultValue;
        }
        return Integer.parseInt(value.trim());
    }

    private DatabaseConfig createLoadSrcConfig() {
        return isOracle() ? createLoadSrcOracleConfig() : createLoadSrcMysqlConfig();
    }

    private DatabaseConfig createLoadSrcMysqlConfig() {
        DatabaseConfig config = new DatabaseConfig();
        String host = System.getProperty("loadtest.source.host", "127.0.0.1");
        String port = System.getProperty("loadtest.source.port", "3306");
        String user = System.getProperty("loadtest.source.user", "root");
        String password = System.getProperty("loadtest.source.password", "123456");
        config.setUrl(String.format(
                "jdbc:mysql://%s:%s/%s?rewriteBatchedStatements=true&useUnicode=true&characterEncoding=UTF8"
                        + "&serverTimezone=Asia/Shanghai&useSSL=false&verifyServerCertificate=false"
                        + "&autoReconnect=true&failOverReadOnly=false&tinyInt1isBit=false",
                host, port, DATABASE));
        config.setUsername(user);
        config.setPassword(password);
        config.setDriverClassName("com.mysql.cj.jdbc.Driver");
        return config;
    }

    /**
     * Oracle 源库配置。默认 SID 模式；若指定 {@code loadtest.source.serviceName} 则改用 Service Name。
     */
    private DatabaseConfig createLoadSrcOracleConfig() {
        DatabaseConfig config = new DatabaseConfig();
        String host = System.getProperty("loadtest.source.host", "192.168.231.2");
        String port = System.getProperty("loadtest.source.port", "1521");
        String user = System.getProperty("loadtest.source.user", "XHTB");
        String password = System.getProperty("loadtest.source.password", "123");
        String serviceName = System.getProperty("loadtest.source.serviceName", "");
        String sid = System.getProperty("loadtest.source.sid", "ORCL");
        String url;
        if (StringUtil.isNotBlank(serviceName)) {
            url = String.format("jdbc:oracle:thin:@%s:%s/%s", host, port, serviceName);
        } else {
            url = String.format("jdbc:oracle:thin:@%s:%s:%s", host, port, sid);
        }
        config.setUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setDriverClassName("oracle.jdbc.OracleDriver");
        return config;
    }

    private static boolean isOracle() {
        return SOURCE_TYPE_ORACLE.equalsIgnoreCase(SOURCE_TYPE);
    }

    private static String oracleSchema() {
        String schema = System.getProperty("loadtest.source.schema", "XHTB");
        return schema.trim().toUpperCase();
    }

    private enum DmlType {
        INSERT, UPDATE, DELETE, MIX
    }
}
