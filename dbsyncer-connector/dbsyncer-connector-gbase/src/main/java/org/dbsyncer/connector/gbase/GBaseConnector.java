/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase;

import org.dbsyncer.common.model.Result;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.NumberUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.gbase.constant.GBaseConfigConstant;
import org.dbsyncer.connector.gbase.schema.GBaseSchemaResolver;
import org.dbsyncer.connector.gbase.validator.GBaseConfigValidator;
import org.dbsyncer.sdk.config.CommandConfig;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.config.SqlBuilderConfig;
import org.dbsyncer.sdk.connector.ConfigValidator;
import org.dbsyncer.sdk.connector.ConnectorInstance;
import org.dbsyncer.sdk.connector.ConnectorServiceContext;
import org.dbsyncer.sdk.connector.database.AbstractDatabaseConnector;
import org.dbsyncer.sdk.connector.database.Database;
import org.dbsyncer.sdk.connector.database.DatabaseConnectorInstance;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.enums.ListenerTypeEnum;
import org.dbsyncer.sdk.enums.SqlBuilderEnum;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.listener.DatabaseQuartzListener;
import org.dbsyncer.sdk.listener.Listener;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.MetaInfo;
import org.dbsyncer.sdk.model.PageSql;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.ValidateSyncTask;
import org.dbsyncer.sdk.plugin.PluginContext;
import org.dbsyncer.sdk.plugin.ReaderContext;
import org.dbsyncer.sdk.schema.SchemaResolver;
import org.dbsyncer.sdk.util.PrimaryKeyUtil;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * GBase 8t（Informix 系）连接器实现
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-12-25 18:00
 */
public final class GBaseConnector extends AbstractDatabaseConnector {

    /**
     * 查询当前库中的普通表与视图（排除系统表）
     */
    private static final String QUERY_TABLES = "SELECT t.tabname AS table_name, "
            + "CASE WHEN t.tabtype = 'V' THEN 'VIEW' ELSE 'TABLE' END AS table_type "
            + "FROM systables t "
            + "WHERE t.tabid > 99 AND t.tabtype IN ('T', 'V', 'P') "
            + "ORDER BY t.tabname";

    private static final String QUERY_DATABASES = "SELECT name FROM sysmaster:informix.sysdatabases "
            + "WHERE name NOT IN ('sysmaster', 'sysutils', 'sysadmin', 'sysuser', 'sysmgid') "
            + "ORDER BY name";

    private static final String QUERY_DATABASE_EXISTS = "SELECT COUNT(1) FROM sysmaster:informix.sysdatabases WHERE name = ?";

    private static final String QUERY_TABLE_COLUMNS = "SELECT c.colname, c.coltype FROM systables t "
            + "JOIN syscolumns c ON c.tabid = t.tabid "
            + "WHERE t.tabname = ? ORDER BY c.colno";

    private final GBaseConfigValidator configValidator = new GBaseConfigValidator();
    private final GBaseSchemaResolver schemaResolver = new GBaseSchemaResolver();
    private final Set<String> systemDatabases = Stream.of(GBaseConfigConstant.SYSTEM_DATABASES)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());

    /**
     * 分页大小与页码由 reader 上下文在调用 reader 时提供，SQL 构建阶段读取。
     */
    private final ThreadLocal<int[]> pageState = ThreadLocal.withInitial(() -> new int[]{1, 1000});

    @Override
    public String getConnectorType() {
        return "GBase";
    }

    @Override
    public ConfigValidator getConfigValidator() {
        return configValidator;
    }

    @Override
    public SchemaResolver getSchemaResolver() {
        return schemaResolver;
    }

    @Override
    public Listener getListener(String listenerType) {
        if (ListenerTypeEnum.isTiming(listenerType)) {
            return new DatabaseQuartzListener();
        }
        return null;
    }

    @Override
    public String buildSqlWithQuotation() {
        return "\"";
    }

    /**
     * 根据驱动类型生成对应的 JDBC URL。
     * IBM Informix 驱动使用 jdbc:informix-sqli://，南大通用官方驱动使用 jdbc:gbasedbt-sqli://。
     */
    @Override
    public String buildJdbcUrl(DatabaseConfig config, String database) {
        boolean gbasedbtDriver = GBaseConfigConstant.GBASEDBT_DRIVER.equals(config.getDriverClassName());
        String prefix = gbasedbtDriver
                ? GBaseConfigConstant.GBASEDBT_URL_PREFIX
                : GBaseConfigConstant.INFORMIX_URL_PREFIX;
        String serverKey = gbasedbtDriver ? "GBASEDBTSERVER" : "INFORMIXSERVER";

        StringBuilder url = new StringBuilder(prefix)
                .append(config.getHost()).append(":").append(config.getPort()).append("/");
        if (StringUtil.isNotBlank(database)) {
            url.append(database);
        }
        String serverName = config.getExtInfo() == null ? null
                : config.getExtInfo().getProperty(GBaseConfigConstant.SERVER_NAME);
        if (StringUtil.isNotBlank(serverName)) {
            url.append(":").append(serverKey).append("=").append(serverName);
        }
        return url.toString();
    }

    @Override
    public List<String> getDatabases(DatabaseConnectorInstance connectorInstance) {
        return connectorInstance.execute(databaseTemplate -> {
            List<String> databases = databaseTemplate.queryForList(QUERY_DATABASES, String.class);
            if (CollectionUtils.isEmpty(databases)) {
                return Collections.emptyList();
            }
            return databases.stream()
                    .filter(name -> StringUtil.isNotBlank(name) && !systemDatabases.contains(name.toLowerCase(Locale.ROOT)))
                    .collect(Collectors.toList());
        });
    }

    /**
     * Informix JDBC 连接的 schema 即库名；切换 catalog 时使用目标库重建连接。
     */
    @Override
    public ConnectorInstance connect(DatabaseConfig config, ConnectorServiceContext context) {
        String catalog = context.getCatalog();
        if (StringUtil.isNotBlank(catalog)) {
            DatabaseConfig effectiveConfig = copyDatabaseConfig(config);
            effectiveConfig.setDatabase(catalog);
            effectiveConfig.setUrl(buildJdbcUrl(effectiveConfig, catalog));
            return new DatabaseConnectorInstance(effectiveConfig, catalog, catalog);
        }
        return super.connect(config, context);
    }

    @Override
    public List<Table> getTable(DatabaseConnectorInstance connectorInstance, ConnectorServiceContext context) {
        String database = StringUtil.isNotBlank(context.getCatalog())
                ? context.getCatalog()
                : connectorInstance.getCatalog();
        if (StringUtil.isBlank(database)) {
            return Collections.emptyList();
        }
        DatabaseConfig effectiveConfig = copyDatabaseConfig(connectorInstance.getConfig());
        effectiveConfig.setDatabase(database);
        effectiveConfig.setUrl(buildJdbcUrl(effectiveConfig, database));
        DatabaseConnectorInstance dbInstance = new DatabaseConnectorInstance(effectiveConfig, database, database);
        try {
            return dbInstance.execute(databaseTemplate -> {
                List<Map<String, Object>> rows = databaseTemplate.queryForList(QUERY_TABLES);
                if (CollectionUtils.isEmpty(rows)) {
                    return Collections.emptyList();
                }
                List<Table> tables = new ArrayList<>(rows.size());
                for (Map<String, Object> row : rows) {
                    Object nameValue = row.get("table_name");
                    if (nameValue == null) {
                        continue;
                    }
                    Table table = new Table();
                    table.setName(String.valueOf(nameValue));
                    Object typeValue = row.get("table_type");
                    table.setType(StringUtil.equalsIgnoreCase(TableTypeEnum.VIEW.getCode(),
                            typeValue == null ? null : String.valueOf(typeValue))
                            ? TableTypeEnum.VIEW.getCode() : TableTypeEnum.TABLE.getCode());
                    tables.add(table);
                }
                return tables;
            });
        } finally {
            dbInstance.close();
        }
    }

    @Override
    public String buildCreateDatabaseSql(String databaseName, String schemaName) {
        if (StringUtil.isBlank(databaseName)) {
            return StringUtil.EMPTY;
        }
        return "CREATE DATABASE " + buildWithQuotation(databaseName);
    }

    @Override
    public boolean databaseExists(DatabaseConnectorInstance connectorInstance, String databaseName, String schemaName) {
        if (StringUtil.isBlank(databaseName)) {
            return false;
        }
        Integer count = connectorInstance.execute(databaseTemplate ->
                databaseTemplate.queryForObject(QUERY_DATABASE_EXISTS, Integer.class, databaseName));
        return count != null && count > 0;
    }

    @Override
    public String getTargetTableDDL(DatabaseConnectorInstance targetInstance, String tableName, String sourceDDL) {
        if (StringUtil.isBlank(sourceDDL)) {
            return StringUtil.EMPTY;
        }
        return "CREATE TABLE " + buildWithQuotation(tableName) + " (" + sourceDDL + ")";
    }

    @Override
    public String getSourceTableDDL(DatabaseConnectorInstance sourceInstance, String sourceTableName) {
        if (sourceInstance == null || StringUtil.isBlank(sourceTableName)) {
            return StringUtil.EMPTY;
        }
        List<Map<String, Object>> rows = sourceInstance.execute(databaseTemplate ->
                databaseTemplate.queryForList(QUERY_TABLE_COLUMNS, unquoteIdentifier(sourceTableName)));
        if (CollectionUtils.isEmpty(rows)) {
            return StringUtil.EMPTY;
        }
        List<String> definitions = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            Object colName = row.get("colname");
            Object colType = row.get("coltype");
            if (colName == null || colType == null) {
                continue;
            }
            definitions.add(buildWithQuotation(String.valueOf(colName)) + " "
                    + resolveColumnTypeName(String.valueOf(colName), NumberUtil.toInt(String.valueOf(colType))));
        }
        return StringUtil.join(definitions, StringUtil.COMMA);
    }

    /**
     * Informix systables.syscolumns.coltype 低位是基础 SQL 类型码。
     */
    private String resolveColumnTypeName(String columnName, int colType) {
        switch (colType & 0xFF) {
            case 0:
                return "CHAR";
            case 1:
                return "SMALLINT";
            case 2:
                return "INTEGER";
            case 3:
                return "FLOAT";
            case 4:
                return "SMALLFLOAT";
            case 5:
                return "DECIMAL";
            case 6:
                return "SERIAL";
            case 7:
                return "DATE";
            case 8:
                return "MONEY";
            case 10:
                return "DATETIME";
            case 11:
                return "BYTE";
            case 12:
                return "TEXT";
            case 13:
                return "VARCHAR";
            case 14:
                return "INTERVAL";
            case 15:
                return "NCHAR";
            case 16:
                return "NVARCHAR";
            case 17:
                return "BIGINT";
            case 18:
                return "BIGSERIAL";
            case 19:
                return "LVARCHAR";
            case 20:
                return "BLOB";
            case 21:
                return "CLOB";
            case 22:
                return "BOOLEAN";
            case 23:
                return "BSON";
            case 24:
                return "JSON";
            default:
                throw new GBaseException("Unsupported GBase column type code " + colType + " for column " + columnName);
        }
    }

    private String unquoteIdentifier(String identifier) {
        String result = identifier.trim();
        if (result.length() > 1 && result.startsWith("\"") && result.endsWith("\"")) {
            return result.substring(1, result.length() - 1);
        }
        return result;
    }

    @Override
    public String buildDropTableSql(DatabaseConnectorInstance targetInstance, String tableName) {
        return "DROP TABLE IF EXISTS " + buildWithQuotation(tableName);
    }

    /**
     * Informix 的 SKIP/FIRST 必须位于 SELECT 投影列表（SELECT 关键字之后），
     * 且不支持 ? 参数占位，因此分页大小/偏移量以非负整数直接拼入 SQL。
     */
    @Override
    public String getPageSql(PageSql config) {
        int[] state = pageState.get();
        int pageSize = Math.max(state[0], 1);
        int pageIndex = Math.max(state[1], 1);
        int offset = (pageIndex - 1) * pageSize;
        StringBuilder sql = new StringBuilder(config.getQuerySql());
        appendOrderByPrimaryKeys(sql, config);
        return injectSkipFirst(sql.toString(), offset, pageSize);
    }

    @Override
    public Object[] getPageArgs(ReaderContext context) {
        return new Object[0];
    }

    @Override
    public String getPageCursorSql(PageSql config) {
        if (!PrimaryKeyUtil.isSupportedCursor(config.getFields())) {
            return StringUtil.EMPTY;
        }
        int pageSize = Math.max(pageState.get()[0], 1);
        StringBuilder sql = new StringBuilder(config.getQuerySql());
        buildCursorConditionAndOrderBy(sql, config);
        return injectSkipFirst(sql.toString(), 0, pageSize);
    }

    @Override
    public Object[] getPageCursorArgs(ReaderContext context) {
        Object[] cursors = context.getCursors();
        if (null == cursors || cursors.length == 0) {
            return new Object[0];
        }
        Object[] cursorArgs = buildCursorArgs(cursors);
        return cursorArgs == null ? new Object[0] : cursorArgs;
    }

    /**
     * 划界探点：SKIP/FIRST 已内联为字面量，只需传入游标条件参数。
     */
    @Override
    protected Object[] buildBoundProbeArgs(boolean fromHead, Object[] cursors, int budget) {
        if (fromHead) {
            pageState.set(new int[]{budget, 1});
            return new Object[0];
        }
        pageState.set(new int[]{budget, 1});
        Object[] cursorArgs = buildCursorArgs(cursors);
        return cursorArgs == null ? new Object[0] : cursorArgs;
    }

    @Override
    public Result reader(DatabaseConnectorInstance connectorInstance, ReaderContext context) {
        pageState.set(new int[]{context.getPageSize(), context.getPageIndex()});
        try {
            return super.reader(connectorInstance, context);
        } finally {
            pageState.remove();
        }
    }

    /**
     * 将 SKIP/FIRST 注入 SELECT 投影列表，形如 {@code SELECT SKIP 20 FIRST 10 col1 FROM ...}。
     */
    private String injectSkipFirst(String sql, int offset, int limit) {
        int index = findSelectKeywordIndex(sql);
        if (index < 0) {
            throw new GBaseException("Cannot inject SKIP/FIRST into SQL: " + sql);
        }
        int insertPos = index + "SELECT".length();
        StringBuilder result = new StringBuilder(sql.length() + 40);
        result.append(sql, 0, insertPos);
        if (offset > 0) {
            result.append(" SKIP ").append(offset);
        }
        result.append(" FIRST ").append(limit);
        result.append(sql, insertPos, sql.length());
        return result.toString();
    }

    private int findSelectKeywordIndex(String sql) {
        String upper = sql.toUpperCase(Locale.ROOT);
        int index = upper.indexOf("SELECT");
        while (index >= 0) {
            boolean leftBoundary = index == 0 || !Character.isLetterOrDigit(upper.charAt(index - 1));
            int end = index + "SELECT".length();
            boolean rightBoundary = end >= upper.length() || !Character.isLetterOrDigit(upper.charAt(end));
            if (leftBoundary && rightBoundary) {
                return index;
            }
            index = upper.indexOf("SELECT", end);
        }
        return -1;
    }

    @Override
    public String buildModifyColumnsSql(DatabaseConnectorInstance targetInstance, ValidateSyncTask task,
                                        String targetTableName, List<Field> sourceDefinitions,
                                        List<String> targetColumnNames) {
        if (CollectionUtils.isEmpty(sourceDefinitions) || CollectionUtils.isEmpty(targetColumnNames)) {
            return StringUtil.EMPTY;
        }
        int loopSize = Math.min(sourceDefinitions.size(), targetColumnNames.size());
        List<String> clauses = new ArrayList<>(loopSize);
        for (int i = 0; i < loopSize; i++) {
            Field sourceField = sourceDefinitions.get(i);
            String targetColumn = targetColumnNames.get(i);
            if (sourceField == null || StringUtil.isBlank(targetColumn)) {
                continue;
            }
            clauses.add(String.format(Locale.ROOT, "MODIFY (%s %s)",
                    buildWithQuotation(targetColumn), formatPhysicalType(sourceField)));
        }
        if (clauses.isEmpty()) {
            return StringUtil.EMPTY;
        }
        return String.format(Locale.ROOT, "ALTER TABLE %s %s",
                buildWithQuotation(targetTableName), StringUtil.join(clauses, StringUtil.COMMA));
    }

    /**
     * Informix 无 INSERT IGNORE，使用 MERGE WHEN NOT MATCHED 仅插入不存在的记录。
     */
    @Override
    public String buildInsertSql(SqlBuilderConfig config) {
        return buildMergeSql(config, false);
    }

    /**
     * Informix 11.50+ 支持 MERGE INTO ... USING (SELECT ? AS col ... FROM sysdual)。
     */
    @Override
    public String buildUpsertSql(DatabaseConnectorInstance connectorInstance, SqlBuilderConfig config) {
        return buildMergeSql(config, true);
    }

    private String buildMergeSql(SqlBuilderConfig config, boolean updateMatched) {
        Database database = config.getDatabase();
        List<String> fieldNames = new ArrayList<>();
        List<String> sourceCols = new ArrayList<>();
        List<String> pkConditions = new ArrayList<>();
        List<String> updateSets = new ArrayList<>();
        config.getFields().forEach(f -> {
            String name = database.buildWithQuotation(f.getName());
            fieldNames.add(name);
            sourceCols.add("? AS " + name);
            if (f.isPk()) {
                pkConditions.add("T." + name + " = " + name);
            } else {
                updateSets.add(name + " = " + name);
            }
        });
        if (pkConditions.isEmpty()) {
            throw new GBaseException("GBase merge requires primary key fields.");
        }
        String table = config.getSchema() + database.buildWithQuotation(config.getTableName());
        StringBuilder sql = new StringBuilder(database.generateUniqueCode())
                .append("MERGE INTO ").append(table).append(" AS T ")
                .append("USING (SELECT ").append(StringUtil.join(sourceCols, StringUtil.COMMA))
                .append(" FROM sysmaster:informix.sysdual) AS S ")
                .append("ON ").append(StringUtil.join(pkConditions, " AND "))
                .append(" WHEN NOT MATCHED THEN INSERT (")
                .append(StringUtil.join(fieldNames, StringUtil.COMMA))
                .append(") VALUES (").append(StringUtil.join(fieldNames, StringUtil.COMMA))
                .append(")");
        if (updateMatched && !updateSets.isEmpty()) {
            sql.append(" WHEN MATCHED THEN UPDATE SET ").append(StringUtil.join(updateSets, StringUtil.COMMA));
        }
        return sql.toString();
    }

    /**
     * 基于 JDBC DatabaseMetaData 读取主键与列定义，并将 Informix 的
     * DATETIME YEAR TO FRACTION(5) 等类型名归一化后交给 SchemaResolver。
     */
    @Override
    public List<MetaInfo> getMetaInfo(DatabaseConnectorInstance connectorInstance, ConnectorServiceContext context) {
        List<MetaInfo> metaInfos = super.getMetaInfo(connectorInstance, context);
        for (MetaInfo metaInfo : metaInfos) {
            if (metaInfo.getColumn() != null) {
                for (Field field : metaInfo.getColumn()) {
                    if (StringUtil.isNotBlank(field.getTypeName())) {
                        field.setTypeName(GBaseSchemaResolver.normalizeTypeName(field.getTypeName()));
                    }
                }
            }
        }
        return metaInfos;
    }

    @Override
    public String formatPhysicalType(Field sourceDefinition) {
        if (sourceDefinition == null || StringUtil.isBlank(sourceDefinition.getTypeName())) {
            return super.formatPhysicalType(sourceDefinition);
        }
        String type = GBaseSchemaResolver.normalizeTypeName(sourceDefinition.getTypeName());
        switch (type) {
            case "SERIAL":
                return "INTEGER";
            case "BIGSERIAL":
                return "BIGINT";
            case "FLOAT":
                return "DOUBLE PRECISION";
            default:
                break;
        }
        Field normalized = new Field(sourceDefinition.getName(), type, sourceDefinition.getType(),
                sourceDefinition.isPk(), sourceDefinition.getColumnSize(), sourceDefinition.getRatio());
        return super.formatPhysicalType(normalized);
    }

    @Override
    public String getValidationQuery() {
        return "SELECT 1 FROM sysmaster:informix.sysdual";
    }

    @Override
    protected String getSchema(String schema, Connection connection) {
        return StringUtil.isNotBlank(schema) ? schema : null;
    }

    @Override
    protected String getCatalog(String database, Connection connection) throws java.sql.SQLException {
        return StringUtil.isNotBlank(database) ? database : connection.getCatalog();
    }

    /**
     * 覆写基类写入流程：
     * 1) Informix JDBC 批量执行不支持 JDBC 事务回滚，关闭事务包装按逐条降级处理；
     * 2) MERGE WHEN NOT MATCHED 未命中时受影响行数为 0，按写入成功处理。
     */
    @Override
    public Result writer(DatabaseConnectorInstance connectorInstance, PluginContext context) {
        Result result = runWriterWithoutTransaction(connectorInstance, context);
        if (isInsert(context.getEvent()) || context.isForceUpdate()) {
            if (!result.getFailData().isEmpty()) {
                result.getSuccessData().addAll(result.getFailData());
                result.getFailData().clear();
                result.getError().setLength(0);
            }
        }
        return result;
    }

    private Result runWriterWithoutTransaction(DatabaseConnectorInstance connectorInstance, PluginContext context) {
        String event = context.getEvent();
        List<Map> data = context.getTargetList();
        List<Field> targetFields = context.getTargetFields();
        if (CollectionUtils.isEmpty(targetFields)) {
            throw new org.dbsyncer.sdk.SdkException("writer fields can not be empty.");
        }
        if (CollectionUtils.isEmpty(data)) {
            throw new org.dbsyncer.sdk.SdkException("writer data can not be empty.");
        }
        List<Field> fields = new ArrayList<>(targetFields);
        String executeSql;
        if (isDelete(event)) {
            executeSql = context.getCommand().get(event);
            fields.clear();
            fields.addAll(PrimaryKeyUtil.findExistPrimaryKeyFields(targetFields));
        } else if (context.isForceUpdate()) {
            executeSql = context.getCommand().get(ConnectorConstant.OPERTION_UPSERT);
        } else if (isUpdate(event)) {
            fields.addAll(PrimaryKeyUtil.findPrimaryKeyFields(fields));
            executeSql = context.getCommand().get(event);
        } else {
            executeSql = context.getCommand().get(event);
        }
        if (StringUtil.isBlank(executeSql)) {
            throw new org.dbsyncer.sdk.SdkException("执行SQL不能为空");
        }
        Result result = new Result();
        int[] execute = connectorInstance.execute(databaseTemplate ->
                databaseTemplate.batchUpdate(executeSql, batchRows(fields, data)));
        for (int i = 0; i < execute.length; i++) {
            if (execute[i] == 1 || execute[i] == 2 || execute[i] == -2
                    || (context.isForceUpdate() && execute[i] == 0)) {
                result.getSuccessData().add(data.get(i));
                continue;
            }
            if (isInsert(event) || isUpdate(event)) {
                result.getFailData().add(data.get(i));
                if (StringUtil.isBlank(result.getError())) {
                    result.getError().append("目标表数据可能存在");
                }
            }
        }
        return result;
    }

    private DatabaseConfig copyDatabaseConfig(DatabaseConfig source) {
        DatabaseConfig target = new DatabaseConfig();
        target.setConnectorType(source.getConnectorType());
        target.setDriverClassName(source.getDriverClassName());
        target.setHost(source.getHost());
        target.setPort(source.getPort());
        target.setUsername(source.getUsername());
        target.setPassword(source.getPassword());
        target.setMaxActive(source.getMaxActive());
        target.setKeepAlive(source.getKeepAlive());
        target.setDatabase(source.getDatabase());
        target.setServiceName(source.getServiceName());
        target.setUrl(source.getUrl());
        if (source.getProperties() != null) {
            Properties properties = new Properties();
            properties.putAll(source.getProperties());
            target.setProperties(properties);
        }
        if (source.getExtInfo() != null) {
            Properties extInfo = new Properties();
            extInfo.putAll(source.getExtInfo());
            target.setExtInfo(extInfo);
        }
        return target;
    }
}
