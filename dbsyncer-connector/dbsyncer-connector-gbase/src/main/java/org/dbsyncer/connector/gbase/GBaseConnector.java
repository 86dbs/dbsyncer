/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.gbase;

import org.dbsyncer.common.model.Result;
import org.dbsyncer.common.util.CollectionUtils;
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
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
            + "WHERE t.tabid > 99 AND t.tabtype IN ('T', 'V', 'P') ";

    private static final String QUERY_DATABASES = "SELECT name FROM sysmaster:sysdatabases "
            + "WHERE name NOT IN ('sysmaster', 'sysutils', 'sysadmin', 'sysuser', 'sysmgid') "
            + "ORDER BY name";

    private static final String QUERY_DATABASE_EXISTS = "SELECT COUNT(1) FROM sysmaster:sysdatabases WHERE name = ?";

    private static final Pattern SELECT_PREFIX = Pattern.compile(
            "(?is)^(?:\\s++|/\\*.*?\\*/|--[^\\r\\n]*[\\r\\n])*SELECT\\b");

    private final GBaseConfigValidator configValidator = new GBaseConfigValidator();
    private final GBaseSchemaResolver schemaResolver = new GBaseSchemaResolver();
    private final Set<String> systemDatabases = Stream.of(GBaseConfigConstant.SYSTEM_DATABASES)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());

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
    public String buildWithQuotation(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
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

    @Override
    protected String resolveSchemaOrCatalog(CommandConfig config) {
        return config == null || StringUtil.isBlank(config.getSchema()) ? StringUtil.EMPTY : config.getSchema();
    }

    @Override
    public ConnectorInstance connect(DatabaseConfig config, ConnectorServiceContext context) {
        return openDatabase(config, context.getCatalog(), context.getSchema());
    }

    private DatabaseConnectorInstance openDatabase(DatabaseConfig config, String catalog, String schema) {
        DatabaseConfig effective = copyDatabaseConfig(config);
        String database = StringUtil.getIfBlank(catalog, config.getDatabase());
        effective.setDatabase(database);
        effective.setUrl(buildJdbcUrl(effective, database));
        // SQL 使用双引号标识符，旧配置也需要启用此选项。
        effective.getProperties().setProperty("DELIMIDENT", "Y");
        return new DatabaseConnectorInstance(effective, catalog, schema);
    }

    @Override
    public List<Table> getTable(DatabaseConnectorInstance connectorInstance, ConnectorServiceContext context) {
        String database = context.getCatalog();
        boolean switchDatabase = StringUtil.isNotBlank(database)
                && !database.equals(connectorInstance.getConfig().getDatabase());
        DatabaseConnectorInstance dbInstance = switchDatabase
                ? openDatabase(connectorInstance.getConfig(), database, context.getSchema()) : connectorInstance;
        try {
            return dbInstance.execute(databaseTemplate -> {
                String owner = context.getSchema();
                List<Map<String, Object>> rows = StringUtil.isBlank(owner)
                        ? databaseTemplate.queryForList(QUERY_TABLES + "ORDER BY t.tabname")
                        : databaseTemplate.queryForList(QUERY_TABLES + "AND t.owner = ? ORDER BY t.tabname", owner);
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
            if (switchDatabase) {
                dbInstance.close();
            }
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
        String table = unquoteIdentifier(sourceTableName);
        return sourceInstance.execute(template -> {
            DatabaseMetaData md = template.getSimpleConnection().getConnection().getMetaData();
            String catalog = sourceInstance.getConfig().getDatabase();
            String owner = sourceInstance.getSchema();
            List<String> definitions = new ArrayList<>();
            try (ResultSet columns = md.getColumns(catalog, owner, table, null)) {
                while (columns.next()) {
                    // 下划线是 JDBC 元数据查询中的通配符。
                    if (!table.equals(columns.getString("TABLE_NAME"))) {
                        continue;
                    }
                    String schema = columns.getString("TABLE_SCHEM");
                    if (StringUtil.isBlank(owner)) {
                        owner = schema;
                    } else if (schema != null && !owner.equals(schema)) {
                        throw new GBaseException("Ambiguous GBase table: " + table);
                    }
                    String name = columns.getString("COLUMN_NAME");
                    Field field = new Field(name, columns.getString("TYPE_NAME"), columns.getInt("DATA_TYPE"),
                            false, columns.getInt("COLUMN_SIZE"), columns.getInt("DECIMAL_DIGITS"));
                    String definition = buildWithQuotation(name) + " " + columnType(field);
                    if (columns.getInt("NULLABLE") == DatabaseMetaData.columnNoNulls) {
                        definition += " NOT NULL";
                    }
                    definitions.add(definition);
                }
            }
            if (definitions.isEmpty()) {
                return StringUtil.EMPTY;
            }
            Map<Integer, String> keys = new TreeMap<>();
            try (ResultSet pk = md.getPrimaryKeys(catalog, owner, table)) {
                while (pk.next()) {
                    keys.put(pk.getInt("KEY_SEQ"), buildWithQuotation(pk.getString("COLUMN_NAME")));
                }
            }
            if (!keys.isEmpty()) {
                definitions.add("PRIMARY KEY (" + String.join(", ", keys.values()) + ")");
            }
            return String.join(", ", definitions);
        });
    }

    String columnType(Field field) {
        String raw = field.getTypeName().trim().toUpperCase(Locale.ROOT);
        switch (raw) {
            case "SERIAL":
            case "SERIAL8":
            case "BIGSERIAL":
                return raw;
            default:
                return formatPhysicalType(field);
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

    @Override
    public String getPageSql(PageSql config) {
        StringBuilder sql = pageQuery(config);
        appendOrderByPrimaryKeys(sql, config);
        return sql.toString();
    }

    @Override
    public String getPageCursorSql(PageSql config) {
        if (!PrimaryKeyUtil.isSupportedCursor(config.getFields())) {
            return StringUtil.EMPTY;
        }
        StringBuilder sql = pageQuery(config);
        buildCursorConditionAndOrderBy(sql, config);
        return sql.toString();
    }

    private StringBuilder pageQuery(PageSql config) {
        String sql = config.getQuerySql();
        Matcher select = SELECT_PREFIX.matcher(sql);
        if (!select.find()) {
            throw new GBaseException("GBase pagination requires a SELECT query.");
        }
        return new StringBuilder(sql).insert(select.end(), " SKIP ? FIRST ?");
    }

    @Override
    public Object[] getPageArgs(ReaderContext context) {
        return pageArgs(context, (context.getPageIndex() - 1L) * context.getPageSize(), null);
    }

    @Override
    public Object[] getPageCursorArgs(ReaderContext context) {
        return pageArgs(context, 0, context.getCursors());
    }

    private Object[] pageArgs(ReaderContext context, long offset, Object[] cursors) {
        if (offset < 0 || context.getPageSize() <= 0) {
            throw new GBaseException("Invalid GBase page offset or size.");
        }
        // SDK 追加返回值，GBase 的分页占位符在过滤参数之前，按 SQL 顺序一次返回。
        List<Object> args = new ArrayList<>();
        args.add(offset);
        args.add(context.getPageSize());
        if (!CollectionUtils.isEmpty(context.getArgs())) {
            args.addAll(context.getArgs());
            context.getArgs().clear();
        }
        appendCursors(args, cursors);
        return args.toArray();
    }

    @Override
    protected Object[] buildBoundProbeArgs(boolean fromHead, Object[] cursors, int budget) {
        List<Object> args = new ArrayList<>();
        args.add(budget - 1L);
        args.add(1);
        if (!fromHead) {
            appendCursors(args, cursors);
        }
        return args.toArray();
    }

    private void appendCursors(List<Object> args, Object[] cursors) {
        Object[] keys = buildCursorArgs(cursors);
        if (keys != null) {
            Collections.addAll(args, keys);
        }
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
            clauses.add(String.format(Locale.ROOT, "%s %s",
                    buildWithQuotation(targetColumn), formatPhysicalType(sourceField)));
        }
        if (clauses.isEmpty()) {
            return StringUtil.EMPTY;
        }
        return String.format(Locale.ROOT, "ALTER TABLE %s MODIFY (%s)",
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
     * 用本库系统目录的单行构造 MERGE 源，避免依赖跨库查询权限。
     */
    @Override
    public String buildUpsertSql(DatabaseConnectorInstance connectorInstance, SqlBuilderConfig config) {
        return buildMergeSql(config, true);
    }

    private String buildMergeSql(SqlBuilderConfig config, boolean updateMatched) {
        Database database = config.getDatabase();
        List<String> fieldNames = new ArrayList<>();
        List<String> values = new ArrayList<>();
        List<String> sourceCols = new ArrayList<>();
        List<String> pkConditions = new ArrayList<>();
        List<String> updateSets = new ArrayList<>();
        config.getFields().forEach(f -> {
            String name = database.buildWithQuotation(f.getName());
            fieldNames.add(name);
            sourceCols.add("CAST(? AS " + formatPhysicalType(f) + ") AS " + name);
            values.add("S." + name);
            if (f.isPk()) {
                pkConditions.add("T." + name + " = S." + name);
            } else {
                updateSets.add(name + " = S." + name);
            }
        });
        if (pkConditions.isEmpty()) {
            throw new GBaseException("GBase merge requires primary key fields.");
        }
        String table = StringUtil.getIfBlank(config.getSchema(), StringUtil.EMPTY) + database.buildWithQuotation(config.getTableName());
        StringBuilder sql = new StringBuilder(database.generateUniqueCode())
                .append("MERGE INTO ").append(table).append(" AS T ")
                .append("USING (SELECT ").append(StringUtil.join(sourceCols, StringUtil.COMMA))
                .append(" FROM systables WHERE tabid = 1) AS S ")
                .append("ON ").append(StringUtil.join(pkConditions, " AND "))
                .append(" WHEN NOT MATCHED THEN INSERT (")
                .append(StringUtil.join(fieldNames, StringUtil.COMMA))
                .append(") VALUES (").append(StringUtil.join(values, StringUtil.COMMA))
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
        if (sourceDefinition == null) {
            throw new GBaseException("Missing column definition");
        }
        if (StringUtil.isBlank(sourceDefinition.getTypeName())) {
            return super.formatPhysicalType(sourceDefinition);
        }
        String type = GBaseSchemaResolver.normalizeTypeName(sourceDefinition.getTypeName());
        switch (type) {
            case "DATETIME":
            case "INTERVAL":
                String raw = sourceDefinition.getTypeName().trim().toUpperCase(Locale.ROOT);
                if (raw.startsWith(type + " ")) {
                    return raw;
                }
                if ("INTERVAL".equals(type)) {
                    throw new GBaseException("Missing INTERVAL qualifier for " + sourceDefinition.getName());
                }
                int fraction = Math.min(5, Math.max(0, sourceDefinition.getRatio()));
                return "DATETIME YEAR TO " + (fraction == 0 ? "SECOND" : "FRACTION(" + fraction + ")");
            case "DECIMAL":
            case "NUMERIC":
                if (sourceDefinition.getColumnSize() > 0 && sourceDefinition.getRatio() >= 0) {
                    return "DECIMAL(" + sourceDefinition.getColumnSize() + "," + sourceDefinition.getRatio() + ")";
                }
                return "DECIMAL";
            case "SERIAL8":
                return "INT8";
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
        return "SELECT 1 FROM systables WHERE tabid = 1";
    }

    @Override
    protected String getSchema(String schema, Connection connection) {
        return StringUtil.isNotBlank(schema) ? schema : null;
    }

    @Override
    protected String getCatalog(String database, Connection connection) throws java.sql.SQLException {
        return StringUtil.isNotBlank(database) ? database : connection.getCatalog();
    }

    @Override
    public Result writer(DatabaseConnectorInstance connectorInstance, PluginContext context) {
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
        boolean merge = !isDelete(event) && (isInsert(event) || context.isForceUpdate());
        int[] counts;
        try {
            counts = connectorInstance.execute(template -> template.batchUpdate(executeSql, batchRows(fields, data)));
        } catch (Exception e) {
            // 无事务时部分记录可能已提交，不能直接重放整个批次。
            result.getFailData().addAll(data);
            result.getError().append("GBase 批次执行异常，部分记录可能已提交: ").append(e.getMessage());
            return result;
        }
        for (int i = 0; i < data.size(); i++) {
            int count = counts != null && i < counts.length ? counts[i] : Statement.EXECUTE_FAILED;
            if (writeSucceeded(count, merge)) {
                result.getSuccessData().add(data.get(i));
            } else {
                result.getFailData().add(data.get(i));
                if (result.getError().length() == 0) {
                    result.getError().append("GBase ").append(event).append(" affected rows: ").append(count);
                }
            }
        }
        return result;
    }

    static boolean writeSucceeded(int count, boolean merge) {
        return count > 0 || count == Statement.SUCCESS_NO_INFO || (merge && count == 0);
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
