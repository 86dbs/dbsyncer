/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.connector.sqlserver;

import org.dbsyncer.common.model.Paging;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.DateFormatUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.sqlserver.cdc.Lsn;
import org.dbsyncer.connector.sqlserver.cdc.SqlServerListener;
import org.dbsyncer.connector.sqlserver.schema.SqlServerSchemaResolver;
import org.dbsyncer.connector.sqlserver.validator.SqlServerConfigValidator;
import org.dbsyncer.sdk.config.CommandConfig;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.config.SqlBuilderConfig;
import org.dbsyncer.sdk.connector.ConfigValidator;
import org.dbsyncer.sdk.connector.ConnectorServiceContext;
import org.dbsyncer.sdk.connector.database.AbstractDatabaseConnector;
import org.dbsyncer.sdk.connector.database.CatalogQuery;
import org.dbsyncer.sdk.connector.database.Database;
import org.dbsyncer.sdk.connector.database.DatabaseConnectorInstance;
import org.dbsyncer.sdk.connector.database.DatabaseTemplate;
import org.dbsyncer.sdk.connector.database.ds.SimpleConnection;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.constant.DatabaseConstant;
import org.dbsyncer.sdk.enums.ListenerTypeEnum;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.listener.DatabaseQuartzListener;
import org.dbsyncer.sdk.listener.Listener;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.PageSql;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.model.ValidateSyncTask;
import org.dbsyncer.sdk.plugin.ReaderContext;
import org.dbsyncer.sdk.schema.SchemaResolver;
import org.dbsyncer.sdk.util.PrimaryKeyUtil;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;

/**
 * SqlServer连接器实现
 *
 * @Author AE86
 * @Version 1.0.0
 * @Date 2022-05-22 22:56
 */
public final class SqlServerConnector extends AbstractDatabaseConnector {
    private static final String TABLE_NAME_COLLATION = "Latin1_General_100_BIN2";
    private static final String QUERY_TABLE_PAGE = "SELECT TABLE_NAME, TABLE_TYPE, total_count"
            + " FROM (SELECT TABLE_NAME, TABLE_TYPE,"
            + " ROW_NUMBER() OVER (ORDER BY TABLE_NAME COLLATE " + TABLE_NAME_COLLATION + ") AS row_num,"
            + " COUNT(*) OVER () AS total_count%s) AS catalog_rows"
            + " WHERE row_num = 1 OR row_num BETWEEN ? AND ? ORDER BY row_num";

    private final String QUERY_DATABASE = "SELECT name FROM SYS.DATABASES WHERE database_id > 4 order by name";
    private final String QUERY_SCHEMA = "SELECT name FROM sys.schemas WHERE name NOT IN ('sys','INFORMATION_SCHEMA','db_owner','db_accessadmin','db_securityadmin','db_ddladmin','db_backupoperator','db_datareader','db_datawriter','db_denydatareader','db_denydatawriter') order by name";
    private final String QUERY_TABLE_IDENTITY = "select is_identity from sys.columns where object_id = object_id('%s') and is_identity > 0";
    private final String SET_TABLE_IDENTITY_ON = "set identity_insert %s.[%s] on;";
    private final String SET_TABLE_IDENTITY_OFF = ";set identity_insert %s.[%s] off;";

    private final SqlServerConfigValidator configValidator = new SqlServerConfigValidator();
    private final SqlServerSchemaResolver schemaResolver = new SqlServerSchemaResolver();

    @Override
    public String getConnectorType() {
        return "SqlServer";
    }

    @Override
    public ConfigValidator getConfigValidator() {
        return configValidator;
    }

    @Override
    public Listener getListener(String listenerType) {
        if (ListenerTypeEnum.isTiming(listenerType)) {
            return new DatabaseQuartzListener();
        }

        if (ListenerTypeEnum.isLog(listenerType)) {
            return new SqlServerListener();
        }
        return null;
    }

    @Override
    public List<String> getDatabases(DatabaseConnectorInstance connectorInstance) {
        return connectorInstance.execute(databaseTemplate -> databaseTemplate.queryForList(QUERY_DATABASE, String.class));
    }

    @Override
    public List<String> getSchemas(DatabaseConnectorInstance connectorInstance, String catalog) {
        return connectorInstance.execute(databaseTemplate -> databaseTemplate.queryForList(QUERY_SCHEMA, String.class));
    }

    @Override
    public String buildWithQuotation(String key) {
        return "[" + key + "]";
    }

    @Override
    public String buildCreateDatabaseSql(String databaseName, String schemaName) {
        if (StringUtil.isBlank(databaseName)) {
            return StringUtil.EMPTY;
        }
        String quoted = buildWithQuotation(databaseName);
        return "IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'" + databaseName + "') CREATE DATABASE " + quoted;
    }

    @Override
    public boolean databaseExists(DatabaseConnectorInstance connectorInstance, String databaseName, String schemaName) {
        if (StringUtil.isBlank(databaseName)) {
            return false;
        }
        Integer count = connectorInstance.execute(databaseTemplate ->
                databaseTemplate.queryForObject("SELECT COUNT(1) FROM sys.databases WHERE name = ?", Integer.class, databaseName));
        return count != null && count > 0;
    }

    @Override
    public String getTargetTableDDL(DatabaseConnectorInstance targetInstance, String tableName, String sourceDDL) {
        String createSql = "CREATE TABLE " + tableName + " (" + sourceDDL + ")";
        String escapedTableName = tableName.replace("'", "''");
        return "IF OBJECT_ID(N'" + escapedTableName + "', N'U') IS NULL BEGIN " + createSql + " END";
    }

    @Override
    public String getSourceTableDDL(DatabaseConnectorInstance sourceInstance, String sourceTableName) {
        return StringUtil.EMPTY;
    }

    @Override
    public String buildDropTableSql(DatabaseConnectorInstance targetInstance, String tableName) {
        String quoted = buildWithQuotation(tableName);
        String dropSql = "DROP TABLE " + quoted;
        String escapedTableName = tableName.replace("'", "''");
        return "IF OBJECT_ID(N'" + escapedTableName + "', N'U') IS NOT NULL " + dropSql;
    }

    @Override
    public String getPageSql(PageSql config) {
        List<String> primaryKeys = buildPrimaryKeys(config.getPrimaryKeys());
        String orderBy = StringUtil.join(primaryKeys, StringUtil.COMMA);
        return String.format(DatabaseConstant.SQLSERVER_PAGE_SQL, orderBy, config.getQuerySql());
    }

    @Override
    public Object[] getPageArgs(ReaderContext context) {
        int pageSize = context.getPageSize();
        int pageIndex = context.getPageIndex();
        return new Object[]{(pageIndex - 1) * pageSize + 1, pageIndex * pageSize};
    }

    @Override
    public String getPageCursorSql(PageSql config) {
        // 不支持游标查询
        if (!PrimaryKeyUtil.isSupportedCursor(config.getFields())) {
            return StringUtil.EMPTY;
        }

        // 构建带游标条件的查询SQL（只添加WHERE条件，不添加ORDER BY）
        StringBuilder innerSql = new StringBuilder(config.getQuerySql());
        buildCursorConditionOnly(innerSql, config);

        // 使用 ROW_NUMBER() 方式分页（兼容 SQL Server 2008+）
        // 外层的 ORDER BY 已经在 ROW_NUMBER() OVER(ORDER BY ...) 中处理
        List<String> primaryKeys = buildPrimaryKeys(config.getPrimaryKeys());
        String orderBy = StringUtil.join(primaryKeys, StringUtil.COMMA);
        return String.format(DatabaseConstant.SQLSERVER_PAGE_SQL, orderBy, innerSql);
    }

    @Override
    public Object[] getPageCursorArgs(ReaderContext context) {
        int pageSize = context.getPageSize();
        Object[] cursors = context.getCursors();
        if (null == cursors || cursors.length == 0) {
            // 第一页：BETWEEN 1 AND pageSize
            return new Object[]{1, pageSize};
        }
        // 使用基类的公共方法构建游标条件参数
        Object[] cursorArgs = buildCursorArgs(cursors);
        if (cursorArgs == null) {
            return new Object[]{1, pageSize};
        }

        // SQL Server使用 ROW_NUMBER() 方式：[游标参数..., 1, pageSize]
        Object[] newCursors = new Object[cursorArgs.length + 2];
        System.arraycopy(cursorArgs, 0, newCursors, 0, cursorArgs.length);
        newCursors[cursorArgs.length] = 1; // BETWEEN 起始
        newCursors[cursorArgs.length + 1] = pageSize; // BETWEEN 结束
        return newCursors;
    }

    @Override
    public String buildModifyColumnsSql(DatabaseConnectorInstance targetInstance, ValidateSyncTask task,
                                        String targetTableName, List<Field> sourceDefinitions,
                                        List<String> targetColumnNames) {
        if (CollectionUtils.isEmpty(sourceDefinitions) || CollectionUtils.isEmpty(targetColumnNames)) {
            return StringUtil.EMPTY;
        }
        int size = Math.min(sourceDefinitions.size(), targetColumnNames.size());

        String qualifiedTable = qualifyTable(task, targetTableName);
        List<String> sqlList = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            Field sourceField = sourceDefinitions.get(i);
            String targetColumn = targetColumnNames.get(i);
            if (sourceField == null || StringUtil.isBlank(targetColumn)) {
                continue;
            }
            String col = buildWithQuotation(targetColumn);
            String type = formatPhysicalType(sourceField);
            sqlList.add(String.format(Locale.ROOT, "ALTER TABLE %s ALTER COLUMN %s %s", qualifiedTable, col, type));
        }
        if (sqlList.isEmpty()) {
            return StringUtil.EMPTY;
        }
        return StringUtil.join(sqlList, ";");
    }

    @Override
    public String formatPhysicalType(Field sourceDefinition) {
        if (sourceDefinition == null || StringUtil.isBlank(sourceDefinition.getTypeName())) {
            return super.formatPhysicalType(sourceDefinition);
        }
        String t = sourceDefinition.getTypeName().trim().toUpperCase(Locale.ROOT);
        int size = Math.max(0, sourceDefinition.getColumnSize());

        if (t.contains("VARBINARY")) {
            if (size > 8000) {
                return t + "(MAX)";
            }
        }

        if (t.contains("VARCHAR")) {
            // 长度 > 8000 → 必须用 MAX
            if (size > 8000) {
                return t + "(MAX)";
            }
        }
        return super.formatPhysicalType(sourceDefinition);
    }

    /**
     * 可选库前缀 {@code [db].[schema].[table]}；仅 schema + 表名亦可。
     */
    private String qualifyTable(ValidateSyncTask task, String tableName) {
        String schema = StringUtil.isNotBlank(task.getTargetSchema()) ? task.getTargetSchema() : "dbo";
        String schemaTable = buildWithQuotation(schema) + "." + buildWithQuotation(tableName);
        if (StringUtil.isBlank(task.getTargetDatabase())) {
            return schemaTable;
        }
        return "[" + task.getTargetDatabase() + "]." + schemaTable;
    }

    @Override
    public Map<String, String> getTargetCommand(CommandConfig commandConfig) {
        Map<String, String> targetCommand = super.getTargetCommand(commandConfig);
        String tableName = commandConfig.getTable().getName();
        // 判断表是否包含标识自增列
        DatabaseConnectorInstance db = (DatabaseConnectorInstance) commandConfig.getConnectorInstance();
        List<Integer> result = db.execute(databaseTemplate -> databaseTemplate.queryForList(String.format(QUERY_TABLE_IDENTITY, tableName), Integer.class));
        // 允许显式插入标识列的值
        if (!CollectionUtils.isEmpty(result)) {
            String schema = resolveSchema(commandConfig.getSchema());
            String insert = String.format(SET_TABLE_IDENTITY_ON, schema, tableName) + targetCommand.get(ConnectorConstant.OPERTION_INSERT)
                    + String.format(SET_TABLE_IDENTITY_OFF, schema, tableName);
            targetCommand.put(ConnectorConstant.OPERTION_INSERT, insert);

            String upset = String.format(SET_TABLE_IDENTITY_ON, schema, tableName) + targetCommand.get(ConnectorConstant.OPERTION_UPSERT)
                    + String.format(SET_TABLE_IDENTITY_OFF, schema, tableName);
            targetCommand.put(ConnectorConstant.OPERTION_UPSERT, upset);

        }
        return targetCommand;
    }

    /**
     * SQL Server 目标 schema；未配置时默认 dbo（与 {@link #getSchema(String, Connection)} 一致）。
     */
    private String resolveSchema(String schema) {
        return StringUtil.isNotBlank(schema) ? schema : "dbo";
    }

    @Override
    public String buildUpsertSql(DatabaseConnectorInstance connectorInstance, SqlBuilderConfig config) {
        Database database = config.getDatabase();

        List<String> fs = new ArrayList<>();
        List<String> sfs = new ArrayList<>();
        List<String> vs = new ArrayList<>();
        List<String> updateSets = new ArrayList<>();
        List<String> pkFieldNames = new ArrayList<>();

        config.getFields().forEach(f -> {
            String fieldName = database.buildWithQuotation(f.getName());
            fs.add(fieldName);
            sfs.add("s." + fieldName);
            // 处理特殊类型
            if (!database.buildCustomValue(vs, f)) {
                vs.add("?");
            }
            if (f.isPk()) {
                pkFieldNames.add(fieldName);
            } else {
                updateSets.add(String.format("%s = s.%s", fieldName, fieldName));
            }
        });

        StringBuilder sql = new StringBuilder(database.generateUniqueCode());
        sql.append("MERGE ").append(config.getSchema());
        sql.append(database.buildWithQuotation(config.getTableName())).append(" AS t ");
        sql.append("USING (VALUES (").append(StringUtil.join(vs, StringUtil.COMMA)).append(")) AS s (");
        sql.append(StringUtil.join(fs, StringUtil.COMMA)).append(") ");
        sql.append("ON ");

        // 构建 ON 条件：t.pk = s.pk AND ...
        StringBuilder onCondition = new StringBuilder();
        for (int i = 0; i < pkFieldNames.size(); i++) {
            if (i > 0) {
                onCondition.append(" AND ");
            }
            String pkFieldName = pkFieldNames.get(i);
            onCondition.append("t.").append(pkFieldName).append(" = s.").append(pkFieldName);
        }
        sql.append(onCondition).append(" ");

        sql.append("WHEN MATCHED THEN UPDATE SET ");
        sql.append(StringUtil.join(updateSets, StringUtil.COMMA)).append(" ");
        sql.append("WHEN NOT MATCHED THEN INSERT (");
        sql.append(StringUtil.join(fs, StringUtil.COMMA)).append(") VALUES (");
        sql.append(StringUtil.join(sfs, StringUtil.COMMA)).append(");");

        return sql.toString();
    }

    @Override
    public Object getPosition(DatabaseConnectorInstance connectorInstance) {
        String sql = "SELECT * from cdc.lsn_time_mapping order by tran_begin_time desc";
        List<Map<String, Object>> result = connectorInstance.execute(databaseTemplate -> databaseTemplate.queryForList(sql));
        if (!CollectionUtils.isEmpty(result)) {
            List<Object> list = new ArrayList<>();
            result.forEach(r -> {
                r.computeIfPresent("start_lsn", (k, lsn) -> new Lsn((byte[]) lsn).toString());
                r.computeIfPresent("tran_begin_lsn", (k, lsn) -> new Lsn((byte[]) lsn).toString());
                r.computeIfPresent("tran_id", (k, lsn) -> new Lsn((byte[]) lsn).toString());
                r.computeIfPresent("tran_begin_time", (k, tranBeginTime) -> DateFormatUtil.timestampToString((Timestamp) tranBeginTime));
                r.computeIfPresent("tran_end_time", (k, tranEndTime) -> DateFormatUtil.timestampToString((Timestamp) tranEndTime));
                list.add(r);
            });
            return list;
        }
        return result;
    }

    private String tableCatalogSql(ConnectorServiceContext context, Connection connection) throws SQLException {
        String catalog = getCatalog(context.getCatalog(), connection);
        String prefix = StringUtil.isBlank(catalog) ? "" : "[" + catalog.replace("]", "]]") + "].";
        return " FROM " + prefix + "INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ?";
    }

    private Table readTable(ResultSet rows) throws SQLException {
        Table table = new Table();
        table.setName(rows.getString("TABLE_NAME"));
        table.setType("BASE TABLE".equals(rows.getString("TABLE_TYPE"))
                ? TableTypeEnum.TABLE.getCode() : TableTypeEnum.VIEW.getCode());
        return table;
    }

    @Override
    protected CatalogQuery catalogQuery(Connection connection, ConnectorServiceContext context) throws SQLException {
        return new CatalogQuery("SELECT TABLE_NAME AS table_name, CASE WHEN TABLE_TYPE = 'BASE TABLE'"
                + " THEN 'TABLE' ELSE 'VIEW' END AS table_type" + tableCatalogSql(context, connection),
                getSchema(context.getSchema(), connection), CatalogQuery.Dialect.SQL_SERVER);
    }

    @Override
    public Paging<Table> pageTables(DatabaseConnectorInstance instance, ConnectorServiceContext context,
                                    String keyword, boolean mainOnly, int pageNum, int pageSize) {
        String searchKey = StringUtil.trimToEmpty(keyword).toUpperCase(Locale.ROOT);
        boolean hasKeyword = !searchKey.isEmpty();
        long offset = ((long) pageNum - 1) * pageSize;
        return instance.execute(template -> {
            Connection connection = template.getSimpleConnection().getConnection();
            String schema = getSchema(context.getSchema(), connection);
            String sql = buildTablePageSql(context, connection, mainOnly, hasKeyword);
            return template.query(sql, statement -> {
                int index = 1;
                statement.setString(index++, schema);
                if (hasKeyword) {
                    statement.setNString(index++, searchKey);
                }
                statement.setLong(index++, offset + 1);
                statement.setLong(index, offset + pageSize);
            }, rows -> {
                return readTablePage(rows, pageNum, pageSize);
            });
        });
    }

    private String buildTablePageSql(ConnectorServiceContext context, Connection connection,
                                     boolean mainOnly, boolean hasKeyword) throws SQLException {
        StringBuilder filter = new StringBuilder(tableCatalogSql(context, connection));
        if (mainOnly) {
            filter.append(" AND TABLE_TYPE = 'BASE TABLE'");
        }
        if (hasKeyword) {
            // CHARINDEX 将表名中的 % 和 _ 视为普通字符。
            filter.append(" AND CHARINDEX(?, UPPER(TABLE_NAME) COLLATE ").append(TABLE_NAME_COLLATION).append(") > 0");
        }
        return String.format(QUERY_TABLE_PAGE, filter);
    }

    private Paging<Table> readTablePage(ResultSet rows, int pageNum, int pageSize) throws SQLException {
        Paging<Table> page = new Paging<>(pageNum, pageSize);
        if (!rows.next()) {
            return page;
        }
        // 查询始终包含首行以保留越界页的总数，非首页跳过该行。
        page.setTotal(rows.getLong("total_count"));
        if (pageNum == 1) {
            page.getData().add(readTable(rows));
        }
        while (rows.next()) {
            page.getData().add(readTable(rows));
        }
        return page;
    }

    @Override
    public void scanTables(DatabaseConnectorInstance instance, ConnectorServiceContext context,
                           String exactName, Consumer<Table> consumer) {
        instance.execute(template -> {
            Connection connection = template.getSimpleConnection().getConnection();
            String sql = "SELECT TABLE_NAME, TABLE_TYPE" + tableCatalogSql(context, connection)
                    + (exactName == null ? " ORDER BY TABLE_NAME COLLATE " + TABLE_NAME_COLLATION : " AND TABLE_NAME = ?");
            try (PreparedStatement statement = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.CONCUR_READ_ONLY)) {
                statement.setString(1, getSchema(context.getSchema(), connection));
                if (exactName != null) {
                    statement.setString(2, exactName);
                }
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        Table table = readTable(rows);
                        if (exactName == null || exactName.equals(table.getName())) {
                            consumer.accept(table);
                        }
                    }
                }
            }
            return null;
        });
    }

    @Override
    protected String getSchema(String schema, Connection connection) {
        return StringUtil.isNotBlank(schema) ? schema : "dbo";
    }

    @Override
    public String buildJdbcUrl(DatabaseConfig config, String database) {
        // jdbc:sqlserver://127.0.0.1:1433;databaseName=test;encrypt=false;trustServerCertificate=true
        StringBuilder url = new StringBuilder();
        url.append("jdbc:sqlserver://").append(config.getHost()).append(":").append(config.getPort());
        if (StringUtil.isNotBlank(database)) {
            url.append(";databaseName=").append(database);
        }
        return url.toString();
    }

    @Override
    public SchemaResolver getSchemaResolver() {
        return schemaResolver;
    }

    @Override
    public boolean buildCustom(List<String> fs, Field field) {
        switch (field.getTypeName()) {
            /**
             * SRID	    名称	                    用途	                        单位
             * 0	    未定义/本地坐标系	        SQL Server geometry 默认	    任意单位
             * 4326	    WGS84	                GPS、全球坐标系	            度（经纬度）
             * 3857	    Web Mercator	        Google Maps、OpenStreetMap	米
             * 4490	    CGCS2000	            中国2000坐标系	            度
             * 4547	    CGCS2000/Gauss-Kruger	中国投影坐标系	            米
             * 26910	NAD83/UTM zone 10N	    北美坐标系	                米
             * 32610	WGS84/UTM zone 10N	    全球UTM投影	                米
             */
            case "geometry":
            case "geography":
                // 使用 STAsText() 获取 WKT 格式，同时包含 SRID 信息，格式：POINT (...) | 4326
                fs.add(String.format("CAST([%s].STAsText() AS NVARCHAR(MAX)) + ' | ' + CAST([%s].STSrid AS NVARCHAR(10)) AS [%s]", field.getName(), field.getName(), field.getName()));
                return true;
            case "hierarchyid":
                fs.add(String.format("CAST([%s].ToString() AS NVARCHAR(MAX)) AS [%s]", field.getName(), field.getName()));
                return true;
            default:
                break;
        }
        return super.buildCustom(fs, field);
    }

    @Override
    public boolean buildCustomValue(List<String> fs, Field field) {
        switch (field.getTypeName()) {
            case "geometry":
                // POINT (133.4 38.5) | 4326
                fs.add("geometry::STGeomFromText(NULLIF(NULLIF(?, ''), 'NULL'),?)");
                return true;
            case "geography":
                fs.add("geography::STGeomFromText(NULLIF(NULLIF(?, ''), 'NULL'),?)");
                return true;
            case "hierarchyid":
                fs.add("hierarchyid::Parse(NULLIF(NULLIF(?, ''), 'NULL'))");
                return true;
            default:
                break;
        }
        return super.buildCustomValue(fs, field);
    }

    /**
     * SQL Server 批量写入：IDENTITY 表分离 ON/OFF；显式 JDBC 类型避免 getParameterMetaData()。
     */
    @Override
    protected int[] batchUpdate(DatabaseTemplate databaseTemplate, String executeSql, List<Field> fields, List<Map> data) throws Exception {
        SimpleConnection connection = databaseTemplate.getSimpleConnection();
        try {
            connection.setAutoCommit(false);
            int[] result = databaseTemplate.batchUpdate(executeSql, batchRows(fields, data), batchArgTypes(fields));
            connection.commit();
            return result;
        } catch (Exception e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    /**
     * 批量参数 JDBC 类型，与占位符顺序一致。
     */
    private int[] batchArgTypes(List<Field> fields) {
        List<Integer> types = new ArrayList<>();
        for (Field field : fields) {
            if (field == null) {
                continue;
            }
            switch (field.getTypeName()) {
                case "geometry":
                case "geography":
                    types.add(Types.VARCHAR);
                    types.add(Types.INTEGER);
                    break;
                case "hierarchyid":
                    types.add(Types.VARCHAR);
                    break;
                default:
                    types.add(field.getType() != 0 ? field.getType() : Types.VARCHAR);
            }
        }
        return types.stream().mapToInt(Integer::intValue).toArray();
    }

}