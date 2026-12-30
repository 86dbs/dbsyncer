/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.sdk.connector.database;

import org.dbsyncer.common.model.Paging;
import org.dbsyncer.common.model.Result;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.sdk.SdkException;
import org.dbsyncer.sdk.config.CommandConfig;
import org.dbsyncer.sdk.config.DDLConfig;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.config.SqlBuilderConfig;
import org.dbsyncer.sdk.connector.AbstractConnector;
import org.dbsyncer.sdk.connector.ConnectorInstance;
import org.dbsyncer.sdk.connector.ConnectorServiceContext;
import org.dbsyncer.sdk.connector.FullPluginContext;
import org.dbsyncer.sdk.connector.database.ds.SimpleConnection;
import org.dbsyncer.sdk.constant.ConfigConstant;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.constant.DatabaseConstant;
import org.dbsyncer.sdk.enums.FilterEnum;
import org.dbsyncer.sdk.enums.OperationEnum;
import org.dbsyncer.sdk.enums.QuartzFilterEnum;
import org.dbsyncer.sdk.enums.SqlBuilderEnum;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.filter.AbstractFilter;
import org.dbsyncer.sdk.filter.BooleanFilter;
import org.dbsyncer.sdk.filter.impl.InFilter;
import org.dbsyncer.sdk.model.CursorBound;
import org.dbsyncer.sdk.model.CursorBoundRequest;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.Filter;
import org.dbsyncer.sdk.model.MetaInfo;
import org.dbsyncer.sdk.model.PageSql;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.plugin.MetaContext;
import org.dbsyncer.sdk.plugin.PluginContext;
import org.dbsyncer.sdk.plugin.ReaderContext;
import org.dbsyncer.sdk.schema.CustomData;
import org.dbsyncer.sdk.spi.ConnectorService;
import org.dbsyncer.sdk.util.DatabaseUtil;
import org.dbsyncer.sdk.util.PrimaryKeyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.support.rowset.ResultSetWrappingSqlRowSet;
import org.springframework.jdbc.support.rowset.SqlRowSet;
import org.springframework.jdbc.support.rowset.SqlRowSetMetaData;
import org.springframework.util.Assert;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 关系型数据库连接器实现
 *
 * @author AE86
 * @version 1.0.0
 * @date 2020-01-08 15:17
 */
public abstract class AbstractDatabaseConnector extends AbstractConnector implements ConnectorService<DatabaseConnectorInstance, DatabaseConfig>, Database {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    public abstract String buildJdbcUrl(DatabaseConfig connectorConfig, String database);

    @Override
    public TableTypeEnum getExtendedTableType() {
        return TableTypeEnum.SQL;
    }

    @Override
    public Class<DatabaseConfig> getConfigClass() {
        return DatabaseConfig.class;
    }

    @Override
    public ConnectorInstance connect(DatabaseConfig config, ConnectorServiceContext context) {
        return new DatabaseConnectorInstance(config, context.getCatalog(), context.getSchema());
    }

    @Override
    public void disconnect(DatabaseConnectorInstance connectorInstance) {
        connectorInstance.close();
    }

    @Override
    public boolean isAlive(DatabaseConnectorInstance connectorInstance) {
        Integer count = connectorInstance.execute(databaseTemplate -> databaseTemplate.queryForObject(getValidationQuery(), Integer.class));
        return null != count && count > 0;
    }

    @Override
    public List<Table> getTable(DatabaseConnectorInstance instance, ConnectorServiceContext context) {
        List<Table> tables = new ArrayList<>();
        scanTables(instance, context, null, tables::add);
        return tables;
    }

    @Override
    public void scanTables(DatabaseConnectorInstance instance, ConnectorServiceContext context,
                           String exactName, Consumer<Table> consumer) {
        instance.execute(template -> {
            Connection connection = template.getSimpleConnection().getConnection();
            scanTableRows(connection, context, exactName, consumer);
            return null;
        });
    }

    protected CatalogQuery catalogQuery(Connection connection, ConnectorServiceContext context) throws SQLException {
        return null;
    }

    @Override
    public List<Table> tableBatch(DatabaseConnectorInstance instance, ConnectorServiceContext context,
                                  String after, List<String> names) {
        return instance.execute(template -> {
            Connection connection = template.getSimpleConnection().getConnection();
            CatalogQuery query = catalogQuery(connection, context);
            return query == null ? null : query.batch(connection, after, names);
        });
    }

    @Override
    public Paging<Table> pageTables(DatabaseConnectorInstance instance, ConnectorServiceContext context,
                                    String keyword, boolean mainOnly, int pageNum, int pageSize) {
        return instance.execute(template -> {
            Connection connection = template.getSimpleConnection().getConnection();
            CatalogQuery query = catalogQuery(connection, context);
            return query == null ? null : query.page(connection, keyword, mainOnly, pageNum, pageSize);
        });
    }

    protected void scanTableRows(Connection connection, ConnectorServiceContext context, String exactName,
                                 Consumer<Table> consumer) throws SQLException {
        String[] types = {TableTypeEnum.TABLE.getCode(), TableTypeEnum.VIEW.getCode(),
                TableTypeEnum.MATERIALIZED_VIEW.getCode()};
        DatabaseMetaData metadata = connection.getMetaData();
        try (ResultSet rows = metadata.getTables(getCatalog(context.getCatalog(), connection),
                getSchema(context.getSchema(), connection), exactName, types)) {
            while (rows.next()) {
                emitTable(rows.getString("TABLE_NAME"), rows.getString("TABLE_TYPE"), exactName, consumer);
            }
        }
    }

    /** 目录 SQL 前两列分别为表名和类型。使用驱动游标，不构建中间 List<Map>。 */
    protected final void scanCatalogQuery(Connection connection, String sql, String owner, String exactName,
                                          Function<String, String> typeMapper, Consumer<Table> consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            int index = 1;
            if (owner != null) {
                statement.setString(index++, owner);
            }
            if (exactName != null) {
                statement.setString(index, exactName);
            }
            String driver = connection.getMetaData().getDriverName();
            // Connector/J 用 MIN_VALUE 打开流式读取；DuckDB 的游标不支持设置 fetchSize。
            if (driver != null && driver.contains("MySQL Connector")) {
                statement.setFetchSize(Integer.MIN_VALUE);
            } else if (driver == null || !driver.contains("DuckDB")) {
                statement.setFetchSize(512);
            }
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    emitTable(rows.getString(1), typeMapper.apply(rows.getString(2)), exactName, consumer);
                }
            }
        }
    }

    private void emitTable(String name, String type, String exactName, Consumer<Table> consumer) {
        if (StringUtil.isBlank(name) || (exactName != null && !exactName.equals(name))) {
            return;
        }
        Table table = new Table();
        table.setName(name);
        table.setType(type);
        consumer.accept(table);
    }

    @Override
    public List<MetaInfo> getMetaInfo(DatabaseConnectorInstance connectorInstance, ConnectorServiceContext context) {
        return connectorInstance.execute(databaseTemplate -> {
            SimpleConnection connection = databaseTemplate.getSimpleConnection();
            Connection conn = connection.getConnection();
            final String catalog = getCatalog(context.getCatalog(), conn);
            final String schema = getSchema(context.getSchema(), conn);
            DatabaseMetaData metaData = conn.getMetaData();
            List<MetaInfo> metaInfos = new ArrayList<>();
            for (Table table : context.getTablePatterns()) {
                // 未指定类型时按普通表处理，避免 TableTypeEnum type "null"
                if (StringUtil.isBlank(table.getType())) {
                    table.setType(TableTypeEnum.TABLE.getCode());
                }
                // 自定义SQL
                if (TableTypeEnum.getTableType(table.getType()) == getExtendedTableType()) {
                    getMetaInfoWithSQL(databaseTemplate, metaInfos, catalog, schema, table);
                    continue;
                }

                String tableName = table.getName();
                List<Field> fields = new ArrayList<>();
                List<String> primaryKeys = findTablePrimaryKeys(metaData, catalog, schema, tableName);
                try (ResultSet columnMetadata = metaData.getColumns(catalog, schema, tableName, null)) {
                    while (columnMetadata.next()) {
                        String columnName = columnMetadata.getString("COLUMN_NAME");
                        int columnType = columnMetadata.getInt("DATA_TYPE");
                        String typeName = columnMetadata.getString("TYPE_NAME");
                        int columnSize = Math.max(0, columnMetadata.getInt("COLUMN_SIZE"));
                        int ratio = Math.max(0, columnMetadata.getInt("DECIMAL_DIGITS"));
                        fields.add(new Field(columnName, typeName, columnType, primaryKeys.contains(columnName), columnSize, ratio));
                    }
                }
                MetaInfo metaInfo = new MetaInfo();
                metaInfo.setTable(tableName);
                metaInfo.setTableType(TableTypeEnum.TABLE.getCode());
                metaInfo.setColumn(fields);
                metaInfos.add(metaInfo);
            }
            return metaInfos;
        });
    }

    @Override
    public Result writerDDL(DatabaseConnectorInstance connectorInstance, DDLConfig config) {
        Result result = new Result();
        try {
            Assert.hasText(config.getSql(), "执行SQL语句不能为空.");
            connectorInstance.execute(databaseTemplate -> {
                // 执行ddl时, 带上dbs唯一标识码，防止双向同步导致死循环
                databaseTemplate.execute(DatabaseConstant.DBS_UNIQUE_CODE.concat(config.getSql()));
                return true;
            });
            Map<String, String> successMap = new HashMap<>();
            successMap.put(ConfigConstant.BINLOG_DATA, config.getSql());
            result.addSuccessData(Collections.singletonList(successMap));
        } catch (Exception e) {
            result.getError().append(String.format("执行ddl: %s, 异常：%s", config.getSql(), e.getMessage()));
        }
        return result;
    }

    private void getMetaInfoWithSQL(DatabaseTemplate databaseTemplate, List<MetaInfo> metaInfos, String catalog, String schema, Table t) throws SQLException {
        Object val = t.getExtInfo().get(ConnectorConstant.CUSTOM_TABLE_SQL);
        if (val == null) {
            return;
        }
        String originalSql = String.valueOf(val);
        String sql = originalSql.toUpperCase();
        sql = sql.replace("\t", " ");
        sql = sql.replace("\r", " ");
        sql = sql.replace("\n", " ");
        String metaSql = StringUtil.contains(sql, " WHERE ") ? originalSql + " AND 1!=1 " : originalSql + " WHERE 1!=1 ";
        String tableName = t.getName();

        SqlRowSet sqlRowSet = databaseTemplate.queryForRowSet(metaSql);
        ResultSetWrappingSqlRowSet rowSet = (ResultSetWrappingSqlRowSet) sqlRowSet;
        SqlRowSetMetaData metaData = rowSet.getMetaData();

        // 查询表字段信息
        int columnCount = metaData.getColumnCount();
        if (1 > columnCount) {
            throw new SdkException("查询表字段不能为空.");
        }
        List<Field> fields = new ArrayList<>(columnCount);
        Map<String, List<String>> tables = new HashMap<>();
        try {
            SimpleConnection connection = databaseTemplate.getSimpleConnection();
            DatabaseMetaData md = connection.getMetaData();
            Connection conn = connection.getConnection();
            String name = null;
            String label = null;
            String typeName = null;
            String table = null;
            int columnType;
            boolean pk;
            for (int i = 1; i <= columnCount; i++) {
                table = StringUtil.isNotBlank(tableName) ? tableName : metaData.getTableName(i);
                if (null == tables.get(table)) {
                    tables.putIfAbsent(table, findTablePrimaryKeys(md, catalog, schema, table));
                }
                name = metaData.getColumnName(i);
                label = metaData.getColumnLabel(i);
                typeName = metaData.getColumnTypeName(i);
                columnType = metaData.getColumnType(i);
                pk = isPk(tables, table, name);
                fields.add(new Field(label, typeName, columnType, pk));
            }
        } finally {
            tables.clear();
        }
        MetaInfo metaInfo = new MetaInfo();
        metaInfo.setTable(tableName);
        metaInfo.setTableType(getExtendedTableType().getCode());
        metaInfo.setColumn(fields);
        metaInfos.add(metaInfo);
    }

    private boolean isPk(Map<String, List<String>> tables, String tableName, String name) {
        List<String> pk = tables.get(tableName);
        if (CollectionUtils.isEmpty(pk)) {
            return false;
        }
        return pk.stream().anyMatch(key -> key.equalsIgnoreCase(name));
    }

    @Override
    public long getCount(DatabaseConnectorInstance connectorInstance, MetaContext metaContext) {
        Map<String, String> command = metaContext.getCommand();
        if (CollectionUtils.isEmpty(command)) {
            return 0L;
        }
        // 2. 根据是否目标连接器选择SQL
        String queryCountSql = metaContext.isTargetConnector() ? command.get(ConnectorConstant.TARGET_QUERY_COUNT) : command.get(ConnectorConstant.OPERTION_QUERY_COUNT);

        // 3. SQL为空直接返回
        if (StringUtil.isBlank(queryCountSql)) {
            return 0L;
        }

        // 2、返回结果集
        try {
            return connectorInstance.execute(databaseTemplate -> {
                Long count = databaseTemplate.queryForObject(queryCountSql, Long.class);
                return count == null ? 0 : count;
            });
        } catch (EmptyResultDataAccessException e) {
            return 0;
        }
    }

    @Override
    public Result reader(DatabaseConnectorInstance connectorInstance, ReaderContext context) {
        String querySql;
        String queryKey = context.getCommandKey();
        if (StringUtil.isBlank(queryKey)) {
            boolean supportedCursor = context.isSupportedCursor() && context.getCursors() != null && context.getCursors().length > 0;
            if (context.isTargetConnector()) {
                queryKey = supportedCursor ? ConnectorConstant.OPERTION_QUERY_TARGET_CURSOR : ConnectorConstant.OPERTION_QUERY_TARGET;
            } else {
                queryKey = supportedCursor ? ConnectorConstant.OPERTION_QUERY_CURSOR : ConnectorConstant.OPERTION_QUERY;
            }
            querySql = context.getCommand().get(queryKey);
            Assert.hasText(querySql, "查询语句不能为空.");
            Collections.addAll(context.getArgs(), supportedCursor ? getPageCursorArgs(context) : getPageArgs(context));
        } else {
            FullPluginContext full = (FullPluginContext) context;
            String condition = buildQueryCondition(full.getFilter(), context.getArgs());
            querySql = context.getCommand().get(queryKey);
            Assert.hasText(querySql, "查询语句不能为空.");
            querySql = buildTargetReaderSql(querySql, condition);
        }
        final String finalQuerySql = querySql;
        // 3、执行SQL
        List<Map<String, Object>> list = connectorInstance.execute(databaseTemplate -> databaseTemplate.queryForList(finalQuerySql, context.getArgs().toArray()));
        // 4、返回结果集
        return new Result(list);
    }

    @Override
    public CursorBound resolveCursorBound(DatabaseConnectorInstance connectorInstance, CursorBoundRequest request) {
        if (request == null || connectorInstance == null || request.getBudget() <= 0 || request.getSourceTable() == null) {
            return CursorBound.unsupported(request == null ? StringUtil.EMPTY : request.getStartCursor());
        }
        String startCursor = StringUtil.getIfBlank(request.getStartCursor(), StringUtil.EMPTY);
        Table table = request.getSourceTable();
        if (StringUtil.isBlank(table.getName()) || CollectionUtils.isEmpty(table.getColumn())) {
            return CursorBound.unsupported(startCursor);
        }
        if (!PrimaryKeyUtil.isSupportedCursor(table.getColumn())) {
            return CursorBound.unsupported(startCursor);
        }

        List<String> primaryKeys = resolveCursorPrimaryKeys(request.getCommand(), table);
        if (CollectionUtils.isEmpty(primaryKeys)) {
            return CursorBound.unsupported(startCursor);
        }
        List<Field> pkFields = resolvePrimaryKeyFields(table.getColumn(), primaryKeys);
        if (CollectionUtils.isEmpty(pkFields) || !PrimaryKeyUtil.isSupportedCursor(pkFields)) {
            return CursorBound.unsupported(startCursor);
        }

        String queryFilter = extractQueryFilter(request.getCommand());
        String schema = buildSchemaWithQuotation(connectorInstance.getSchema());
        SqlBuilderConfig buildSqlConfig = new SqlBuilderConfig(this, schema, table.getName(), primaryKeys, pkFields, queryFilter);
        String baseQuerySql = SqlBuilderEnum.QUERY.getSqlBuilder().buildQuerySql(buildSqlConfig);
        PageSql pageSql = new PageSql(baseQuerySql, queryFilter, primaryKeys, pkFields);

        Object[] cursors = PrimaryKeyUtil.getLastCursors(startCursor);
        boolean fromHead = cursors == null || cursors.length == 0;
        int budget = request.getBudget();

        String sql;
        if (fromHead) {
            sql = getPageSql(pageSql);
        } else {
            sql = getPageCursorSql(pageSql);
            if (StringUtil.isBlank(sql)) {
                return CursorBound.unsupported(startCursor);
            }
        }
        if (StringUtil.isBlank(sql)) {
            return CursorBound.unsupported(startCursor);
        }
        //先探第 budget 行（OFFSET=budget-1, LIMIT=1），命中则 O(1) 内存
        Object[] probeArgs = buildBoundProbeArgs(fromHead, cursors, budget);
        if (probeArgs != null) {
            List<Map<String, Object>> probeRows = queryBoundRows(connectorInstance, sql, probeArgs);
            if (!CollectionUtils.isEmpty(probeRows)) {
                String endCursor = toEndCursor(probeRows, primaryKeys);
                return CursorBound.of(startCursor, endCursor, false, budget);
            }
            // 未命中：剩余行 < budget，回退全窗（行数通常远小于 budget）
        }

        return resolveCursorBoundByFullWindow(connectorInstance, sql, fromHead, cursors, budget, startCursor, primaryKeys);
    }

    /**
     * 划界探点参数：取排序后第 {@code budget} 行（OFFSET=budget-1, LIMIT=1）。
     * <p>游标窗内将 keyset 参数与 {@link #getPageArgs} 分页段拼接；若游标 SQL 分页占位与
     * {@link #getPageArgs} 不一致（如部分 Oracle 游标仅 ROWNUM），返回 null 表示改走全窗。
     *
     * @param fromHead 是否从表头（无 START）
     * @param cursors  START 解析后的定位键；fromHead 时可为 null
     * @param budget   片大小
     * @return 探点参数；无法安全探点时返回 null
     */
    protected Object[] buildBoundProbeArgs(boolean fromHead, Object[] cursors, int budget) {
        int safeBudget = Math.max(budget, 1);
        FullPluginContext pageContext = newBoundPageContext(1, safeBudget, fromHead ? null : cursors);
        if (fromHead) {
            return getPageArgs(pageContext);
        }
        Object[] cursorPart = buildCursorArgs(cursors);
        if (cursorPart == null) {
            cursorPart = new Object[0];
        }
        FullPluginContext sizeOne = newBoundPageContext(1, 1, cursors);
        Object[] cursorArgsWithPage = getPageCursorArgs(sizeOne);
        if (cursorArgsWithPage == null) {
            return null;
        }
        int pageArgSlots = cursorArgsWithPage.length - cursorPart.length;
        if (pageArgSlots < 0) {
            return null;
        }
        Object[] pagePart = getPageArgs(pageContext);
        if (pagePart == null || pagePart.length != pageArgSlots) {
            // 游标分页占位与普通分页不一致，无法安全改写 OFFSET
            return null;
        }
        Object[] merged = new Object[cursorPart.length + pagePart.length];
        System.arraycopy(cursorPart, 0, merged, 0, cursorPart.length);
        System.arraycopy(pagePart, 0, merged, cursorPart.length, pagePart.length);
        return merged;
    }

    /**
     * 全窗划界：LIMIT=budget，取末行作 END（末页或无法探点时使用）。
     */
    private CursorBound resolveCursorBoundByFullWindow(DatabaseConnectorInstance connectorInstance, String sql,
                                                       boolean fromHead, Object[] cursors, int budget,
                                                       String startCursor, List<String> primaryKeys) {
        FullPluginContext pageContext = newBoundPageContext(budget, 1, fromHead ? null : cursors);
        Object[] args = fromHead ? getPageArgs(pageContext) : getPageCursorArgs(pageContext);
        if (args == null) {
            args = new Object[0];
        }
        List<Map<String, Object>> rows = queryBoundRows(connectorInstance, sql, args);
        int actualCount = CollectionUtils.isEmpty(rows) ? 0 : rows.size();
        if (actualCount == 0) {
            return CursorBound.of(startCursor, StringUtil.EMPTY, true, 0);
        }
        String endCursor = toEndCursor(rows, primaryKeys);
        boolean lastPage = actualCount < budget;
        return CursorBound.of(startCursor, endCursor, lastPage, actualCount);
    }

    private FullPluginContext newBoundPageContext(int pageSize, int pageIndex, Object[] cursors) {
        FullPluginContext pageContext = new FullPluginContext();
        pageContext.setPageIndex(pageIndex);
        pageContext.setPageSize(pageSize);
        pageContext.setCursors(cursors);
        pageContext.setArgs(new ArrayList<>());
        return pageContext;
    }

    private List<Map<String, Object>> queryBoundRows(DatabaseConnectorInstance connectorInstance,
                                                     String sql, Object[] args) {
        final String finalSql = sql;
        final Object[] finalArgs = args == null ? new Object[0] : args;
        return connectorInstance.execute(
                databaseTemplate -> databaseTemplate.queryForList(finalSql, finalArgs));
    }

    private String toEndCursor(List<Map<String, Object>> rows, List<String> primaryKeys) {
        Object[] lastCursors = PrimaryKeyUtil.getLastCursors((List) rows, primaryKeys);
        if (lastCursors == null || lastCursors.length == 0) {
            return StringUtil.EMPTY;
        }
        return StringUtil.join(lastCursors, StringUtil.COMMA);
    }

    /**
     * 批量写入目标源数据
     */
    @Override
    public Result writer(DatabaseConnectorInstance connectorInstance, PluginContext context) {
        String event = context.getEvent();
        List<Map> data = context.getTargetList();
        List<Field> targetFields = context.getTargetFields();

        if (CollectionUtils.isEmpty(targetFields)) {
            logger.error("writer fields can not be empty.");
            throw new SdkException("writer fields can not be empty.");
        }
        if (CollectionUtils.isEmpty(data)) {
            logger.error("writer data can not be empty.");
            throw new SdkException("writer data can not be empty.");
        }
        // 1、获取SQL
        List<Field> fields = new ArrayList<>(targetFields);
        String executeSql;
        if (isDelete(event)) {
            executeSql = context.getCommand().get(event);
            fields.clear();
            fields.addAll(PrimaryKeyUtil.findExistPrimaryKeyFields(targetFields));
        } else if (context.isForceUpdate()) {
            // 开启覆盖
            executeSql = context.getCommand().get(ConnectorConstant.OPERTION_UPSERT);
        } else if (isUpdate(event)) {
            // 修改操作
            fields.addAll(PrimaryKeyUtil.findPrimaryKeyFields(fields));
            executeSql = context.getCommand().get(event);
        } else {
            // 新增操作
            executeSql = context.getCommand().get(event);
        }
        if (StringUtil.isBlank(executeSql)) {
            logger.error("事件:{}, 执行SQL不能为空", event);
            throw new SdkException("执行SQL不能为空");
        }

        Result result = new Result();
        int[] execute = null;
        try {
            // 2、设置参数
            execute = connectorInstance.execute(databaseTemplate -> batchUpdate(databaseTemplate, executeSql, fields, data));
        } catch (Exception e) {
            // 出现失败时，服务降级为逐条处理
            forceUpdate(connectorInstance, context, executeSql, fields, event, data, result);
        }

        if (null != execute) {
            int batchSize = execute.length;
            for (int i = 0; i < batchSize; i++) {
                /**
                 * MySQL返回结果：
                 * With ON DUPLICATE KEY UPDATE, the affected-rows value per row is 1 if the row is inserted as a new row, 2 if an existing row is updated, and 0 if an existing row is set to its current values.
                 */
                if (execute[i] == 1 || execute[i] == 2 || execute[i] == -2
                        || (context.isForceUpdate() && execute[i] == 0)) {
                    result.getSuccessData().add(data.get(i));
                    continue;
                }
                if (isInsert(event)) {
                    result.getFailData().add(data.get(i));
                    if (StringUtil.isBlank(result.getError())) {
                        result.getError().append("目标表数据可能存在");
                    }
                }

            }
        }
        return result;
    }

    /**
     * 是否使用 JDBC 事务包装批量写入。ClickHouse 等不支持事务的引擎应返回 false。
     */
    protected boolean useJdbcTransaction() {
        return true;
    }

    protected int[] batchUpdate(DatabaseTemplate databaseTemplate, String executeSql, List<Field> fields, List<Map> data) throws Exception {
        if (!useJdbcTransaction()) {
            return databaseTemplate.batchUpdate(executeSql, batchRows(fields, data));
        }
        SimpleConnection connection = databaseTemplate.getSimpleConnection();
        try {
            connection.setAutoCommit(false);
            int[] result = databaseTemplate.batchUpdate(executeSql, batchRows(fields, data));
            connection.commit();
            return result;
        } catch (Exception e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private void forceUpdate(DatabaseConnectorInstance connectorInstance, PluginContext context, String executeSql, List<Field> fields, String event, List<Map> data, Result result) {
        data.forEach(row -> {
            try {
                int execute = connectorInstance.execute(databaseTemplate -> databaseTemplate.update(executeSql, batchRow(fields, row)));
                if (execute == 0) {
                    throw new SdkException("数据不存在或执行异常");
                }
                result.getSuccessData().add(row);
                printTraceLog(context, event, row, Boolean.TRUE, null);
            } catch (Exception e) {
                result.getFailData().add(row);
                result.getError().append(context.getTraceId()).append(" SQL:").append(executeSql).append(System.lineSeparator()).append("ERROR:").append(e.getMessage()).append(System.lineSeparator());
                printTraceLog(context, event, row, Boolean.FALSE, e.getMessage());
            }
        });
    }

    @Override
    public Map<String, String> getSourceCommand(CommandConfig commandConfig) {
        Table table = commandConfig.getTable();
        if (StringUtil.isBlank(table.getType())) {
            table.setType(TableTypeEnum.TABLE.getCode());
        }
        TableTypeEnum tableType = TableTypeEnum.getTableType(table.getType());
        if (tableType == getExtendedTableType()) {
            return getSourceCommandWithSQL(commandConfig);
        }

        List<String> primaryKeys = PrimaryKeyUtil.findTablePrimaryKeys(table);
        if (CollectionUtils.isEmpty(primaryKeys)) {
            return new HashMap<>();
        }

        String tableName = table.getName();
        if (StringUtil.isBlank(tableName)) {
            logger.error("数据源表不能为空.");
            throw new SdkException("数据源表不能为空.");
        }

        // 架构名
        String schema = buildSchemaWithQuotation(resolveSchemaOrCatalog(commandConfig));
        // 同步字段
        List<Field> columns = filterColumn(table.getColumn());
        // 获取过滤SQL
        final String queryFilterSql = getQueryFilterSql(commandConfig);

        // 获取分页SQL
        Map<String, String> map = new HashMap<>();
        SqlBuilderConfig buildSqlConfig = new SqlBuilderConfig(this, schema, tableName, primaryKeys, columns, queryFilterSql);
        map.put(ConnectorConstant.OPERTION_QUERY_SOURCE_IN, SqlBuilderEnum.QUERY.getSqlBuilder().buildQuerySql(buildSqlConfig));
        // 业务过滤原文：划界重建 SQL 时直接读，勿从分页 QUERY 反解析
        map.put(ConnectorConstant.OPERTION_QUERY_FILTER, queryFilterSql);
        buildSql(map, SqlBuilderEnum.QUERY, buildSqlConfig);

        // 构建游标分页SQL
        buildSql(map, SqlBuilderEnum.QUERY_CURSOR, buildSqlConfig);
        // 记录实际参与游标的主键列表，用于全量同步时获取游标占位符
        map.put(ConnectorConstant.CURSOR_PK_NAMES, StringUtil.join(primaryKeys, StringUtil.COMMA));
        // 获取查询总数SQL
        map.put(SqlBuilderEnum.QUERY_COUNT.getName(), getQueryCountSql(buildSqlConfig));
        return map;
    }

    private Map<String, String> getSourceCommandWithSQL(CommandConfig commandConfig) {
        // 获取过滤SQL
        String queryFilterSql = getQueryFilterSql(commandConfig);
        Table table = commandConfig.getTable();
        Map<String, String> map = new HashMap<>();
        List<String> primaryKeys = PrimaryKeyUtil.findTablePrimaryKeys(table);
        if (CollectionUtils.isEmpty(primaryKeys)) {
            return map;
        }

        // 获取查询SQL
        String querySql = String.valueOf(table.getExtInfo().get(ConnectorConstant.CUSTOM_TABLE_SQL));

        // 存在条件
        if (StringUtil.isNotBlank(queryFilterSql)) {
            querySql += queryFilterSql;
        }
        map.put(ConnectorConstant.OPERTION_QUERY_SOURCE_IN, querySql);
        map.put(ConnectorConstant.OPERTION_QUERY_FILTER, queryFilterSql);
        PageSql pageSql = new PageSql(querySql, StringUtil.EMPTY, primaryKeys, table.getColumn());
        map.put(SqlBuilderEnum.QUERY.getName(), getPageSql(pageSql));
        // 获取查询总数SQL
        map.put(SqlBuilderEnum.QUERY_COUNT.getName(), "SELECT COUNT(*) FROM (" + querySql + ") DBS_T");
        return map;
    }

    @Override
    public Map<String, String> getTargetCommand(CommandConfig commandConfig) {
        Table table = commandConfig.getTable();
        List<String> primaryKeys = PrimaryKeyUtil.findTablePrimaryKeys(table);
        if (CollectionUtils.isEmpty(primaryKeys)) {
            return new HashMap<>();
        }

        String tableName = table.getName();
        if (StringUtil.isBlank(tableName)) {
            logger.error("目标源表不能为空.");
            throw new SdkException("目标源表不能为空.");
        }

        // 架构名
        String schema = buildSchemaWithQuotation(resolveSchemaOrCatalog(commandConfig));
        // 同步字段
        List<Field> column = filterColumn(table.getColumn());
        SqlBuilderConfig config = new SqlBuilderConfig(this, schema, tableName, primaryKeys, column, "");

        // 获取增删改SQL
        Map<String, String> map = new HashMap<>();
        map.put(SqlBuilderEnum.INSERT.getName(), buildInsertSql(config));
        if (commandConfig.isForceUpdate()) {
            DatabaseConnectorInstance instance = (DatabaseConnectorInstance) commandConfig.getConnectorInstance();
            map.put(ConnectorConstant.OPERTION_UPSERT, buildUpsertSql(instance, config));
        } else {
            buildSql(map, SqlBuilderEnum.UPDATE, config);
        }
        buildSql(map, SqlBuilderEnum.DELETE, config);

        map.put(ConnectorConstant.OPERTION_QUERY_TARGET_IN, SqlBuilderEnum.QUERY.getSqlBuilder().buildQuerySql(config));
        buildSql(map, SqlBuilderEnum.QUERY_TARGET, config);
        buildSql(map, SqlBuilderEnum.QUERY_TARGET_CURSOR, config);

        //查询目标总数SQL
        final String queryFilterSql = getQueryFilterSql(commandConfig);
        SqlBuilderConfig buildSqlConfig = new SqlBuilderConfig(this, schema, tableName, primaryKeys, column, queryFilterSql);
        map.put(SqlBuilderEnum.TARGET_QUERY_COUNT.getName(), getQueryTargetCountSql(buildSqlConfig));
        return map;
    }

    /**
     * 获取数据库名
     *
     * @param database
     * @param connection
     * @return
     */
    protected String getCatalog(String database, Connection connection) throws SQLException {
        return StringUtil.isNotBlank(database) ? database : connection.getCatalog();
    }

    /**
     * 获取架构名
     *
     * @param schema
     * @param connection
     * @return
     */
    protected String getSchema(String schema, Connection connection) throws SQLException {
        return StringUtil.isNotBlank(schema) ? schema : connection.getSchema();
    }

    /**
     * 获取架构名前缀（含点号），空则返回空串。
     */
    protected String buildSchemaWithQuotation(String schema) {
        StringBuilder s = new StringBuilder();
        if (StringUtil.isNotBlank(schema)) {
            s.append(buildWithQuotation(schema)).append(".");
        }
        return s.toString();
    }

    /**
     * 拼表名前缀：优先 schema（Oracle/PG）；schema 空时回退 catalog（MySQL 库名）。
     */
    protected String resolveSchemaOrCatalog(CommandConfig commandConfig) {
        if (commandConfig == null) {
            return StringUtil.EMPTY;
        }
        if (StringUtil.isNotBlank(commandConfig.getSchema())) {
            return commandConfig.getSchema();
        }
        return StringUtil.getIfBlank(commandConfig.getCatalog(), StringUtil.EMPTY);
    }

    /**
     * 解析游标划界使用的主键名（优先 command 中 CURSOR_PK_NAMES）。
     */
    private List<String> resolveCursorPrimaryKeys(Map<String, String> command, Table table) {
        if (command != null) {
            String cursorPkNames = command.get(ConnectorConstant.CURSOR_PK_NAMES);
            if (StringUtil.isNotBlank(cursorPkNames)) {
                return Arrays.stream(StringUtil.split(cursorPkNames, StringUtil.COMMA))
                        .map(String::trim)
                        .filter(StringUtil::isNotBlank)
                        .collect(Collectors.toList());
            }
        }
        List<Field> pkFields = PrimaryKeyUtil.findPrimaryKeyFields(table.getColumn());
        if (CollectionUtils.isEmpty(pkFields)) {
            return Collections.emptyList();
        }
        return pkFields.stream().map(Field::getName).collect(Collectors.toList());
    }

    /**
     * 按主键名顺序取字段定义。
     */
    private List<Field> resolvePrimaryKeyFields(List<Field> columns, List<String> primaryKeys) {
        Map<String, Field> fieldMap = new HashMap<>();
        for (Field field : columns) {
            if (field != null && StringUtil.isNotBlank(field.getName())) {
                fieldMap.putIfAbsent(field.getName(), field);
            }
        }
        List<Field> pkFields = new ArrayList<>(primaryKeys.size());
        for (String pk : primaryKeys) {
            Field field = fieldMap.get(pk);
            if (field == null) {
                for (Map.Entry<String, Field> entry : fieldMap.entrySet()) {
                    if (StringUtil.equalsIgnoreCase(entry.getKey(), pk)) {
                        field = entry.getValue();
                        break;
                    }
                }
            }
            if (field == null) {
                return Collections.emptyList();
            }
            pkFields.add(field);
        }
        return pkFields;
    }

    /**
     * 从已保存的 QUERY SQL 中截取用户过滤条件（含 WHERE，不含 ORDER BY/LIMIT）。
     * <p>只用 QUERY，不用 QUERY_CURSOR（后者可能含游标占位符）。
     */
    private String extractQueryFilter(Map<String, String> command) {
        if (CollectionUtils.isEmpty(command)) {
            return StringUtil.EMPTY;
        }
        String filter = command.get(ConnectorConstant.OPERTION_QUERY_FILTER);
        return filter == null ? StringUtil.EMPTY : filter;
    }

    /**
     * 构建复合键的游标分页条件（支持任意数量的主键）
     *
     * <p>对于单字段主键 (pk1)：生成条件：pk1 > ?</p>
     * <p>对于2字段主键 (pk1, pk2)：生成条件：(pk1 > ?) OR (pk1 = ? AND pk2 > ?)</p>
     * <p>对于3字段主键 (pk1, pk2, pk3)：生成条件：(pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR (pk1 = ? AND pk2 = ? AND pk3 > ?)</p>
     * <p>对于n字段主键：依此类推...</p>
     *
     * <p>原理：对于复合键 (pk1, pk2, ..., pkn)，要查询所有大于 (v1, v2, ..., vn) 的记录，
     * 需要满足：(pk1 > v1) OR (pk1 = v1 AND pk2 > v2) OR ... OR (pk1 = v1 AND pk2 = v2 AND ... AND pkn > vn)</p>
     *
     * @param sql         SQL构建器
     * @param primaryKeys 主键列表（支持任意长度）
     * @param noCondition 无过滤条件
     */
    private void buildCursorCondition(StringBuilder sql, List<String> primaryKeys, boolean noCondition) {
        if (primaryKeys.isEmpty()) {
            return;
        }

        // 单字段主键：直接使用 pk > ?
        if (primaryKeys.size() == 1) {
            if (!noCondition) {
                sql.append(" AND ");
            }
            sql.append(primaryKeys.get(0)).append(" > ? ");
            return;
        }

        // 复合键：构建 (pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR ...
        if (!noCondition) {
            sql.append(" AND ");
        }
        sql.append("(");

        for (int i = 0; i < primaryKeys.size(); i++) {
            if (i > 0) {
                sql.append(" OR ");
            }
            sql.append("(");

            // 前面的字段都是等号
            for (int j = 0; j < i; j++) {
                if (j > 0) {
                    sql.append(" AND ");
                }
                sql.append(primaryKeys.get(j)).append(" = ? ");
            }

            // 最后一个字段使用大于号
            if (i > 0) {
                sql.append(" AND ");
            }
            sql.append(primaryKeys.get(i)).append(" > ? ");
            sql.append(")");
        }

        sql.append(") ");
    }

    /**
     * 构建游标分页的WHERE条件和ORDER BY子句（不包含LIMIT/ROWNUM等分页限制）
     *
     * <p>用于在子类的getPageCursorSql方法中构建游标分页SQL的公共部分</p>
     *
     * @param sql    SQL构建器
     * @param config PageSql配置
     */
    protected void buildCursorConditionAndOrderBy(StringBuilder sql, PageSql config) {
        boolean noCondition = StringUtil.isBlank(config.getQueryFilter());
        // 没有过滤条件
        if (noCondition) {
            sql.append(" WHERE ");
        }

        // 使用buildPrimaryKeys处理主键
        List<String> primaryKeys = buildPrimaryKeys(config.getPrimaryKeys());

        // 构建复合键的游标分页条件: (pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR ...
        buildCursorCondition(sql, primaryKeys, noCondition);

        // 添加 ORDER BY - 必须按主键排序以保证游标分页的稳定性
        sql.append(" ORDER BY ").append(StringUtil.join(primaryKeys, StringUtil.COMMA));
    }

    /**
     * 仅构建游标分页的WHERE条件（不包含ORDER BY）
     *
     * <p>用于SQL Server等需要外层排序的场景，避免内外层重复ORDER BY</p>
     *
     * @param sql    SQL构建器
     * @param config PageSql配置
     */
    protected void buildCursorConditionOnly(StringBuilder sql, PageSql config) {
        boolean noCondition = StringUtil.isBlank(config.getQueryFilter());
        // 没有过滤条件
        if (noCondition) {
            sql.append(" WHERE ");
        }

        // 使用buildPrimaryKeys处理主键
        List<String> primaryKeys = buildPrimaryKeys(config.getPrimaryKeys());

        // 构建复合键的游标分页条件: (pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR ...
        buildCursorCondition(sql, primaryKeys, noCondition);
    }

    /**
     * 为分页查询添加ORDER BY子句（按主键排序）
     *
     * <p>用于在getPageSql方法中为非游标分页查询添加ORDER BY子句，确保分页结果的一致性</p>
     * <p>注意：非游标分页场景也必须添加ORDER BY，否则会导致数据重复或遗漏</p>
     *
     * @param sql    SQL构建器
     * @param config PageSql配置
     */
    protected void appendOrderByPrimaryKeys(StringBuilder sql, PageSql config) {
        // 使用buildPrimaryKeys处理主键
        final List<String> primaryKeys = buildPrimaryKeys(config.getPrimaryKeys());
        // 添加 ORDER BY - 必须按主键排序以保证游标分页的稳定性
        sql.append(" ORDER BY ").append(StringUtil.join(primaryKeys, StringUtil.COMMA));
    }

    /**
     * 构建游标分页的参数数组核心逻辑（不包括数据库特定的OFFSET等参数）
     *
     * <p>返回游标条件参数，不包含pageSize等分页参数</p>
     *
     * @param cursors 当前游标值数组
     * @return 游标条件参数数组，如果无游标则返回null
     */
    protected Object[] buildCursorArgs(Object[] cursors) {
        if (null == cursors || cursors.length == 0) {
            return null;
        }
        // 单字段主键：只需要 pk > ?，参数为 [last_pk]
        int pkCount = cursors.length;
        if (pkCount == 1) {
            return new Object[]{cursors[0]};
        }

        // 复合键（支持任意数量的主键）
        // WHERE 条件为 (pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR (pk1 = ? AND pk2 = ? AND pk3 > ?) OR ...
        //
        // 参数数量计算：等差数列求和
        // - 1个主键：1个参数 (pk1 > ?)
        // - 2个主键：1+2=3个参数 (pk1 > ?) OR (pk1 = ? AND pk2 > ?)
        // - 3个主键：1+2+3=6个参数 (pk1 > ?) OR (pk1 = ? AND pk2 > ?) OR (pk1 = ? AND pk2 = ? AND pk3 > ?)
        // - n个主键：1+2+...+n = n*(n+1)/2 个参数
        //
        // 参数顺序示例（2个主键，cursors=[v1, v2]）：
        // [v1, v1, v2] 对应条件 (pk1 > v1) OR (pk1 = v1 AND pk2 > v2)
        // 参数顺序示例（3个主键，cursors=[v1, v2, v3]）：
        // [v1, v1, v2, v1, v2, v3] 对应条件 (pk1 > v1) OR (pk1 = v1 AND pk2 > v2) OR (pk1 = v1 AND pk2 = v2 AND pk3 > v3)
        int paramCount = pkCount * (pkCount + 1) / 2;
        Object[] cursorArgs = new Object[paramCount];

        int index = 0;
        // 遍历每个主键字段，生成对应的参数
        for (int i = 0; i < pkCount; i++) {
            // 对于第 i 个主键，前面的所有主键都需要等号条件
            for (int j = 0; j < i; j++) {
                cursorArgs[index++] = cursors[j];
            }
            // 第 i 个主键使用大于号条件
            cursorArgs[index++] = cursors[i];
        }

        return cursorArgs;
    }

    /**
     * 根据当前运行的参数，动态拼接 WHERE 查询条件
     */
    private String buildQueryCondition(BooleanFilter baseQuery, List<Object> args) {
        if (baseQuery == null) {
            return null;
        }
        List<BooleanFilter> clauses = baseQuery.getClauses();
        List<AbstractFilter> rootFilters = baseQuery.getFilters();
        if (CollectionUtils.isEmpty(clauses) && CollectionUtils.isEmpty(rootFilters)) {
            return null;
        }
        StringBuilder sql = new StringBuilder();
        if (!CollectionUtils.isEmpty(rootFilters)) {
            createFilterSql(rootFilters, args, sql);
            return sql.length() > 0 ? sql.toString() : null;
        }
        appendConditionSql(clauses, args, sql);
        return sql.length() > 0 ? sql.toString() : null;
    }

    /**
     * 解析/处理【目标端读取器】的查询 SQL，动态拼接查询条件
     */
    private String buildTargetReaderSql(String querySql, String condition) {
        // 无查询条件，直接返回原SQL
        if (StringUtil.isBlank(condition)) {
            return trimTrailingAndOrWhere(querySql);
        }
        // 自动判断追加 WHERE 或 AND
        String keyword = querySql.toUpperCase(Locale.ROOT).contains(" WHERE ") ? " AND " : " WHERE ";
        return querySql + keyword + condition;
    }

    /**
     * 清理SQL尾部多余的 WHERE / AND 关键字
     */
    private String trimTrailingAndOrWhere(String sql) {
        String result = sql.replaceAll("(?i)\\s+AND\\s*$", "");
        result = result.replaceAll("(?i)\\s+WHERE\\s*$", "");
        return result;
    }

    /**
     * 根据条件 动态组装 sql 和参数
     */
    private void createFilterSql(List<AbstractFilter> filters, List<Object> args, StringBuilder sql) {
        int size = filters.size();
        for (int i = 0; i < size; i++) {
            AbstractFilter abstractFilter = filters.get(i);
            if (i > 0) {
                sql.append(" ").append(abstractFilter.getOperation().toUpperCase()).append(" ");
            }
            if (abstractFilter instanceof InFilter) {
                InFilter inList = (InFilter) abstractFilter;
                List<Object> binds = inList.getBindValues();
                if (CollectionUtils.isEmpty(binds)) {
                    throw new SdkException("InListFilter bindValues can not be empty.");
                }
                sql.append(buildWithQuotation(inList.getName())).append(" IN (");
                for (int j = 0; j < binds.size(); j++) {
                    if (j > 0) {
                        sql.append(StringUtil.COMMA);
                    }
                    sql.append("?");
                }
                sql.append(")");
                args.addAll(binds);
                continue;
            }
            FilterEnum filterEnum = FilterEnum.getFilterEnum(abstractFilter.getFilter());
            sql.append(abstractFilter.getName());
            if (filterEnum == FilterEnum.IS_NULL || filterEnum == FilterEnum.IS_NOT_NULL) {
                sql.append(" ").append(filterEnum.getName().toUpperCase());
                continue;
            }
            sql.append(String.format(" %s ?", filterEnum.getName()));
            switch (filterEnum) {
                case EQUAL:
                case NOT_EQUAL:
                case LT:
                case LT_AND_EQUAL:
                case GT:
                case GT_AND_EQUAL:
                    args.add(abstractFilter.getValue());
                    break;
                default:
                    throw new SdkException("Unsupported filter type: " + filterEnum.getName());
            }
        }
    }

    /**
     * 将嵌套的 {@link BooleanFilter} 子句拼为参数化条件（子句之间用子句上的 {@link OperationEnum} 连接）。
     *
     * @param clauses 子句列表
     * @param args    参数列表
     * @param sql     输出 SQL 片段
     */
    private void appendConditionSql(List<BooleanFilter> clauses, List<Object> args, StringBuilder sql) {
        int size = clauses.size();
        for (int i = 0; i < size; i++) {
            BooleanFilter booleanFilter = clauses.get(i);
            List<AbstractFilter> filters = booleanFilter.getFilters();
            if (CollectionUtils.isEmpty(filters)) {
                continue;
            }
            if (i > 0) {
                sql.append(" ").append(booleanFilter.getOperationEnum().name().toUpperCase()).append(" ");
            }
            sql.append("(");
            createFilterSql(filters, args, sql);
            sql.append(")");
        }
    }

    /**
     * 获取查询条件SQL
     *
     * @param commandConfig
     * @return
     */
    private String getQueryFilterSql(CommandConfig commandConfig) {
        List<Filter> filter = commandConfig.getFilter();
        if (CollectionUtils.isEmpty(filter)) {
            return "";
        }
        Table table = commandConfig.getTable();
        Map<String, Field> fieldMap = new HashMap<>();
        table.getColumn().forEach(field -> fieldMap.put(field.getName(), field));

        // 过滤条件SQL
        StringBuilder sql = new StringBuilder();

        // 拼接并且SQL
        String addSql = buildFilterSql(fieldMap, OperationEnum.AND.getName(), filter);
        // 如果Add条件存在
        if (StringUtil.isNotBlank(addSql)) {
            sql.append(addSql);
        }

        // 拼接或者SQL
        String orSql = buildFilterSql(fieldMap, OperationEnum.OR.getName(), filter);
        // 如果Or条件和Add条件都存在
        if (StringUtil.isNotBlank(orSql) && StringUtil.isNotBlank(addSql)) {
            sql.append(" OR ");
        }
        sql.append(orSql);

        // 自定义SQL
        Optional<Filter> sqlFilter = filter.stream().filter(f -> StringUtil.equals(f.getOperation(), OperationEnum.SQL.getName())).findFirst();
        sqlFilter.ifPresent(f -> sql.append(f.getValue()));

        // 如果有条件加上 WHERE
        if (StringUtil.isNotBlank(sql.toString())) {
            // WHERE (USER.USERNAME = 'zhangsan' AND USER.AGE='20') OR (USER.TEL='18299996666')
            sql.insert(0, " WHERE ");
        }
        return sql.toString();
    }

    /**
     * 去重列名
     *
     * @param column
     * @return
     */
    private List<Field> filterColumn(List<Field> column) {
        Set<String> mark = new HashSet<>();
        List<Field> fields = new ArrayList<>();
        for (Field c : column) {
            String name = c.getName();
            if (StringUtil.isBlank(name)) {
                throw new SdkException("The field name can not be empty.");
            }
            if (!mark.contains(name)) {
                fields.add(c);
                mark.add(name);
            }
        }
        return fields;
    }

    /**
     * 根据过滤条件获取查询SQL
     *
     * @param fieldMap
     * @param operator {@link OperationEnum}
     * @param filter
     * @return
     */
    private String buildFilterSql(Map<String, Field> fieldMap, String operator, List<Filter> filter) {
        List<Filter> list = filter.stream().filter(f -> StringUtil.equals(f.getOperation(), operator)).collect(Collectors.toList());
        if (CollectionUtils.isEmpty(list)) {
            return "";
        }

        int size = list.size();
        int end = size - 1;
        StringBuilder sql = new StringBuilder();
        sql.append("(");
        Filter c = null;
        for (int i = 0; i < size; i++) {
            c = list.get(i);
            Field field = fieldMap.get(c.getName());
            Assert.notNull(field, "条件字段无效.");
            // "USER" = 'zhangsan'
            sql.append(buildWithQuotation(field.getName()));
            // 如果使用了函数则不加引号
            FilterEnum filterEnum = FilterEnum.getFilterEnum(c.getFilter());
            switch (filterEnum) {
                case IN:
                    sql.append(StringUtil.SPACE).append(FilterEnum.IN.getName()).append(StringUtil.SPACE).append("(");
                    sql.append(c.getValue());
                    sql.append(")");
                    break;
                case IS_NULL:
                case IS_NOT_NULL:
                    sql.append(StringUtil.SPACE).append(filterEnum.getName().toUpperCase()).append(StringUtil.SPACE);
                    break;
                default:
                    // > 10
                    sql.append(StringUtil.SPACE).append(c.getFilter()).append(StringUtil.SPACE);
                    sql.append(buildFilterValue(c.getValue()));
                    break;
            }
            if (i < end) {
                sql.append(StringUtil.SPACE).append(operator).append(StringUtil.SPACE);
            }
        }
        sql.append(")");
        return sql.toString();
    }

    /**
     * 获取条件值引号（如包含系统表达式则排除引号）
     *
     * @param value
     * @return
     */
    private String buildFilterValue(String value) {
        if (StringUtil.isNotBlank(value)) {
            // 排除定时表达式
            if (QuartzFilterEnum.getQuartzFilterEnum(value) == null) {
                // 系统函数表达式 $select max(update_time)$
                Matcher matcher = Pattern.compile("^[$].*[$]$").matcher(value);
                if (matcher.find()) {
                    return StringUtil.substring(value, 1, value.length() - 1);
                }
            }
        }
        return StringUtil.SINGLE_QUOTATION + value + StringUtil.SINGLE_QUOTATION;
    }

    /**
     * 生成SQL
     *
     * @param map
     * @param builderType
     * @param config
     */
    private void buildSql(Map<String, String> map, SqlBuilderEnum builderType, SqlBuilderConfig config) {
        map.put(builderType.getName(), builderType.getSqlBuilder().buildSql(config));
    }

    /**
     * 返回表主键
     *
     * @param md
     * @param catalog
     * @param schema
     * @param tableName
     * @return
     * @throws SQLException
     */
    private List<String> findTablePrimaryKeys(DatabaseMetaData md, String catalog, String schema, String tableName) throws SQLException {
        // 根据表名获得主键结果集
        ResultSet rs = null;
        List<String> primaryKeys = new ArrayList<>();
        try {
            rs = md.getPrimaryKeys(catalog, schema, tableName);
            while (rs.next()) {
                primaryKeys.add(rs.getString("COLUMN_NAME"));
            }
        } finally {
            DatabaseUtil.close(rs);
        }
        return primaryKeys;
    }

    protected List<Object[]> batchRows(List<Field> fields, List<Map> data) {
        return data.stream().map(row -> batchRow(fields, row)).collect(Collectors.toList());
    }

    private Object[] batchRow(List<Field> fields, Map row) {
        List<Object> args = new ArrayList<>();
        for (Field f : fields) {
            Object val = row.get(f.getName());
            if (val instanceof CustomData) {
                CustomData cd = (CustomData) val;
                args.addAll(cd.apply());
                continue;
            }
            args.add(wrapBindParameter(f, val));
        }
        return args.toArray();
    }

    /**
     * OceanBase 等对 UPSERT 中二进制列绑参较敏感，显式声明 JDBC 类型避免 setObject 推断失败。
     */
    protected Object wrapBindParameter(Field field, Object val) {
        if (!(val instanceof byte[])) {
            return val;
        }
        return new SqlParameterValue(resolveBinarySqlType(field), val);
    }

    private static int resolveBinarySqlType(Field field) {
        if (field == null || StringUtil.isBlank(field.getTypeName())) {
            return Types.VARBINARY;
        }
        String type = field.getTypeName().trim().toUpperCase(Locale.ROOT);
        if (type.endsWith("BLOB") || "BLOB".equals(type)) {
            return Types.BLOB;
        }
        return Types.VARBINARY;
    }

    private void printTraceLog(PluginContext context, String event, Map row, boolean success, String message) {
        if (success) {
            // 仅开启traceId时才输出日志
            if (context.isEnablePrintTraceInfo()) {
                logger.info("{} {}表事件{}, 执行{}成功, {}", context.getTraceId(), context.getTargetTable().getName(), context.getEvent(), event, row);
            }
            return;
        }
        logger.error("{} {}表事件{}, 执行{}失败:{}, DATA:{}", context.getTraceId(), context.getTargetTable().getName(), context.getEvent(), event, message, row);
    }

    /**
     * 生成列定义中的类型片段（不含列名），用于同构订正等 DDL。
     */
    public String formatPhysicalType(Field sourceDefinition) {
        String raw = sourceDefinition.getTypeName();
        // 空类型按 VARCHAR 兜底，避免下游拼接非法 DDL
        if (StringUtil.isBlank(raw)) {
            return "VARCHAR(255)";
        }
        String t = raw.trim().toUpperCase(Locale.ROOT);
        int size = Math.max(0, sourceDefinition.getColumnSize());
        int ratio = Math.max(0, sourceDefinition.getRatio());
        //需要设置精度的类型
        if ("DECIMAL".equals(t) || "NUMERIC".equals(t) || "NUMBER".equals(t)) {
            return formatDecimalTypeFragment(t, size, ratio);
        }
        //CHAR / VARCHAR / NCHAR / NVARCHAR / 二进制(BINARY/VARBINARY/RAW)
        if (t.contains("CHAR") || t.contains("BINARY") || t.contains("RAW") || t.contains("BYTEA")) {
            return formatCharOrBinaryTypeFragment(t, size);
        }
        return t;
    }

    private static String formatDecimalTypeFragment(String t, int size, int ratio) {
        if (size > 0 && ratio > 0) {
            return String.format(Locale.ROOT, "%s(%d,%d)", t, size, ratio);
        } else if (size > 0 && ratio == 0) {
            return String.format(Locale.ROOT, "%s(%d)", t, size);
        }
        return t;
    }

    private String formatCharOrBinaryTypeFragment(String t, int size) {
        int len = size > 0 ? size : defaultLengthForCharFamily(t);
        return String.format(Locale.ROOT, "%s(%d)", t, len);
    }

    private int defaultLengthForCharFamily(String t) {
        if (t.contains("TEXT") || "CLOB".equals(t) || "NCLOB".equals(t)) {
            return 65535;
        }
        return 255;
    }

}