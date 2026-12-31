package org.dbsyncer.sdk.connector.database;

import org.dbsyncer.common.model.Paging;
import org.dbsyncer.sdk.model.Table;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/** 目录查询仅接受连接器定义的 SQL。库名、搜索词和表名通过 JDBC 参数传递。 */
public final class CatalogQuery {
    public static final int BATCH_SIZE = 500;
    private final String select;
    private final String owner;
    private final Dialect dialect;

    public enum Dialect {
        DEFAULT, SQL_SERVER, CLICKHOUSE, ORACLE
    }

    public CatalogQuery(String select, String owner) {
        this(select, owner, Dialect.DEFAULT);
    }

    public CatalogQuery(String select, String owner, Dialect dialect) {
        this.select = select;
        this.owner = owner;
        this.dialect = dialect;
    }

    private String from() {
        return " FROM (" + select + ") catalog_rows WHERE 1=1";
    }

    private List<String> parameters() {
        List<String> args = new ArrayList<>();
        if (owner != null) {
            args.add(owner);
        }
        return args;
    }

    /** names 为空引用时按表名游标读取源表，否则批量查询指定表名。 */
    public List<Table> batch(Connection connection, String after, List<String> names) throws SQLException {
        List<String> args = parameters();
        StringBuilder sql = new StringBuilder("SELECT ");
        if (dialect == Dialect.SQL_SERVER && names == null) {
            sql.append("TOP ").append(BATCH_SIZE).append(' ');
        }
        sql.append("table_name, table_type").append(from());
        if (names != null) {
            if (names.isEmpty()) {
                return Collections.emptyList();
            }
            sql.append(dialect == Dialect.CLICKHOUSE ? " AND upperUTF8(table_name) IN (" : " AND UPPER(table_name) IN (")
                    .append(String.join(",", Collections.nCopies(names.size(), "?"))).append(')');
            for (String name : names) {
                args.add(name.toUpperCase(Locale.ROOT));
            }
        } else {
            sql.append(" AND table_type = 'TABLE'");
            if (after != null) {
                sql.append(" AND table_name > ?");
                args.add(after);
            }
            sql.append(" ORDER BY table_name");
            if (dialect == Dialect.ORACLE) {
                sql.insert(0, "SELECT * FROM (").append(") WHERE ROWNUM <= ").append(BATCH_SIZE);
            } else if (dialect != Dialect.SQL_SERVER) {
                sql.append(" LIMIT ").append(BATCH_SIZE);
            }
        }
        return read(connection, sql.toString(), args);
    }

    public Paging<Table> page(Connection connection, String keyword, boolean mainOnly, int pageNum, int pageSize)
            throws SQLException {
        List<String> args = parameters();
        String filter = from() + (mainOnly ? " AND table_type = 'TABLE'" : "");
        if (!keyword.isEmpty() && dialect == Dialect.CLICKHOUSE) {
            // ClickHouse 不支持 LIKE ... ESCAPE，按字面量查找，保留表名中的 _ 和 %。
            filter += " AND position(upperUTF8(table_name), ?) > 0";
            args.add(keyword);
        } else if (!keyword.isEmpty()) {
            filter += " AND UPPER(table_name) LIKE ? ESCAPE '!'";
            args.add("%" + keyword.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%");
        }
        Paging<Table> page = new Paging<>(pageNum, pageSize);
        try (PreparedStatement count = connection.prepareStatement("SELECT COUNT(*)" + filter)) {
            bind(count, args);
            try (ResultSet rows = count.executeQuery()) {
                if (rows.next()) {
                    page.setTotal(rows.getLong(1));
                }
            }
        }
        long offset = ((long) pageNum - 1) * pageSize;
        if (offset < page.getTotal()) {
            String sql;
            if (dialect == Dialect.ORACLE) {
                sql = "SELECT table_name, table_type FROM (SELECT table_name, table_type,"
                        + " ROW_NUMBER() OVER (ORDER BY table_name) rn" + filter + ") WHERE rn BETWEEN "
                        + (offset + 1) + " AND " + (offset + pageSize) + " ORDER BY rn";
            } else {
                sql = "SELECT table_name, table_type" + filter + " ORDER BY table_name LIMIT " + pageSize
                        + " OFFSET " + offset;
            }
            page.setData(read(connection, sql, args));
        }
        return page;
    }

    private List<Table> read(Connection connection, String sql, List<String> args) throws SQLException {
        List<Table> result = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, args);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    Table table = new Table();
                    table.setName(rows.getString(1));
                    table.setType(rows.getString(2));
                    result.add(table);
                }
            }
        }
        return result;
    }

    private void bind(PreparedStatement statement, List<String> args) throws SQLException {
        for (int i = 0; i < args.size(); i++) {
            if (dialect == Dialect.SQL_SERVER) {
                statement.setNString(i + 1, args.get(i));
            } else {
                statement.setString(i + 1, args.get(i));
            }
        }
    }
}
