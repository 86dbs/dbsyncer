package org.dbsyncer.biz;

import org.dbsyncer.common.model.Paging;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.NumberUtil;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.base.ConnectorFactory;
import org.dbsyncer.parser.ConnectorProfile;
import org.dbsyncer.parser.model.Connector;
import org.dbsyncer.parser.util.ConnectorInstanceUtil;
import org.dbsyncer.sdk.connector.ConnectorInstance;
import org.dbsyncer.sdk.connector.DefaultConnectorServiceContext;
import org.dbsyncer.sdk.connector.database.CatalogQuery;
import org.dbsyncer.sdk.enums.TableTypeEnum;
import org.dbsyncer.sdk.model.Table;
import org.dbsyncer.sdk.storage.StorageService;
import org.dbsyncer.sdk.storage.ExecuteRequest;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** 按任务的库和 schema 访问物理表，避免将目录快照保存到任务配置。 */
@Component
public class MappingTableCatalog {

    @Resource
    private ConnectorProfile connectorProfile;

    @Resource
    private ConnectorFactory connectorFactory;

    @Resource
    private StorageService storageService;

    public Paging<Table> search(DefaultConnectorServiceContext context, List<Table> custom, Map<String, String> params,
                                boolean source, boolean ignoreMappedCase) {
        int pageNum = Math.max(1, NumberUtil.toInt(params.get("pageNum"), 1));
        int pageSize = Math.max(10, Math.min(200, NumberUtil.toInt(params.get("pageSize"), 50)));
        String keyword = StringUtil.trimToEmpty(params.get("searchKey")).toUpperCase(Locale.ROOT);
        boolean mainOnly = Boolean.parseBoolean(params.get("mainOnly"));
        Set<String> exact = new HashSet<>();
        String names = params.get("tableNames");
        if (StringUtil.isNotBlank(names)) {
            for (String name : StringUtil.split(names, StringUtil.VERTICAL_LINE)) {
                if (StringUtil.isNotBlank(name)) {
                    exact.add(name.toUpperCase(Locale.ROOT));
                }
            }
        }
        Consumer<Collection<Table>> exclude = NumberUtil.toInt(params.get("exclude"), 0) == 1 ? null
                : mappedFilter(context.getMappingId(), source, ignoreMappedCase);
        if (exclude == null && exact.isEmpty() && (mainOnly || CollectionUtils.isEmpty(custom))) {
            Paging<Table> result = pagePhysicalTables(context, keyword, mainOnly, pageNum, pageSize);
            if (result != null) {
                return result;
            }
        }
        return page(context, custom, table -> {
            String name = table.getName();
            if (StringUtil.isBlank(name) || (mainOnly && !TableTypeEnum.isTable(table.getType()))) {
                return false;
            }
            String upper = name.toUpperCase(Locale.ROOT);
            return (keyword.isEmpty() || upper.contains(keyword)) && (exact.isEmpty() || exact.contains(upper));
        }, pageNum, pageSize, exact, exclude, keyword);
    }

    public ConnectorInstance connect(DefaultConnectorServiceContext context) {
        String id = ConnectorInstanceUtil.buildConnectorInstanceId(context.getMappingId(),
                context.getConnectorId(), context.getSuffix());
        Connector connector = connectorProfile.getConnector(context.getConnectorId());
        Assert.notNull(connector, "The connector id is invalid.");
        return connectorFactory.connect(id, connector.getConfig(), context.getCatalog(), context.getSchema());
    }

    public Paging<Table> pagePhysicalTables(DefaultConnectorServiceContext context, String keyword,
                                             boolean mainOnly, int pageNum, int pageSize) {
        ConnectorInstance instance = connect(context);
        return connectorFactory.getConnectorService(instance.getConfig())
                .pageTables(instance, context, keyword, mainOnly, pageNum, pageSize);
    }

    public void scan(DefaultConnectorServiceContext context, String exactName, Consumer<Table> consumer) {
        ConnectorInstance instance = connect(context);
        connectorFactory.getConnectorService(instance.getConfig()).scanTables(instance, context, exactName, consumer);
    }

    public void scanMatching(DefaultConnectorServiceContext context, String keyword, Consumer<Table> consumer) {
        ConnectorInstance instance = connect(context);
        connectorFactory.getConnectorService(instance.getConfig()).scanMatchingTables(instance, context, keyword, consumer);
    }

    public List<Table> batch(DefaultConnectorServiceContext context, String after, List<String> names) {
        ConnectorInstance instance = connect(context);
        return connectorFactory.getConnectorService(instance.getConfig()).tableBatch(instance, context, after, names);
    }

    /** 接口收到的真实表名仍须精确校验，禁止把相似名称当作同一张表。 */
    public Map<String, Table> resolve(DefaultConnectorServiceContext context, Set<String> names) {
        Map<String, Table> result = new HashMap<>();
        if (!names.isEmpty()) {
            scanSelected(context, names, table -> {
                if (names.contains(table.getName())) {
                    result.put(table.getName(), table);
                }
            });
        }
        return result;
    }

    public void scanSelected(DefaultConnectorServiceContext context, Set<String> names, Consumer<Table> consumer) {
        if (names.isEmpty()) {
            scan(context, null, consumer);
            return;
        }
        List<String> all = new ArrayList<>(names);
        for (int i = 0; i < all.size(); i += CatalogQuery.BATCH_SIZE) {
            List<Table> rows = batch(context, null, all.subList(i, Math.min(all.size(), i + CatalogQuery.BATCH_SIZE)));
            if (rows == null) {
                scan(context, null, consumer);
                return;
            }
            rows.forEach(consumer);
        }
    }

    public Table find(DefaultConnectorServiceContext context, String name, String type) {
        List<Table> matches = new ArrayList<>(1);
        scan(context, name, table -> {
            if (type == null || type.equals(table.getType())) {
                matches.add(table);
            }
        });
        return matches.isEmpty() ? null : matches.get(0);
    }

    /** 排序前过滤。物理表与自定义表同名时保留两个选项。 */
    public Paging<Table> page(DefaultConnectorServiceContext context, List<Table> custom, Predicate<Table> filter,
                              int pageNum, int pageSize) {
        return page(context, custom, filter, pageNum, pageSize, Collections.emptySet(), null, "");
    }

    private Paging<Table> page(DefaultConnectorServiceContext context, List<Table> custom, Predicate<Table> filter,
                               int pageNum, int pageSize, Set<String> exact, Consumer<Collection<Table>> exclude,
                               String keyword) {
        Paging<Table> page = new Paging<>(pageNum, pageSize);
        TableWindow window = new TableWindow();
        page.setData(window.read(((long) pageNum - 1) * pageSize, pageSize, current -> {
            Map<String, Table> pending = new HashMap<>();
            Runnable flush = () -> {
                if (exclude != null && !pending.isEmpty()) {
                    exclude.accept(pending.values());
                }
                pending.forEach(current::add);
                pending.clear();
            };
            Consumer<Table> collect = table -> {
                if (filter.test(table)) {
                    pending.put(table.getName() + '\0' + table.getType(), table);
                    if (pending.size() >= CatalogQuery.BATCH_SIZE) {
                        flush.run();
                    }
                }
            };
            if (exact.isEmpty() && StringUtil.isNotBlank(keyword)) {
                scanMatching(context, keyword, collect);
            } else {
                scanSelected(context, exact, collect);
            }
            flush.run();
            if (custom != null) {
                for (int i = 0; i < custom.size(); i++) {
                    Table table = custom.get(i);
                    if (table != null && filter.test(table)) {
                        pending.put(table.getName() + "\0~" + i, table);
                        if (pending.size() >= CatalogQuery.BATCH_SIZE) {
                            flush.run();
                        }
                    }
                }
                flush.run();
            }
        }));
        page.setTotal(window.getTotal());
        return page;
    }

    /** 小任务只读一次表名。大任务按候选批次查重，不加载映射 JSON 或完整目录。 */
    private Consumer<Collection<Table>> mappedFilter(String taskId, boolean source, boolean ignoreCase) {
        String column = source ? "SOURCE_TABLE" : "TARGET_TABLE";
        String field = ignoreCase ? "UPPER(" + column + ")" : column;
        String from = field + " AS mapped FROM dbsyncer_table_group WHERE TASK_ID=?";
        List<Map<String, Object>> rows = storageService.queryList(ExecuteRequest.of(
                "SELECT " + from + " LIMIT " + (CatalogQuery.BATCH_SIZE + 1), taskId));
        if (rows.isEmpty()) {
            return null;
        }
        if (rows.size() <= CatalogQuery.BATCH_SIZE) {
            Set<String> mapped = mappedNames(rows);
            return tables -> tables.removeIf(t -> mapped.contains(normalize(t.getName(), ignoreCase)));
        }
        return tables -> {
            Set<String> names = new HashSet<>();
            tables.forEach(t -> names.add(normalize(t.getName(), ignoreCase)));
            List<String> args = new ArrayList<>();
            args.add(taskId);
            args.addAll(names);
            String sql = "SELECT DISTINCT " + from + " AND " + field + " IN ("
                    + String.join(",", Collections.nCopies(names.size(), "?")) + ")";
            Set<String> mapped = mappedNames(storageService.queryList(ExecuteRequest.of(sql, args.toArray())));
            tables.removeIf(t -> mapped.contains(normalize(t.getName(), ignoreCase)));
        };
    }

    private Set<String> mappedNames(List<Map<String, Object>> rows) {
        Set<String> names = new HashSet<>();
        rows.forEach(row -> names.add((String) row.get("mapped")));
        return names;
    }

    private String normalize(String name, boolean ignoreCase) {
        return ignoreCase ? name.toUpperCase(Locale.ROOT) : name;
    }

    /** 原生游标读取源表；无游标的连接器流式交付，每批最多 500 个表名。 */
    public int match(DefaultConnectorServiceContext source, DefaultConnectorServiceContext target,
                     BiFunction<List<String>, List<String>, Integer> writer, Runnable finish) {
        MatchBatch matches = new MatchBatch(target, writer);
        try {
            List<Table> rows = batch(source, null, null);
            if (rows == null) {
                scan(source, null, matches::accept);
            } else {
                String after = null;
                while (!rows.isEmpty()) {
                    rows.forEach(matches::accept);
                    if (rows.size() < CatalogQuery.BATCH_SIZE) {
                        break;
                    }
                    String last = rows.get(rows.size() - 1).getName();
                    Assert.state(!last.equals(after), "表目录游标未前进");
                    after = last;
                    rows = batch(source, after, null);
                }
            }
            matches.flush();
            return matches.added;
        } finally {
            if (matches.written) {
                finish.run();
            }
        }
    }

    private final class MatchBatch {
        private final DefaultConnectorServiceContext target;
        private final BiFunction<List<String>, List<String>, Integer> writer;
        private final List<String> names = new ArrayList<>(CatalogQuery.BATCH_SIZE);
        private int added;
        private boolean written;

        private MatchBatch(DefaultConnectorServiceContext target, BiFunction<List<String>, List<String>, Integer> writer) {
            this.target = target;
            this.writer = writer;
        }

        private void accept(Table table) {
            if (TableTypeEnum.isTable(table.getType())) {
                names.add(table.getName());
                if (names.size() == CatalogQuery.BATCH_SIZE) {
                    flush();
                }
            }
        }

        private void flush() {
            if (names.isEmpty()) {
                return;
            }
            Set<String> keys = new HashSet<>();
            names.forEach(name -> keys.add(name.toUpperCase(Locale.ROOT)));
            Set<String> exact = new HashSet<>();
            Map<String, String> found = new HashMap<>();
            Consumer<Table> collect = table -> {
                String key = table.getName().toUpperCase(Locale.ROOT);
                if (keys.contains(key) && TableTypeEnum.isTable(table.getType())) {
                    exact.add(table.getName());
                    // 空串标记有多个大小写候选，避免自动选错目标表。
                    found.merge(key, table.getName(), (a, b) -> a.equals(b) ? a : "");
                }
            };
            List<Table> candidates = batch(target, null, names);
            if (candidates == null) {
                scan(target, null, collect);
            } else {
                candidates.forEach(collect);
            }
            List<String> left = new ArrayList<>();
            List<String> right = new ArrayList<>();
            for (String name : names) {
                String matched = exact.contains(name) ? name : found.get(name.toUpperCase(Locale.ROOT));
                if (StringUtil.isNotBlank(matched)) {
                    left.add(name);
                    right.add(matched);
                }
            }
            if (!left.isEmpty()) {
                added += writer.apply(left, right);
                written = true;
            }
            names.clear();
        }
    }
}
