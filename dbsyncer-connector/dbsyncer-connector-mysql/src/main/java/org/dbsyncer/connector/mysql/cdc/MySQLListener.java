/**
 * DBSyncer Copyright 2020-2023 All Rights Reserved.
 */
package org.dbsyncer.connector.mysql.cdc;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.RowsQueryEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.network.ServerException;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.alter.Alter;
import org.dbsyncer.common.QueueOverflowException;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.mysql.MySQLException;
import org.dbsyncer.connector.mysql.binlog.BinaryLogClient;
import org.dbsyncer.connector.mysql.binlog.BinaryLogRemoteClient;
import org.dbsyncer.sdk.config.DatabaseConfig;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.constant.DatabaseConstant;
import org.dbsyncer.sdk.listener.AbstractDatabaseListener;
import org.dbsyncer.sdk.listener.ChangedEvent;
import org.dbsyncer.sdk.listener.TransactionMetadataListener;
import org.dbsyncer.sdk.listener.event.DDLChangedEvent;
import org.dbsyncer.sdk.listener.event.RowChangedEvent;
import org.dbsyncer.sdk.model.ChangedOffset;
import org.dbsyncer.sdk.util.SqlParserUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * @Author AE86
 * @Version 1.0.0
 * @Date 2022-05-28 22:02
 */
public class MySQLListener extends AbstractDatabaseListener implements TransactionMetadataListener {

    protected final Logger logger = LoggerFactory.getLogger(getClass());

    protected final String binlogFilenameKey = "fileName";
    protected final String binlogPositionKey = "position";
    protected final Map<Long, TableMapEventData> tables = new HashMap<>();
    protected BinaryLogClient client;
    private final Lock connectLock = new ReentrantLock();

    private Consumer<Map<?, ?>> transactionEndHandler;
    private boolean notUniqueCodeEvent = true;
    private boolean transaction;
    private final BinlogCheckpoint checkpoint = new BinlogCheckpoint();
    private String resumeFile;
    private long resumePosition;

    @Override
    public void setTransactionEndHandler(Consumer<Map<?, ?>> handler) {
        this.transactionEndHandler = handler;
    }

    @Override
    public void start() {
        try {
            connectLock.lock();
            if (client != null && client.isConnected()) {
                logger.error(getAlreadyStartedMessage());
                return;
            }
            run();
        } catch (Exception e) {
            logger.error("启动失败:{}", e.getMessage());
            throw wrapException(e);
        } finally {
            connectLock.unlock();
        }
    }

    @Override
    public void close() {
        try {
            connectLock.lock();
            if (client != null) {
                // 重连间隙 connected=false 时也要 disconnect，才能置 stopped 并打断 keepalive
                client.disconnect();
            }
        } catch (Exception e) {
            logger.error("关闭失败:{}", e.getMessage());
        } finally {
            connectLock.unlock();
        }
    }

    @Override
    public Map<String, String> captureSnapshot() {
        try {
            final DatabaseConfig config = getConnectorInstance().getConfig();
            BinaryLogClient captureClient = createBinlogClient(config);
            captureClient.connect();
            refreshSnapshot(captureClient.getBinlogFilename(), captureClient.getBinlogPosition());
            captureClient.disconnect();
            Map<String, String> captured = new HashMap<>(2);
            captured.put(binlogFilenameKey, snapshot.get(binlogFilenameKey));
            captured.put(binlogPositionKey, snapshot.get(binlogPositionKey));
            return captured;
        } catch (Exception e) {
            logger.error(getCaptureSnapshotFailedMessage(), e.getMessage(), e);
            return Collections.emptyMap();
        }
    }

    @Override
    public void refreshEvent(ChangedOffset offset) {
        // 行位点仅用于追踪，不能当作独立恢复点。批次完成由 BinlogCheckpoint 确认。
    }

    @Override
    public synchronized void flushEvent() {
        String file;
        long position;
        synchronized (checkpoint) {
            file = checkpoint.file();
            position = checkpoint.position();
        }
        if (file != null && (!file.equals(snapshot.get(binlogFilenameKey))
                || !Long.toString(position).equals(snapshot.get(binlogPositionKey)))) {
            Map<String, String> previous = snapshot;
            snapshot = new HashMap<>(previous);
            refreshSnapshot(file, position);
            try {
                super.forceFlushEvent();
            } catch (RuntimeException e) {
                snapshot = previous;
                throw e;
            }
        }
    }

    protected BinaryLogClient createBinlogClient(DatabaseConfig config) throws Exception {
        return new BinaryLogRemoteClient(config.getHost(), config.getPort(), config.getUsername(), config.getPassword());
    }

    protected String getAlreadyStartedMessage() {
        return "MySQLExtractor is already started";
    }

    protected String getCaptureSnapshotFailedMessage() {
        return "捕获MySQL binlog位点失败:{}";
    }

    protected RuntimeException wrapException(Exception e) {
        return new MySQLException(e);
    }

    protected RuntimeException wrapException(String message) {
        return new MySQLException(message);
    }

    private void run() throws Exception {
        final DatabaseConfig config = getConnectorInstance().getConfig();
        boolean containsPos = snapshot.containsKey(binlogPositionKey);
        client = createBinlogClient(config);
        client.setBinlogFilename(snapshot.get(binlogFilenameKey));
        client.setBinlogPosition(containsPos ? Long.parseLong(snapshot.get(binlogPositionKey)) : 0);
        client.setTableMapEventByTableId(tables);
        client.registerEventListener(new InnerEventListener());
        client.registerLifecycleListener(new InnerLifecycleListener());

        client.connect();
    }

    private void boundary(String file, long position) {
        if (StringUtil.isBlank(file) || position < 4) {
            return;
        }
        resumeFile = file;
        resumePosition = position;
        checkpoint.boundary(file, position);
    }

    private void refresh(EventHeader header) {
        EventHeaderV4 eventHeaderV4 = (EventHeaderV4) header;
        refresh(null, eventHeaderV4.getNextPosition());
    }

    private void refresh(String binlogFilename, long nextPosition) {
        if (StringUtil.isNotBlank(binlogFilename)) {
            client.setBinlogFilename(binlogFilename);
        }
        if (0 < nextPosition) {
            client.setBinlogPosition(nextPosition);
        }
    }

    private void refreshSnapshot(String binlogFilename, long nextPosition) {
        snapshot.put(binlogFilenameKey, binlogFilename);
        snapshot.put(binlogPositionKey, String.valueOf(nextPosition));
    }

    @Override
    protected void dispatchChange(ChangedEvent event) {
        ChangedOffset offset = event.getChangedOffset();
        offset.onCompletion(checkpoint.register());
        boolean submitted = false;
        try {
            while (client.isConnected() && !Thread.currentThread().isInterrupted()) {
                try {
                    super.dispatchChange(event);
                    submitted = true;
                    return;
                } catch (QueueOverflowException busy) {
                    TimeUnit.MILLISECONDS.sleep(1);
                }
            }
            throw wrapException("Binlog 投递已中断");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw wrapException(interrupted);
        } finally {
            // 未投递的事件将从上一完整边界重读，不能遗留永远无法确认的计数。
            if (!submitted) {
                offset.complete();
            }
        }
    }

    final class InnerLifecycleListener implements BinaryLogRemoteClient.LifecycleListener {

        @Override
        public void onConnect(BinaryLogRemoteClient client) {
            transaction = false;
            notUniqueCodeEvent = true;
            // worker 启动前固定初始位置。文件已清理时保留原有追到最新位置的策略。
            String file = client.getBinlogFilename();
            long position = client.getBinlogPosition();
            if (!file.equals(resumeFile) || position != resumePosition) {
                boundary(file, position);
                flushEvent();
            }
        }

        @Override
        public void onException(BinaryLogRemoteClient client, Exception e) {
            if (!client.isConnected()) {
                return;
            }
            if (e instanceof ServerException) {
                ServerException serverException = (ServerException) e;
                if (serverException.getErrorCode() == 1236) {
                    String log = String.format("[%s]读取 Binlog 异常，重连时将检查请求文件是否存在。", client.getWorkerThreadName());
                    errorEvent(wrapException(log + e.getMessage()));
                    return;
                }
            }
            if (BinaryLogRemoteClient.isIncompleteEventGroupFailure(e)) {
                errorEvent(wrapException("缺少 TABLE_MAP，未跳过任何行。请核对最后完整位点："
                        + resumeFile + "/" + resumePosition + "，" + e.getMessage()));
                return;
            }
            errorEvent(wrapException(e.getMessage()));
        }

        @Override
        public void onDisconnect(BinaryLogRemoteClient client) {
            // 原通道仍保留已入队的数据。重连只回到投递完整的边界，进程重启使用持久化边界。
            if (resumeFile != null) {
                client.setBinlogFilename(resumeFile);
                client.setBinlogPosition(resumePosition);
            }
            tables.clear();
        }

    }

    final class InnerEventListener implements BinaryLogRemoteClient.EventListener {

        @Override
        public void onEvent(Event event) {
            // ROTATE > FORMAT_DESCRIPTION > TABLE_MAP > WRITE_ROWS > UPDATE_ROWS > DELETE_ROWS > XID
            EventHeader header = event.getHeader();
            if (header.getEventType() == EventType.XID) {
                refresh(header);
                finishTransaction(header);
                return;
            }

            if (header.getEventType() == EventType.ROWS_QUERY) {
                RowsQueryEventData data = event.getData();
                notUniqueCodeEvent = isNotUniqueCodeEvent(data.getQuery());
                return;
            }

            if (notUniqueCodeEvent && EventType.isUpdate(header.getEventType())) {
                refresh(header);
                UpdateRowsEventData data = event.getData();
                if (isFilterTable(data.getTableId())) {
                    data.getRows().forEach(m-> {
                        List<Object> after = Stream.of(m.getValue()).collect(Collectors.toList());
                        sendChangedEvent(new RowChangedEvent(getTableName(data.getTableId()), ConnectorConstant.OPERTION_UPDATE, after, client.getBinlogFilename(), client.getBinlogPosition()));
                    });
                }
                return;
            }
            if (notUniqueCodeEvent && EventType.isWrite(header.getEventType())) {
                refresh(header);
                WriteRowsEventData data = event.getData();
                if (isFilterTable(data.getTableId())) {
                    data.getRows().forEach(m-> {
                        List<Object> after = Stream.of(m).collect(Collectors.toList());
                        sendChangedEvent(new RowChangedEvent(getTableName(data.getTableId()), ConnectorConstant.OPERTION_INSERT, after, client.getBinlogFilename(), client.getBinlogPosition()));
                    });
                }
                return;
            }
            if (notUniqueCodeEvent && EventType.isDelete(header.getEventType())) {
                refresh(header);
                DeleteRowsEventData data = event.getData();
                if (isFilterTable(data.getTableId())) {
                    data.getRows().forEach(m-> {
                        List<Object> before = Stream.of(m).collect(Collectors.toList());
                        sendChangedEvent(new RowChangedEvent(getTableName(data.getTableId()), ConnectorConstant.OPERTION_DELETE, before, client.getBinlogFilename(), client.getBinlogPosition()));
                    });
                }
                return;
            }

            if (EventType.QUERY == header.getEventType()) {
                refresh(header);
                QueryEventData query = event.getData();
                String sql = query.getSql().trim();
                if (sql.endsWith(";")) {
                    sql = sql.substring(0, sql.length() - 1).trim();
                }
                if ("BEGIN".equalsIgnoreCase(sql) || "START TRANSACTION".equalsIgnoreCase(sql)) {
                    transaction = true;
                } else if ("COMMIT".equalsIgnoreCase(sql) || "ROLLBACK".equalsIgnoreCase(sql)) {
                    finishTransaction(header);
                    return;
                } else {
                    parseDDL(query);
                    if (!transaction) {
                        finish(header);
                    }
                }
                notUniqueCodeEvent = true;
                return;
            }

            // 切换binlog
            if (header.getEventType() == EventType.ROTATE) {
                RotateEventData data = event.getData();
                refresh(data.getBinlogFilename(), data.getBinlogPosition());
            }
        }

        private void finishTransaction(EventHeader header) {
            transaction = false;
            notUniqueCodeEvent = true;
            finish(header);
            if (transactionEndHandler != null) {
                transactionEndHandler.accept(tables);
            }
        }

        private void finish(EventHeader header) {
            long next = ((EventHeaderV4) header).getNextPosition();
            if (next >= 4) {
                boundary(client.getBinlogFilename(), next);
            }
        }

        private void parseDDL(QueryEventData data) {
            if (isNotUniqueCodeEvent(data.getSql())) {
                Statement statement = parseStatement(data.getSql());
                if (statement instanceof Alter) {
                    parseAlter(data, (Alter) statement);
                }
            }
        }

        private Statement parseStatement(String sql) {
            try {
                // skip BEGIN
                if (!StringUtil.equalsIgnoreCase("BEGIN", sql)) {
                    return SqlParserUtil.parse(sql);
                }
            } catch (JSQLParserException e) {
                logger.warn("不支持的ddl:{}", sql);
            }
            return null;
        }

        private void parseAlter(QueryEventData data, Alter alter) {
            // ALTER TABLE `test`.`my_user` MODIFY COLUMN `name` varchar(128) CHARACTER SET utf8 COLLATE utf8_bin NULL DEFAULT NULL AFTER `id`
            String tableName = StringUtil.replace(alter.getTable().getName(), StringUtil.BACK_QUOTE, StringUtil.EMPTY);
            // databaseName 的取值不能为 QueryEventData#getDatabase, getDatabase 获取的是执行 SQL 语句时所在的数据库上下文,
            // 不是 alter 语句修改的表所在的数据库
            // 依次执行下面两条语句 use db1; alter table db2.my_user add column name varchar(128);
            // data.getDatabase() 的值为 db1, 不是 db2, 必须从 alter 中获取 databaseName
            String databaseName = alter.getTable().getSchemaName();
            // alter 中没有 databaseName 说明是 alter table my_user xxx 这种格式, 直接在上下文中获取即可
            if (StringUtil.isBlank(databaseName)) {
                databaseName = data.getDatabase();
            }
            databaseName = StringUtil.replace(databaseName, StringUtil.BACK_QUOTE, StringUtil.EMPTY);
            if (isFilterTable(databaseName, tableName)) {
                sendChangedEvent(new DDLChangedEvent(tableName, ConnectorConstant.OPERTION_ALTER, data.getSql(), client.getBinlogFilename(), client.getBinlogPosition()));
            }
        }

        private String getTableName(long tableId) {
            return tables.get(tableId).getTable();
        }

        private boolean isFilterTable(long tableId) {
            final TableMapEventData tableMap = tables.get(tableId);
            return isFilterTable(tableMap.getDatabase(), tableMap.getTable());
        }

        private boolean isFilterTable(String dbName, String tableName) {
            return StringUtil.equalsIgnoreCase(database, dbName) && filterTable.contains(tableName);
        }

        private boolean isNotUniqueCodeEvent(String sql) {
            return !StringUtil.startsWith(sql, DatabaseConstant.DBS_UNIQUE_CODE);
        }

    }
}
