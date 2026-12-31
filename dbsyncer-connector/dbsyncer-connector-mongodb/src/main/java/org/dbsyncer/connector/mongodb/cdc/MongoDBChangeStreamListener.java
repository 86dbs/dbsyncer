/**
 * DBSyncer Copyright 2020-2026 All Rights Reserved.
 */
package org.dbsyncer.connector.mongodb.cdc;

import com.mongodb.MongoCommandException;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import org.bson.BsonDocument;
import org.bson.Document;
import org.dbsyncer.common.QueueOverflowException;
import org.dbsyncer.common.util.CollectionUtils;
import org.dbsyncer.common.util.StringUtil;
import org.dbsyncer.connector.mongodb.MongoConnectorInstance;
import org.dbsyncer.connector.mongodb.MongoDBException;
import org.dbsyncer.connector.mongodb.config.MongoDBConfig;
import org.dbsyncer.connector.mongodb.constant.MongoDBConstant;
import org.dbsyncer.connector.mongodb.util.MongoUtil;
import org.dbsyncer.sdk.constant.ConnectorConstant;
import org.dbsyncer.sdk.listener.AbstractListener;
import org.dbsyncer.sdk.listener.ChangedEvent;
import org.dbsyncer.sdk.listener.event.RowChangedEvent;
import org.dbsyncer.sdk.model.ChangedOffset;
import org.dbsyncer.sdk.model.Field;
import org.dbsyncer.sdk.model.Table;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * MongoDB Change Stream 实时增量监听器
 *
 * @author 穿云
 * @version 1.0.0
 * @date 2026-06-06 20:30
 */
public final class MongoDBChangeStreamListener extends AbstractListener<MongoConnectorInstance> {

    private final Logger logger = LoggerFactory.getLogger(getClass());

    private static final int DATABASE_THRESHOLD = 128;
    private static final String DATABASE_TOKEN = "mongodb.database.resumeToken";
    private final DatabaseCheckpoint checkpoint = new DatabaseCheckpoint();
    private volatile boolean databaseStream;
    private final List<CollectionWatcher> watchers = new ArrayList<>();
    private volatile boolean connected;
    private Worker worker;

    private boolean useDatabaseStream() {
        if (StringUtil.isNotBlank(snapshot.get(DATABASE_TOKEN))) {
            return true;
        }
        // 集合位点不等价于库级位点，已有任务继续按原集合恢复。
        return filterTable.size() > DATABASE_THRESHOLD
                && snapshot.keySet().stream().noneMatch(key -> key.startsWith(MongoDBConstant.RESUME_TOKEN_PREFIX));
    }

    @Override
    public void start() {
        if (CollectionUtils.isEmpty(filterTable)) {
            throw new MongoDBException("Change Stream 监听集合不能为空");
        }
        MongoConnectorInstance instance = getConnectorInstance();
        String databaseName = resolveDatabaseName();
        try {
            databaseStream = useDatabaseStream();
            if (databaseStream) {
                subscribe(instance.getConnection(), databaseName, null);
            } else {
                for (String collectionName : filterTable) {
                    subscribe(instance.getConnection(), databaseName, collectionName);
                }
            }
            if (watchers.isEmpty()) {
                throw new MongoDBException("没有可订阅的 MongoDB 集合");
            }
            connected = true;
            worker = new Worker();
            worker.setName("mongodb-cs-listener-" + instance.getConfig().getUrl() + "_" + worker.hashCode());
            worker.setDaemon(false);
            worker.start();
        } catch (Exception e) {
            logger.error("启动 MongoDB Change Stream 监听器失败", e);
            errorEvent(e);
            close();
            throw new MongoDBException("启动 MongoDB Change Stream 监听器失败: " + e.getMessage(), e);
        }
    }

    private void subscribe(MongoClient client, String database, String collection) {
        CollectionWatcher watcher = new CollectionWatcher(database, collection);
        watcher.open(client, snapshot);
        watchers.add(watcher);
    }

    @Override
    public void close() {
        if (!connected && watchers.isEmpty()) {
            return;
        }
        connected = false;
        if (worker != null && !worker.isInterrupted()) {
            worker.interrupt();
        }
        if (worker != null) {
            try {
                worker.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            worker = null;
        }
        watchers.forEach(CollectionWatcher::close);
        watchers.clear();
        forceFlushEvent();
    }

    @Override
    public Map<String, String> captureSnapshot() {
        if (CollectionUtils.isEmpty(filterTable)) {
            return Collections.emptyMap();
        }
        MongoConnectorInstance instance = getConnectorInstance();
        String databaseName = resolveDatabaseName();
        if (useDatabaseStream()) {
            try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor =
                         instance.getConnection().getDatabase(databaseName).watch().cursor()) {
                BsonDocument token = cursor.getResumeToken();
                if (token == null) {
                    throw new MongoDBException("无法获取 MongoDB 库级位点，已停止全量初始化");
                }
                snapshot.put(DATABASE_TOKEN, token.toJson());
                forceFlushEvent();
                return Collections.singletonMap(DATABASE_TOKEN, token.toJson());
            }
        }
        Map<String, String> captured = new HashMap<>();
        for (String collectionName : filterTable) {
            try {
                String resumeToken = openResumeToken(instance.getConnection(), databaseName, collectionName);
                if (StringUtil.isNotBlank(resumeToken)) {
                    String key = resumeKey(collectionName);
                    captured.put(key, resumeToken);
                    snapshot.put(key, resumeToken);
                }
            } catch (Exception e) {
                logger.error("捕获 MongoDB 集合 {} resume token 失败: {}", collectionName, e.getMessage(), e);
            }
        }
        if (!captured.isEmpty()) {
            forceFlushEvent();
        }
        return captured;
    }

    @Override
    public synchronized void refreshEvent(ChangedOffset offset) {
        if (offset == null || StringUtil.isBlank(offset.getNextFileName()) || offset.getPosition() == null) {
            return;
        }
        String token = String.valueOf(offset.getPosition());
        if (databaseStream) {
            String committed = checkpoint.acknowledge(token, offset.getSeq() > 0);
            if (committed != null) {
                snapshot.put(DATABASE_TOKEN, committed);
            }
        } else {
            snapshot.put(resumeKey(offset.getNextFileName()), token);
        }
    }

    // 只在没有未确认事件时记录空批次的后置位点，避免空闲集合长期停留在过期位点。
    private synchronized void recordIdleToken(BsonDocument token) {
        if (token != null && checkpoint.empty()) {
            snapshot.put(DATABASE_TOKEN, token.toJson());
        }
    }

    private String openResumeToken(MongoClient client, String databaseName, String collectionName) {
        MongoCollection<Document> collection = client.getDatabase(databaseName).getCollection(collectionName);
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = collection.watch().cursor()) {
            BsonDocument resumeToken = cursor.getResumeToken();
            return resumeToken == null ? null : resumeToken.toJson();
        } catch (MongoCommandException e) {
            throw new MongoDBException("Change Stream 需要 MongoDB 副本集或分片集群: " + e.getMessage(), e);
        }
    }

    private String resolveDatabaseName() {
        if (StringUtil.isNotBlank(database)) {
            return database.trim();
        }
        if (connectorConfig instanceof MongoDBConfig) {
            return ((MongoDBConfig) connectorConfig).getDatabase();
        }
        throw new MongoDBException("MongoDB 数据库名不能为空");
    }

    private String resumeKey(String collectionName) {
        return MongoDBConstant.RESUME_TOKEN_PREFIX + collectionName;
    }

    private void trySendEvent(ChangedEvent event) {
        while (connected) {
            try {
                changeEvent(event);
                break;
            } catch (QueueOverflowException e) {
                try {
                    TimeUnit.MILLISECONDS.sleep(1);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void processChange(CollectionWatcher watcher, ChangeStreamDocument<Document> change) {
        String operation = mapOperation(change.getOperationType().getValue());
        if (operation == null) {
            return;
        }
        String collection = watcher.collectionName;
        if (databaseStream) {
            if (change.getNamespace() == null || !filterTable.contains(change.getNamespace().getCollectionName())) {
                return;
            }
            collection = change.getNamespace().getCollectionName();
            if (!enabled(operation)) {
                return;
            }
        }
        Table table = findSourceTable(collection);
        if (table == null) {
            return;
        }
        Document document = change.getFullDocument();
        if (document == null && change.getDocumentKey() != null) {
            document = Document.parse(change.getDocumentKey().toJson());
        }
        if (document == null) {
            return;
        }
        Map<String, Object> rowMap = MongoUtil.toMap(document);
        List<Object> rowData = mapToRowList(table.getColumn(), rowMap);
        BsonDocument resumeToken = change.getResumeToken();
        String resumeTokenJson = resumeToken.toJson();
        if (databaseStream) {
            checkpoint.register(resumeTokenJson, collection);
        } else if (StringUtil.isNotBlank(resumeTokenJson)) {
            snapshot.put(resumeKey(collection), resumeTokenJson);
        }
        trySendEvent(new RowChangedEvent(table.getName(), operation, rowData, collection, resumeTokenJson));
    }

    private boolean enabled(String operation) {
        switch (operation) {
            case ConnectorConstant.OPERTION_INSERT:
                return listenerConfig.isEnableInsert();
            case ConnectorConstant.OPERTION_UPDATE:
                return listenerConfig.isEnableUpdate();
            default:
                return listenerConfig.isEnableDelete();
        }
    }

    private List<Object> mapToRowList(List<Field> columns, Map<String, Object> rowMap) {
        if (CollectionUtils.isEmpty(columns) || rowMap == null) {
            return new ArrayList<>();
        }
        return columns.stream().map(field -> rowMap.get(field.getName())).collect(Collectors.toList());
    }

    private String mapOperation(String operationType) {
        if (StringUtil.isBlank(operationType)) {
            return null;
        }
        switch (operationType) {
            case "insert":
                return ConnectorConstant.OPERTION_INSERT;
            case "update":
            case "replace":
                return ConnectorConstant.OPERTION_UPDATE;
            case "delete":
                return ConnectorConstant.OPERTION_DELETE;
            default:
                return null;
        }
    }

    final class Worker extends Thread {

        @Override
        public void run() {
            while (!isInterrupted() && connected) {
                try {
                    boolean processed = false;
                    for (CollectionWatcher watcher : watchers) {
                        if (pollChange(watcher)) {
                            processed = true;
                        }
                    }
                    if (!processed) {
                        sleepInMills(10L);
                    }
                } catch (Exception e) {
                    if (isInterrupted() || !connected) {
                        break;
                    }
                    logger.error(e.getMessage(), e);
                    errorEvent(e);
                    sleepInMills(1000L);
                }
            }
            logger.info("MongoDB Change Stream Worker 线程已退出");
        }

        private boolean pollChange(CollectionWatcher watcher) {
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = watcher.cursor;
            if (cursor == null || (databaseStream && checkpoint.full())) {
                return false;
            }
            ChangeStreamDocument<Document> change = cursor.tryNext();
            if (change == null) {
                if (databaseStream) {
                    recordIdleToken(cursor.getResumeToken());
                }
                return false;
            }
            processChange(watcher, change);
            return true;
        }
    }

    static final class CollectionWatcher {

        private final String databaseName;
        private final String collectionName;
        private MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;

        CollectionWatcher(String databaseName, String collectionName) {
            this.databaseName = databaseName;
            this.collectionName = collectionName;
        }

        void open(MongoClient client, Map<String, String> snapshot) {
            try {
                MongoDatabase database = client.getDatabase(databaseName);
                ChangeStreamIterable<Document> iterable = collectionName == null
                        ? database.watch() : database.getCollection(collectionName).watch();
                iterable = iterable.fullDocument(FullDocument.UPDATE_LOOKUP).batchSize(100);
                String resumeToken = snapshot.get(collectionName == null ? DATABASE_TOKEN
                        : MongoDBConstant.RESUME_TOKEN_PREFIX + collectionName);
                if (StringUtil.isNotBlank(resumeToken)) {
                    iterable = iterable.resumeAfter(BsonDocument.parse(resumeToken));
                }
                cursor = iterable.cursor();
            } catch (MongoCommandException e) {
                if (collectionName == null && e.getErrorCode() == 13) {
                    throw new MongoDBException("MongoDB 库级 Change Stream 需要目标监听库的读取和 changeStream 权限：" + databaseName, e);
                }
                throw new MongoDBException("Change Stream 需要 MongoDB 副本集或分片集群: " + e.getMessage(), e);
            }
        }

        void close() {
            if (cursor != null) {
                cursor.close();
                cursor = null;
            }
        }
    }
}
