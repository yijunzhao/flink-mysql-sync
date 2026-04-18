package com.example.flink.sink;

import com.example.flink.config.SinkConfig;
import com.example.flink.config.TableMapping;
import com.example.flink.dlq.DeadLetterQueue;
import com.example.flink.model.DataChangeEvent;
import com.example.flink.router.TableRouter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 多表 JDBC Sink
 * 支持表路由和批量写入
 */
public class MultiTableJdbcSink extends AbstractJdbcSink<DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(MultiTableJdbcSink.class);
    private static final long serialVersionUID = 1L;

    private final List<TableMapping> tableMappings;
    private final String defaultPrimaryKey;
    private final boolean enableDlq;

    private transient TableRouter tableRouter;
    private transient DeadLetterQueue deadLetterQueue;

    // 按表名分组的批次
    private transient Map<String, List<DataChangeEvent>> batchMap;
    private transient Map<String, Long> lastFlushTimeMap;

    // Metrics
    private transient Counter recordsRouted;

    public MultiTableJdbcSink(SinkConfig sinkConfig, List<TableMapping> tableMappings,
                               String defaultPrimaryKey) {
        this(sinkConfig, tableMappings, defaultPrimaryKey, true, false);
    }

    public MultiTableJdbcSink(SinkConfig sinkConfig, List<TableMapping> tableMappings,
                               String defaultPrimaryKey, boolean adaptiveBatchEnabled,
                               boolean enableDlq) {
        super(sinkConfig, adaptiveBatchEnabled);
        this.tableMappings = tableMappings;
        this.defaultPrimaryKey = defaultPrimaryKey;
        this.enableDlq = enableDlq;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // 初始化表路由器
        this.tableRouter = new TableRouter(tableMappings);
        this.tableRouter.initialize();

        // 初始化批次
        this.batchMap = new ConcurrentHashMap<>();
        this.lastFlushTimeMap = new ConcurrentHashMap<>();

        // 初始化 DLQ
        if (enableDlq) {
            String dlqPath = System.getProperty("java.io.tmpdir") + "/flink-dlq/" + getRuntimeContext().getIndexOfThisSubtask() + ".log";
            this.deadLetterQueue = new DeadLetterQueue(dlqPath);
            LOG.info("DLQ enabled at: {}", dlqPath);
        }

        // 注册额外 Metrics
        recordsRouted = getRuntimeContext().getMetricGroup().counter("recordsRouted");

        LOG.info("MultiTableJdbcSink initialized with {} table mappings, adaptiveBatch: {}, DLQ: {}",
                tableMappings != null ? tableMappings.size() : 0, adaptiveBatchEnabled, enableDlq);
    }

    @Override
    public void invoke(DataChangeEvent event, Context context) throws Exception {
        // 路由到目标表
        String targetTable = tableRouter.route(event);

        if (targetTable == null) {
            LOG.warn("No routing rule for event: {}.{}", event.getDatabase(), event.getTable());
            recordFailure(1);
            return;
        }

        if (recordsRouted != null) {
            recordsRouted.inc();
        }

        // 添加到对应表的批次
        batchMap.computeIfAbsent(targetTable, k -> new ArrayList<>()).add(event);

        // 检查当前表是否需要刷新（只检查当前表，而不是所有表）
        long currentTime = System.currentTimeMillis();
        int currentBatchSize = getCurrentBatchSize();

        List<DataChangeEvent> currentBatch = batchMap.get(targetTable);
        long lastFlush = lastFlushTimeMap.getOrDefault(targetTable, 0L);

        if (currentBatch.size() >= currentBatchSize ||
                (currentTime - lastFlush) >= sinkConfig.getBatchIntervalMs()) {
            flushTableBatch(targetTable, currentBatch);
        }

        // 检查其他表是否超时需要刷新（时间驱动的刷新）
        // 使用 Iterator 避免 ConcurrentModificationException
        Iterator<Map.Entry<String, List<DataChangeEvent>>> iterator = batchMap.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, List<DataChangeEvent>> entry = iterator.next();
            String table = entry.getKey();
            if (table.equals(targetTable)) {
                continue;
            }

            List<DataChangeEvent> tableBatch = entry.getValue();
            if (tableBatch.isEmpty()) {
                continue;
            }

            long tableLastFlush = lastFlushTimeMap.getOrDefault(table, 0L);
            if ((currentTime - tableLastFlush) >= sinkConfig.getBatchIntervalMs()) {
                flushTableBatch(table, tableBatch);
            }
        }
    }

    /**
     * 刷新指定表的批次
     */
    private void flushTableBatch(String tableName, List<DataChangeEvent> tableBatch) throws Exception {
        if (tableBatch == null || tableBatch.isEmpty()) {
            return;
        }

        long startTime = System.currentTimeMillis();
        int batchSize = tableBatch.size();

        // 获取表映射配置
        TableMapping mapping = tableRouter.getMappingByTargetTable(tableName);
        List<String> fieldNames = mapping != null ? mapping.getIncludeFields() : new ArrayList<>();
        String primaryKey = mapping != null && mapping.getPrimaryKey() != null
                ? mapping.getPrimaryKey()
                : defaultPrimaryKey;

        Connection connection = null;
        try {
            connection = dataSource.getConnection();
            connection.setAutoCommit(false);

            // 按变更类型分组
            List<DataChangeEvent> insertBatch = new ArrayList<>();
            List<DataChangeEvent> upsertBatch = new ArrayList<>();
            List<DataChangeEvent> deleteBatch = new ArrayList<>();

            for (DataChangeEvent event : tableBatch) {
                switch (event.getChangeType()) {
                    case INSERT:
                        insertBatch.add(event);
                        break;
                    case UPDATE:
                        upsertBatch.add(event);
                        break;
                    case DELETE:
                        deleteBatch.add(event);
                        break;
                    default:
                        LOG.warn("Unknown event type: {}", event.getChangeType());
                }
            }

            // 批量执行
            if (!insertBatch.isEmpty()) {
                executeBatchInsert(connection, insertBatch, tableName, fieldNames, primaryKey);
            }
            if (!upsertBatch.isEmpty()) {
                executeBatchUpsert(connection, upsertBatch, tableName, fieldNames, primaryKey);
            }
            if (!deleteBatch.isEmpty()) {
                executeBatchDelete(connection, deleteBatch, tableName, primaryKey);
            }

            connection.commit();

            long latency = System.currentTimeMillis() - startTime;
            LOG.debug("Batch flushed for {}: {} records in {}ms", tableName, batchSize, latency);

            recordFlushMetrics(batchSize, latency);

        } catch (Exception e) {
            LOG.error("Failed to flush batch for table {}: {} records", tableName, batchSize, e);

            // 回滚事务
            if (connection != null) {
                try {
                    connection.rollback();
                    LOG.info("Transaction rolled back for table: {}", tableName);
                } catch (SQLException rollbackEx) {
                    LOG.error("Failed to rollback transaction for table: {}", tableName, rollbackEx);
                }
            }

            // 发送到 DLQ
            if (enableDlq && deadLetterQueue != null) {
                for (DataChangeEvent event : tableBatch) {
                    deadLetterQueue.send(event, e, "BATCH_FLUSH_ERROR");
                }
            }

            recordFailure(batchSize);
            throw e;
        } finally {
            // 关闭连接
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException closeEx) {
                    LOG.warn("Failed to close connection", closeEx);
                }
            }
            // 清空批次
            tableBatch.clear();
            lastFlushTimeMap.put(tableName, System.currentTimeMillis());
        }
    }

    @Override
    public void close() throws Exception {
        // 关闭前刷新所有批次
        if (batchMap != null) {
            for (Map.Entry<String, List<DataChangeEvent>> entry : batchMap.entrySet()) {
                List<DataChangeEvent> batch = entry.getValue();
                if (batch != null && !batch.isEmpty()) {
                    try {
                        flushTableBatch(entry.getKey(), batch);
                    } catch (Exception e) {
                        LOG.error("Failed to flush batch for table {} during close", entry.getKey(), e);
                    }
                }
            }
        }

        // 关闭 DLQ
        if (deadLetterQueue != null) {
            deadLetterQueue.close();
        }

        super.close();
    }
}
