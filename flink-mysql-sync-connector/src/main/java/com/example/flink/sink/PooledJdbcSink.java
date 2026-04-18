package com.example.flink.sink;

import com.example.flink.common.Constants;
import com.example.flink.config.SinkConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * 使用连接池的 JDBC Sink
 * 支持自适应批量策略、SQL预编译缓存和真正的批量执行
 */
public class PooledJdbcSink extends AbstractJdbcSink<DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(PooledJdbcSink.class);
    private static final long serialVersionUID = 1L;

    private final List<String> fieldNames;
    private final String primaryKey;

    private transient List<DataChangeEvent> batch;
    private transient long lastFlushTime;

    public PooledJdbcSink(SinkConfig sinkConfig, List<String> fieldNames, String primaryKey) {
        this(sinkConfig, fieldNames, primaryKey, true);
    }

    public PooledJdbcSink(SinkConfig sinkConfig, List<String> fieldNames,
                          String primaryKey, boolean adaptiveBatchEnabled) {
        super(sinkConfig, adaptiveBatchEnabled);
        this.fieldNames = fieldNames;
        this.primaryKey = primaryKey;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        this.batch = new ArrayList<>();
        this.lastFlushTime = System.currentTimeMillis();

        LOG.info("PooledJdbcSink opened for table: {}, batchSize: {}, adaptive: {}",
                sinkConfig.getTableName(),
                adaptiveBatchEnabled ? "adaptive" : sinkConfig.getBatchSize(),
                adaptiveBatchEnabled);
    }

    @Override
    public void invoke(DataChangeEvent event, Context context) throws Exception {
        batch.add(event);

        long currentTime = System.currentTimeMillis();
        int currentBatchSize = getCurrentBatchSize();

        if (batch.size() >= currentBatchSize ||
                (currentTime - lastFlushTime) >= sinkConfig.getBatchIntervalMs()) {
            flushBatch();
        }
    }

    /**
     * 刷新批次
     */
    private void flushBatch() throws Exception {
        if (batch.isEmpty()) {
            return;
        }

        long startTime = System.currentTimeMillis();
        int batchSize = batch.size();

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);

            // 按操作类型分组
            List<DataChangeEvent> insertBatch = new ArrayList<>();
            List<DataChangeEvent> upsertBatch = new ArrayList<>();
            List<DataChangeEvent> deleteBatch = new ArrayList<>();

            for (DataChangeEvent event : batch) {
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
                executeBatchInsert(connection, insertBatch, sinkConfig.getTableName(), fieldNames, primaryKey);
            }
            if (!upsertBatch.isEmpty()) {
                executeBatchUpsert(connection, upsertBatch, sinkConfig.getTableName(), fieldNames, primaryKey);
            }
            if (!deleteBatch.isEmpty()) {
                executeBatchDelete(connection, deleteBatch, sinkConfig.getTableName(), primaryKey);
            }

            connection.commit();

            long latency = System.currentTimeMillis() - startTime;
            LOG.debug("Batch flushed: {} records in {}ms (insert={}, upsert={}, delete={})",
                    batchSize, latency, insertBatch.size(), upsertBatch.size(), deleteBatch.size());

            recordFlushMetrics(batchSize, latency);

        } catch (Exception e) {
            LOG.error("Failed to flush batch of {} records", batchSize, e);
            recordFailure(batchSize);
            throw e;
        } finally {
            batch.clear();
            lastFlushTime = System.currentTimeMillis();
        }
    }

    @Override
    public void close() throws Exception {
        // 关闭前刷新剩余数据
        if (batch != null && !batch.isEmpty()) {
            LOG.info("Flushing remaining {} records before close", batch.size());
            try {
                flushBatch();
            } catch (Exception e) {
                LOG.error("Failed to flush remaining batch during close", e);
            }
        }

        super.close();
    }
}
