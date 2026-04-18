package com.example.flink.sink;

import com.example.flink.config.SinkConfig;
import com.example.flink.model.DataChangeEvent;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JDBC Sink 抽象基类
 * 封装连接池管理、SQL 缓存、批量执行和指标收集的公共逻辑
 *
 * @param <T> 输入数据类型
 */
public abstract class AbstractJdbcSink<T> extends RichSinkFunction<T> {
    private static final Logger LOG = LoggerFactory.getLogger(AbstractJdbcSink.class);
    private static final long serialVersionUID = 1L;

    // 连接池配置常量
    protected static final int MINIMUM_IDLE = 2;
    protected static final long IDLE_TIMEOUT_MS = 300000;
    protected static final long CONNECTION_TIMEOUT_MS = 20000;
    protected static final long MAX_LIFETIME_MS = 1200000;
    protected static final String PREP_STMT_CACHE_SIZE = "250";
    protected static final String PREP_STMT_CACHE_SQL_LIMIT = "2048";

    protected final SinkConfig sinkConfig;
    protected final boolean adaptiveBatchEnabled;

    protected transient HikariDataSource dataSource;
    protected transient AdaptiveBatchStrategy batchStrategy;

    // SQL 缓存 - 按表名和变更类型缓存
    protected transient Map<String, String> sqlCache;
    protected transient Map<String, List<String>> fieldListCache;

    // Metrics
    protected transient Counter recordsWritten;
    protected transient Counter recordsFailed;
    protected transient Counter batchesFlushed;
    protected transient Histogram batchSizeHistogram;
    protected Histogram flushLatencyHistogram;

    protected AbstractJdbcSink(SinkConfig sinkConfig, boolean adaptiveBatchEnabled) {
        this.sinkConfig = sinkConfig;
        this.adaptiveBatchEnabled = adaptiveBatchEnabled;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        this.dataSource = createDataSource();
        this.sqlCache = new ConcurrentHashMap<>();
        this.fieldListCache = new ConcurrentHashMap<>();

        if (adaptiveBatchEnabled) {
            int initialBatchSize = sinkConfig.getBatchSize() != null ? sinkConfig.getBatchSize() : 100;
            this.batchStrategy = new AdaptiveBatchStrategy(
                    10, // min batch size
                    1000, // max batch size
                    initialBatchSize,
                    100, // low latency threshold
                    500  // high latency threshold
            );
        }

        registerMetrics();

        LOG.info("{} opened successfully", getClass().getSimpleName());
    }

    /**
     * 创建连接池
     */
    protected HikariDataSource createDataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(sinkConfig.getUrl());
        config.setUsername(sinkConfig.getUsername());
        config.setPassword(sinkConfig.getPassword());
        config.setMaximumPoolSize(sinkConfig.getPoolMaxSize());
        config.setMinimumIdle(MINIMUM_IDLE);
        config.setIdleTimeout(IDLE_TIMEOUT_MS);
        config.setConnectionTimeout(CONNECTION_TIMEOUT_MS);
        config.setMaxLifetime(MAX_LIFETIME_MS);

        // 启用预处理语句缓存
        config.addDataSourceProperty("cachePrepStmts", "true");
        config.addDataSourceProperty("prepStmtCacheSize", PREP_STMT_CACHE_SIZE);
        config.addDataSourceProperty("prepStmtCacheSqlLimit", PREP_STMT_CACHE_SQL_LIMIT);
        config.addDataSourceProperty("useServerPrepStmts", "true");
        config.addDataSourceProperty("useLocalSessionState", "true");
        config.addDataSourceProperty("rewriteBatchedStatements", "true");
        config.addDataSourceProperty("cacheResultSetMetadata", "true");
        config.addDataSourceProperty("cacheServerConfiguration", "true");
        config.addDataSourceProperty("elideSetAutoCommits", "true");
        config.addDataSourceProperty("maintainTimeStats", "false");

        return new HikariDataSource(config);
    }

    /**
     * 注册 Flink Metrics
     */
    protected void registerMetrics() {
        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();

        recordsWritten = metricGroup.counter("recordsWritten");
        recordsFailed = metricGroup.counter("recordsFailed");
        batchesFlushed = metricGroup.counter("batchesFlushed");

        try {
            batchSizeHistogram = metricGroup.histogram("batchSize", new SimpleHistogram());
            flushLatencyHistogram = metricGroup.histogram("flushLatencyMs", new SimpleHistogram());
        } catch (Exception e) {
            LOG.warn("Failed to register histogram metrics", e);
        }

        LOG.debug("Metrics registered for {}", getClass().getSimpleName());
    }

    /**
     * 获取当前批次大小（支持自适应）
     */
    protected int getCurrentBatchSize() {
        if (adaptiveBatchEnabled && batchStrategy != null) {
            return batchStrategy.getCurrentBatchSize();
        }
        return sinkConfig.getBatchSize();
    }

    /**
     * 记录刷新指标
     */
    protected void recordFlushMetrics(int batchSize, long latencyMs) {
        if (recordsWritten != null) {
            recordsWritten.inc(batchSize);
        }
        if (batchesFlushed != null) {
            batchesFlushed.inc();
        }
        if (batchSizeHistogram != null) {
            batchSizeHistogram.update(batchSize);
        }
        if (flushLatencyHistogram != null) {
            flushLatencyHistogram.update(latencyMs);
        }
        if (adaptiveBatchEnabled && batchStrategy != null) {
            batchStrategy.recordFlush(latencyMs, batchSize);
        }
    }

    /**
     * 记录失败指标
     */
    protected void recordFailure(int count) {
        if (recordsFailed != null) {
            recordsFailed.inc(count);
        }
    }

    /**
     * 批量执行 INSERT
     */
    protected void executeBatchInsert(Connection connection, List<DataChangeEvent> events,
                                       String tableName, List<String> fieldNames,
                                       String primaryKey) throws SQLException {
        if (events.isEmpty()) {
            return;
        }

        DataChangeEvent firstEvent = events.get(0);
        Map<String, Object> firstData = firstEvent.getAfter();
        if (firstData == null || firstData.isEmpty()) {
            return;
        }

        List<String> currentFieldList = buildFieldList(firstData, fieldNames);
        if (currentFieldList.isEmpty()) {
            return;
        }

        String cacheKey = buildCacheKey(tableName, "INSERT", currentFieldList, null);
        String sql = sqlCache.get(cacheKey);
        List<String> cachedFieldList = fieldListCache.get(cacheKey);

        if (sql == null || cachedFieldList == null || !cachedFieldList.equals(currentFieldList)) {
            sql = buildInsertSql(tableName, currentFieldList);
            sqlCache.put(cacheKey, sql);
            fieldListCache.put(cacheKey, currentFieldList);
            LOG.debug("Cached INSERT SQL for table {}: {}", tableName, sql);
        }

        final List<String> fieldList = cachedFieldList != null ? cachedFieldList : currentFieldList;

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            for (DataChangeEvent event : events) {
                Map<String, Object> data = event.getAfter();
                if (data == null) continue;

                for (int i = 0; i < fieldList.size(); i++) {
                    stmt.setObject(i + 1, data.get(fieldList.get(i)));
                }
                stmt.addBatch();
            }
            stmt.executeBatch();
        }
    }

    /**
     * 批量执行 UPSERT
     */
    protected void executeBatchUpsert(Connection connection, List<DataChangeEvent> events,
                                       String tableName, List<String> fieldNames,
                                       String primaryKey) throws SQLException {
        if (events.isEmpty()) {
            return;
        }

        DataChangeEvent firstEvent = events.get(0);
        Map<String, Object> firstData = firstEvent.getAfter();
        if (firstData == null || firstData.isEmpty()) {
            return;
        }

        List<String> currentFieldList = buildFieldList(firstData, fieldNames);
        if (currentFieldList.isEmpty()) {
            return;
        }

        String cacheKey = buildCacheKey(tableName, "UPSERT", currentFieldList, primaryKey);
        String sql = sqlCache.get(cacheKey);
        List<String> cachedFieldList = fieldListCache.get(cacheKey);

        if (sql == null || cachedFieldList == null || !cachedFieldList.equals(currentFieldList)) {
            sql = buildUpsertSql(tableName, currentFieldList, primaryKey);
            sqlCache.put(cacheKey, sql);
            fieldListCache.put(cacheKey, currentFieldList);
            LOG.debug("Cached UPSERT SQL for table {}: {}", tableName, sql);
        }

        final List<String> fieldList = cachedFieldList != null ? cachedFieldList : currentFieldList;

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            for (DataChangeEvent event : events) {
                Map<String, Object> data = event.getAfter();
                if (data == null) continue;

                for (int i = 0; i < fieldList.size(); i++) {
                    stmt.setObject(i + 1, data.get(fieldList.get(i)));
                }
                stmt.addBatch();
            }
            stmt.executeBatch();
        }
    }

    /**
     * 批量执行 DELETE
     */
    protected void executeBatchDelete(Connection connection, List<DataChangeEvent> events,
                                       String tableName, String primaryKey) throws SQLException {
        if (events.isEmpty() || primaryKey == null) {
            return;
        }

        String cacheKey = tableName + ":DELETE:" + primaryKey;
        String sql = sqlCache.get(cacheKey);

        if (sql == null) {
            sql = "DELETE FROM " + tableName + " WHERE " + primaryKey + " = ?";
            sqlCache.put(cacheKey, sql);
            LOG.debug("Cached DELETE SQL for table {}: {}", tableName, sql);
        }

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            for (DataChangeEvent event : events) {
                Map<String, Object> data = event.getBefore();
                if (data == null || !data.containsKey(primaryKey)) {
                    LOG.warn("Cannot delete without primary key, event: {}", event);
                    continue;
                }
                stmt.setObject(1, data.get(primaryKey));
                stmt.addBatch();
            }
            stmt.executeBatch();
        }
    }

    /**
     * 构建字段列表
     */
    protected List<String> buildFieldList(Map<String, Object> data, List<String> fieldNames) {
        List<String> result = new ArrayList<>();
        for (String fieldName : fieldNames) {
            if (data.containsKey(fieldName)) {
                result.add(fieldName);
            }
        }
        return result;
    }

    /**
     * 构建缓存键
     */
    protected String buildCacheKey(String tableName, String operation,
                                    List<String> fieldList, String primaryKey) {
        String fieldSignature = String.join(",", fieldList);
        if (primaryKey != null) {
            return tableName + ":" + operation + ":" + fieldSignature.hashCode() + ":" + primaryKey;
        }
        return tableName + ":" + operation + ":" + fieldSignature.hashCode();
    }

    /**
     * 构建 INSERT SQL
     */
    protected String buildInsertSql(String tableName, List<String> fieldList) {
        StringBuilder sqlBuilder = new StringBuilder("INSERT INTO ")
                .append(tableName)
                .append(" (");
        StringBuilder valuesBuilder = new StringBuilder("VALUES (");

        for (int i = 0; i < fieldList.size(); i++) {
            if (i > 0) {
                sqlBuilder.append(", ");
                valuesBuilder.append(", ");
            }
            sqlBuilder.append(fieldList.get(i));
            valuesBuilder.append("?");
        }

        sqlBuilder.append(") ").append(valuesBuilder).append(")");
        return sqlBuilder.toString();
    }

    /**
     * 构建 UPSERT SQL (MySQL ON DUPLICATE KEY UPDATE)
     */
    protected String buildUpsertSql(String tableName, List<String> fieldList, String primaryKey) {
        StringBuilder sqlBuilder = new StringBuilder("INSERT INTO ")
                .append(tableName)
                .append(" (");
        StringBuilder valuesBuilder = new StringBuilder("VALUES (");
        StringBuilder updateBuilder = new StringBuilder(" ON DUPLICATE KEY UPDATE ");

        for (int i = 0; i < fieldList.size(); i++) {
            String fieldName = fieldList.get(i);
            if (i > 0) {
                sqlBuilder.append(", ");
                valuesBuilder.append(", ");
            }
            sqlBuilder.append(fieldName);
            valuesBuilder.append("?");
        }

        boolean first = true;
        for (String fieldName : fieldList) {
            if (!fieldName.equals(primaryKey)) {
                if (!first) {
                    updateBuilder.append(", ");
                }
                updateBuilder.append(fieldName).append(" = VALUES(").append(fieldName).append(")");
                first = false;
            }
        }

        sqlBuilder.append(") ").append(valuesBuilder).append(")").append(updateBuilder);
        return sqlBuilder.toString();
    }

    @Override
    public void close() throws Exception {
        LOG.info("Closing {}...", getClass().getSimpleName());

        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
            LOG.info("DataSource closed");
        }

        super.close();
    }
}
