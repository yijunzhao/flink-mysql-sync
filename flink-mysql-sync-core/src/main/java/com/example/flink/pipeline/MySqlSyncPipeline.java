package com.example.flink.pipeline;

import com.example.flink.common.Constants;
import com.example.flink.config.SinkConfig;
import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import com.example.flink.metrics.LatencyMetrics;
import com.example.flink.model.DataChangeEvent;
import com.example.flink.transform.DataConditionFilter;
import com.example.flink.transform.FieldFilterFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * MySQL 同步 Pipeline 实现
 */
public class MySqlSyncPipeline implements JobPipeline {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlSyncPipeline.class);

    private final SourceBuilder sourceBuilder;
    private final SinkBuilder sinkBuilder;

    public MySqlSyncPipeline(SourceBuilder sourceBuilder, SinkBuilder sinkBuilder) {
        this.sourceBuilder = sourceBuilder;
        this.sinkBuilder = sinkBuilder;
    }

    @Override
    public DataStream<DataChangeEvent> build(StreamExecutionEnvironment env, SyncJobConfig config) {
        LOG.info("Building MySQL Sync Pipeline: {}", getName());

        // 1. 配置执行环境
        configureEnvironment(env, config);

        // 2. 构建 Source
        DataStream<DataChangeEvent> stream = sourceBuilder.buildSource(env, config);

        // 3. 应用转换
        stream = applyTransformations(stream, config);

        // 4. 添加延迟监控
        stream = addLatencyMonitoring(stream);

        // 5. 构建 Sink
        sinkBuilder.buildSink(stream, config);

        LOG.info("MySQL Sync Pipeline built successfully");
        return stream;
    }

    @Override
    public String getName() {
        return "MySQL-CDC-Sync-Pipeline";
    }

    @Override
    public String getDescription() {
        return "MySQL CDC to MySQL synchronization pipeline with field filtering and metrics";
    }

    /**
     * 配置执行环境
     */
    private void configureEnvironment(StreamExecutionEnvironment env, SyncJobConfig config) {
        // 设置并行度
        env.setParallelism(config.getJobParallelism());

        // 配置 Checkpoint
        long checkpointInterval = config.getCheckpointInterval() != null 
                ? config.getCheckpointInterval() 
                : Constants.DEFAULT_CHECKPOINT_INTERVAL_MS;
        
        env.enableCheckpointing(checkpointInterval);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setCheckpointTimeout(
                config.getCheckpointTimeout() != null 
                        ? config.getCheckpointTimeout() 
                        : Constants.DEFAULT_CHECKPOINT_TIMEOUT_MS);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 配置状态后端
        try {
            env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
            env.getCheckpointConfig().setCheckpointStorage(
                    new FileSystemCheckpointStorage("file:///tmp/flink-checkpoints"));
        } catch (Exception e) {
            LOG.warn("Failed to configure RocksDB state backend, using default", e);
        }

        // 配置重启策略
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, Time.of(10, TimeUnit.SECONDS)));

        LOG.info("Execution environment configured with parallelism: {}", config.getJobParallelism());
    }

    /**
     * 应用转换操作
     */
    private DataStream<DataChangeEvent> applyTransformations(
            DataStream<DataChangeEvent> stream, SyncJobConfig config) {

        // 1. 字段过滤和映射
        stream = stream
                .map(new FieldFilterFunction(
                        config.getIncludeFields(),
                        config.getExcludeFields(),
                        config.getFieldMapping()
                ))
                .name("Field Filter")
                .uid("field-filter");

        // 2. 数据行级条件过滤
        if (config.getFilterConditions() != null && !config.getFilterConditions().isEmpty()) {
            Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
            // 解析过滤条件
            config.getFilterConditions().forEach((field, expression) -> {
                conditions.put(field, parseCondition(expression));
            });

            if (!conditions.isEmpty()) {
                stream = stream
                        .filter(new DataConditionFilter(conditions))
                        .name("Data Condition Filter")
                        .uid("condition-filter");
            }
        }

        return stream;
    }

    /**
     * 添加延迟监控
     */
    private DataStream<DataChangeEvent> addLatencyMonitoring(DataStream<DataChangeEvent> stream) {
        return stream
                .map(new LatencyMetrics.LatencyMeasureFunction<>(
                        event -> event.getTsMs() != null ? event.getTsMs() : System.currentTimeMillis()
                ))
                .name("Latency Monitor")
                .uid("latency-monitor");
    }

    /**
     * 解析过滤条件表达式
     * 格式: "operator:value" 例如 "equals:active"
     */
    private DataConditionFilter.FilterCondition parseCondition(String expression) {
        if (expression == null || expression.isEmpty()) {
            return null;
        }

        String[] parts = expression.split(":", 2);
        String operator = parts[0].toUpperCase();
        String value = parts.length > 1 ? parts[1] : null;

        try {
            DataConditionFilter.FilterOperator op = DataConditionFilter.FilterOperator.valueOf(operator);
            return new DataConditionFilter.FilterCondition(op, value);
        } catch (IllegalArgumentException e) {
            LOG.warn("Unknown filter operator: {}", operator);
            return null;
        }
    }
}
