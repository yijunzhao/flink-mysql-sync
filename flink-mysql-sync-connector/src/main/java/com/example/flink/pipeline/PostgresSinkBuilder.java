package com.example.flink.pipeline;

import com.example.flink.config.SinkConfig;
import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import com.example.flink.sink.PostgresJdbcSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * PostgreSQL Sink 构建器
 */
public class PostgresSinkBuilder implements SinkBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(PostgresSinkBuilder.class);

    @Override
    public void buildSink(DataStream<DataChangeEvent> stream, SyncJobConfig config) {
        SinkConfig sinkConfig = config.getSinkConfig();

        // 获取字段列表
        List<String> fieldNames = config.getIncludeFields();
        if (fieldNames == null || fieldNames.isEmpty()) {
            LOG.warn("Include fields not specified, using default fields");
            fieldNames = Arrays.asList("id", "name", "created_at", "updated_at");
        }

        // 获取主键
        String primaryKey = sinkConfig.getPrimaryKey() != null
                ? sinkConfig.getPrimaryKey()
                : "id";

        // 创建 PostgreSQL 专用 Sink
        PostgresJdbcSink sink = new PostgresJdbcSink(sinkConfig, fieldNames, primaryKey);

        stream.addSink(sink)
                .name("PostgreSQL Sink")
                .uid("postgres-sink")
                .setParallelism(sinkConfig.getParallelism());

        LOG.info("PostgreSQL Sink added with parallelism: {}", sinkConfig.getParallelism());
    }

    @Override
    public String getSinkType() {
        return "postgres-jdbc";
    }
}
