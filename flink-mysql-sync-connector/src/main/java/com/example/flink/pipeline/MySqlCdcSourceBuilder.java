package com.example.flink.pipeline;

import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceBuilder;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Properties;

/**
 * MySQL CDC Source 构建器
 * 支持异常处理、重试机制和配置验证
 */
public class MySqlCdcSourceBuilder implements SourceBuilder, Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlCdcSourceBuilder.class);
    private static final long serialVersionUID = 1L;

    // 默认重试配置
    private static final int DEFAULT_MAX_RETRIES = 3;
    private static final long DEFAULT_RETRY_DELAY_MS = 5000;

    @Override
    public DataStream<DataChangeEvent> buildSource(StreamExecutionEnvironment env, SyncJobConfig config) {
        // 验证配置
        validateConfig(config);

        SourceConfig sourceConfig = config.getSourceConfig();
        LOG.info("Building MySQL CDC Source for database: {}, tables: {}",
                sourceConfig.getDatabaseList(), sourceConfig.getTableList());

        // 配置 Flink 重启策略（如果未配置）
        configureRestartStrategy(env);

        // 创建 CDC Source
        MySqlSource<String> mySqlSource = createMySqlSource(sourceConfig);

        // 构建数据流
        return env.fromSource(
                        mySqlSource,
                        WatermarkStrategy.noWatermarks(),
                        "MySQL CDC Source")
                .uid("mysql-cdc-source")
                .map(new DebeziumJsonToEventMapper())
                .name("JSON to Event Mapper")
                .uid("json-to-event-mapper");
    }

    @Override
    public String getSourceType() {
        return "mysql-cdc";
    }

    /**
     * 验证配置
     */
    private void validateConfig(SyncJobConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("SyncJobConfig cannot be null");
        }

        SourceConfig sourceConfig = config.getSourceConfig();
        if (sourceConfig == null) {
            throw new IllegalArgumentException("SourceConfig cannot be null");
        }

        // 验证必需参数
        if (isEmpty(sourceConfig.getHostname())) {
            throw new IllegalArgumentException("Source hostname is required");
        }
        if (isEmpty(sourceConfig.getUsername())) {
            throw new IllegalArgumentException("Source username is required");
        }
        if (isEmpty(sourceConfig.getPassword())) {
            throw new IllegalArgumentException("Source password is required");
        }
        if (sourceConfig.getDatabaseList() == null || sourceConfig.getDatabaseList().isEmpty()) {
            throw new IllegalArgumentException("Source database list is required");
        }
        if (sourceConfig.getTableList() == null || sourceConfig.getTableList().isEmpty()) {
            throw new IllegalArgumentException("Source table list is required");
        }

        LOG.info("Configuration validation passed");
    }

    /**
     * 检查字符串是否为空
     */
    private boolean isEmpty(String str) {
        return str == null || str.trim().isEmpty();
    }

    /**
     * 配置 Flink 重启策略
     */
    private void configureRestartStrategy(StreamExecutionEnvironment env) {
        // 如果用户没有配置重启策略，设置默认值
        if (env.getRestartStrategy() == null ||
                env.getRestartStrategy() instanceof RestartStrategies.NoRestartStrategyConfiguration) {
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                    DEFAULT_MAX_RETRIES,
                    Time.milliseconds(DEFAULT_RETRY_DELAY_MS)
            ));
            LOG.info("Configured default restart strategy: {} retries with {}ms delay",
                    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY_MS);
        }
    }

    /**
     * 创建 MySQL CDC Source
     */
    private MySqlSource<String> createMySqlSource(SourceConfig config) {
        try {
            MySqlSourceBuilder<String> builder = new MySqlSourceBuilder<>();

            builder.hostname(config.getHostname())
                    .port(config.getPort())
                    .username(config.getUsername())
                    .password(config.getPassword())
                    .databaseList(config.getDatabaseList().toArray(new String[0]))
                    .tableList(config.getTableList().toArray(new String[0]))
                    .deserializer(new JsonDebeziumDeserializationSchema());

            // Server ID 配置
            if (config.getServerId() != null) {
                builder.serverId(config.getServerId());
                LOG.debug("Server ID configured: {}", config.getServerId());
            }

            // 启动模式配置
            configureStartupMode(builder, config.getStartupMode(), null);

            // 其他 CDC 配置
            Properties jdbcProps = new Properties();
            jdbcProps.setProperty("useSSL", "false");
            jdbcProps.setProperty("serverTimezone", "Asia/Shanghai");
            jdbcProps.setProperty("connectTimeout", "30000");
            jdbcProps.setProperty("socketTimeout", "60000");
            builder.jdbcProperties(jdbcProps);

            Properties debeziumProps = new Properties();
            debeziumProps.setProperty("snapshot.mode", "initial");
            debeziumProps.setProperty("decimal.handling.mode", "string");
            debeziumProps.setProperty("time.precision.mode", "connect");
            debeziumProps.setProperty("bigint.unsigned.handling.mode", "precise");
            builder.debeziumProperties(debeziumProps);

            LOG.info("MySQL CDC Source created successfully");
            return builder.build();

        } catch (Exception e) {
            LOG.error("Failed to create MySQL CDC Source", e);
            throw new RuntimeException("Failed to create MySQL CDC Source: " + e.getMessage(), e);
        }
    }

    /**
     * 配置启动模式
     */
    private void configureStartupMode(MySqlSourceBuilder<String> builder, String startupMode, Object position) {
        if (startupMode == null) {
            startupMode = "initial";
        }

        switch (startupMode.toLowerCase()) {
            case "initial":
                builder.startupOptions(StartupOptions.initial());
                LOG.info("Startup mode: INITIAL - Read snapshot first, then read binlog");
                break;
            case "earliest":
                builder.startupOptions(StartupOptions.earliest());
                LOG.info("Startup mode: EARLIEST - Read from earliest binlog position");
                break;
            case "latest":
                builder.startupOptions(StartupOptions.latest());
                LOG.info("Startup mode: LATEST - Read from latest binlog position (no snapshot)");
                break;
            case "specific_offset":
                // 使用 timestamp 方式
                builder.startupOptions(StartupOptions.latest());
                LOG.info("Startup mode: SPECIFIC_OFFSET (fallback to LATEST)");
                break;
            default:
                builder.startupOptions(StartupOptions.initial());
                LOG.warn("Unknown startup mode: {}, fallback to INITIAL", startupMode);
        }
    }
}
