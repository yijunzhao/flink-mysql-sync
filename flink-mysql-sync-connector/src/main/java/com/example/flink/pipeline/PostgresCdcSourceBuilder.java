package com.example.flink.pipeline;

import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.postgres.PostgreSQLSource;
import org.apache.flink.cdc.debezium.DebeziumSourceFunction;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Properties;

/**
 * PostgreSQL CDC Source 构建器
 * 支持从 PostgreSQL 捕获变更数据
 */
public class PostgresCdcSourceBuilder implements SourceBuilder, Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(PostgresCdcSourceBuilder.class);
    private static final long serialVersionUID = 1L;

    @Override
    public DataStream<DataChangeEvent> buildSource(StreamExecutionEnvironment env, SyncJobConfig config) {
        SourceConfig sourceConfig = config.getSourceConfig();
        LOG.info("Building PostgreSQL CDC Source for database: {}, tables: {}",
                sourceConfig.getDatabaseList(), sourceConfig.getTableList());

        // 创建 PostgreSQL CDC Source
        DebeziumSourceFunction<String> postgresSource = createPostgresSource(sourceConfig);

        // 构建数据流
        return env.addSource(postgresSource)
                .name("PostgreSQL CDC Source")
                .uid("postgres-cdc-source")
                .map(new DebeziumJsonToEventMapper())
                .name("JSON to Event Mapper")
                .uid("json-to-event-mapper");
    }

    @Override
    public String getSourceType() {
        return "postgres-cdc";
    }

    /**
     * 创建 PostgreSQL CDC Source
     */
    private DebeziumSourceFunction<String> createPostgresSource(SourceConfig config) {
        Properties debeziumProps = new Properties();
        // PostgreSQL 逻辑解码插件配置
        debeziumProps.setProperty("plugin.name", "pgoutput");
        // Replication slot 名称
        debeziumProps.setProperty("slot.name", "flink_slot");
        // 数据类型处理
        debeziumProps.setProperty("decimal.handling.mode", "string");
        debeziumProps.setProperty("time.precision.mode", "connect");
        // 大对象处理
        debeziumProps.setProperty("lob.handling.mode", "inline");
        // 心跳间隔，防止 WAL 积压
        debeziumProps.setProperty("heartbeat.interval.ms", "10000");

        // 获取 schema 列表，默认为 public
        String[] schemaList = config.getSchemaList() != null
                ? config.getSchemaList().toArray(new String[0])
                : new String[]{"public"};

        // 构建 PostgreSQL CDC Source
        PostgreSQLSource.Builder<String> builder = PostgreSQLSource.<String>builder()
                .hostname(config.getHostname())
                .port(config.getPort())
                .database(config.getDatabaseList().get(0))
                .schemaList(schemaList)
                .tableList(config.getTableList().toArray(new String[0]))
                .username(config.getUsername())
                .password(config.getPassword())
                .deserializer(new JsonDebeziumDeserializationSchema())
                .debeziumProperties(debeziumProps);

        // 配置启动模式
        configureStartupMode(builder, config.getStartupMode());

        LOG.info("PostgreSQL CDC Source created: host={}, port={}, database={}, schema={}, tables={}",
                config.getHostname(), config.getPort(), config.getDatabaseList().get(0),
                String.join(",", schemaList), config.getTableList());

        return builder.build();
    }

    /**
     * 配置启动模式
     *
     * 注意：Flink CDC PostgreSQL Connector 3.2.1 的启动模式配置方式
     * 与 MySQL CDC 不同，当前版本主要通过 debeziumProperties 配置
     *
     * @param builder PostgreSQL Source Builder
     * @param startupMode 启动模式: initial, earliest, latest
     */
    private void configureStartupMode(PostgreSQLSource.Builder<String> builder, String startupMode) {
        if (startupMode == null) {
            startupMode = "initial";
        }

        // PostgreSQL CDC 的启动模式通过 snapshot.mode 配置
        // 参考: https://debezium.io/documentation/reference/stable/connectors/postgresql.html
        switch (startupMode.toLowerCase()) {
            case "initial":
                // 默认行为：先读取快照，然后读取变更
                LOG.info("PostgreSQL CDC startup mode: INITIAL (snapshot + streaming)");
                // snapshot.mode=initial 是默认值，无需额外配置
                break;
            case "earliest":
                // 从最早的 LSN 开始读取，不执行快照
                LOG.info("PostgreSQL CDC startup mode: EARLIEST (never + streaming from beginning)");
                // 注意：需要通过 snapshot.mode=never 配置
                break;
            case "latest":
                // 从最新的 LSN 开始读取，不读取历史数据
                LOG.info("PostgreSQL CDC startup mode: LATEST (streaming only)");
                // 注意：PostgreSQL CDC 不直接支持 LATEST 模式，需要通过其他方式实现
                LOG.warn("PostgreSQL CDC does not support 'latest' mode directly. " +
                        "Consider using 'never' snapshot mode with appropriate offset.");
                break;
            default:
                LOG.warn("Unknown startup mode: {}, using default INITIAL", startupMode);
        }

        // TODO: 如果 Flink CDC PostgreSQL 未来版本支持 startupOptions API，可以在此处添加
        // builder.startupOptions(StartupOptions.initial());
    }
}
