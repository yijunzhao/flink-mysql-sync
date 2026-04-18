package com.example.flink.source;

import com.example.flink.common.Constants;
import com.example.flink.config.SourceConfig;
import com.example.flink.model.DataChangeEvent;
import com.example.flink.model.SourcePosition;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceBuilder;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * MySQL CDC Source 构建器
 */
public class MySqlCdcSourceBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlCdcSourceBuilder.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * 构建 MySQL CDC Source 数据流
     */
    public static DataStream<DataChangeEvent> buildSource(
            StreamExecutionEnvironment env,
            SourceConfig config) {

        MySqlSourceBuilder<String> builder = new MySqlSourceBuilder<>();

        // 基本配置
        builder.hostname(config.getHostname())
                .port(config.getPort())
                .databaseList(config.getDatabaseList().toArray(new String[0]))
                .tableList(config.getTableList().toArray(new String[0]))
                .username(config.getUsername())
                .password(config.getPassword());

        // Server ID 配置 - 使用 serverId 方法
        if (config.getServerId() != null) {
            builder.serverId(config.getServerId());
        }

        // 启动模式配置
        configureStartupMode(builder, config.getStartupMode(), null);

        MySqlSource<String> mySqlSource = builder.build();

        return env.fromSource(mySqlSource, org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(), "MySQL CDC Source")
                .process(new DebeziumJsonParser());
    }

    /**
     * 配置启动模式
     */
    private static void configureStartupMode(MySqlSourceBuilder<String> builder, String startupMode, SourcePosition position) {
        if (startupMode == null) {
            startupMode = Constants.STARTUP_MODE_INITIAL;
        }

        switch (startupMode.toLowerCase()) {
            case Constants.STARTUP_MODE_INITIAL:
                builder.startupOptions(StartupOptions.initial());
                LOG.info("Startup mode: INITIAL");
                break;
            case Constants.STARTUP_MODE_EARLIEST:
                builder.startupOptions(StartupOptions.earliest());
                LOG.info("Startup mode: EARLIEST");
                break;
            case Constants.STARTUP_MODE_LATEST:
                builder.startupOptions(StartupOptions.latest());
                LOG.info("Startup mode: LATEST");
                break;
            case Constants.STARTUP_MODE_SPECIFIC_OFFSET:
                // 使用 timestamp 方式替代特定 binlog 位置
                if (position != null && position.getTsMs() != null) {
                    builder.startupOptions(StartupOptions.timestamp(position.getTsMs()));
                    LOG.info("Startup mode: TIMESTAMP - {}", position.getTsMs());
                } else {
                    builder.startupOptions(StartupOptions.initial());
                    LOG.warn("No timestamp specified for SPECIFIC_OFFSET mode, fallback to INITIAL");
                }
                break;
            default:
                builder.startupOptions(StartupOptions.initial());
                LOG.info("Unknown startup mode: {}, fallback to INITIAL", startupMode);
        }
    }

    /**
     * Debezium JSON 解析器
     */
    public static class DebeziumJsonParser extends ProcessFunction<String, DataChangeEvent> {
        private static final long serialVersionUID = 1L;

        @Override
        public void processElement(String json, Context ctx, Collector<DataChangeEvent> out) throws Exception {
            try {
                JsonNode root = OBJECT_MAPPER.readTree(json);

                // 解析操作类型
                String op = getStringValue(root, Constants.FIELD_OP);
                if (op == null) {
                    LOG.warn("Unknown operation type, skipping record");
                    return;
                }

                DataChangeEvent.ChangeType changeType = parseChangeType(op);
                if (changeType == null) {
                    LOG.warn("Unsupported operation type: {}, skipping", op);
                    return;
                }

                // 解析源信息
                JsonNode source = root.get(Constants.FIELD_SOURCE);
                String database = getStringValue(source, Constants.FIELD_DB);
                String table = getStringValue(source, Constants.FIELD_TABLE);

                // 解析数据
                Map<String, Object> before = parseData(root.get(Constants.FIELD_BEFORE));
                Map<String, Object> after = parseData(root.get(Constants.FIELD_AFTER));

                // 解析主键
                Map<String, Object> primaryKey = new HashMap<>();
                if (after != null && after.containsKey(Constants.FIELD_ID)) {
                    primaryKey.put(Constants.FIELD_ID, after.get(Constants.FIELD_ID));
                } else if (before != null && before.containsKey(Constants.FIELD_ID)) {
                    primaryKey.put(Constants.FIELD_ID, before.get(Constants.FIELD_ID));
                }

                // 解析时间戳
                Long tsMs = getLongValue(root, Constants.FIELD_TS_MS);

                // 解析位置信息
                SourcePosition position = null;
                if (source != null) {
                    position = SourcePosition.builder()
                            .binlogFilename(getStringValue(source, "file"))
                            .binlogPosition(getLongValue(source, "pos"))
                            .gtidSet(getStringValue(source, "gtid"))
                            .build();
                }

                DataChangeEvent event = DataChangeEvent.builder()
                        .database(database)
                        .table(table)
                        .changeType(changeType)
                        .before(before)
                        .after(after)
                        .primaryKey(primaryKey)
                        .tsMs(tsMs)
                        .sourcePosition(position)
                        .build();

                out.collect(event);

            } catch (Exception e) {
                LOG.error("Failed to parse Debezium JSON: {}", json, e);
            }
        }

        private DataChangeEvent.ChangeType parseChangeType(String op) {
            switch (op) {
                case Constants.OP_CREATE:
                case "INSERT":
                    return DataChangeEvent.ChangeType.INSERT;
                case Constants.OP_UPDATE:
                case "UPDATE":
                    return DataChangeEvent.ChangeType.UPDATE;
                case Constants.OP_DELETE:
                case "DELETE":
                    return DataChangeEvent.ChangeType.DELETE;
                default:
                    return null;
            }
        }

        private Map<String, Object> parseData(JsonNode node) {
            if (node == null || node.isNull()) {
                return null;
            }

            Map<String, Object> data = new HashMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                data.put(field.getKey(), parseValue(field.getValue()));
            }
            return data;
        }

        private Object parseValue(JsonNode node) {
            if (node == null || node.isNull()) {
                return null;
            }
            if (node.isTextual()) {
                return node.asText();
            } else if (node.isNumber()) {
                return node.numberValue();
            } else if (node.isBoolean()) {
                return node.asBoolean();
            }
            return node.toString();
        }

        private String getStringValue(JsonNode node, String fieldName) {
            if (node == null) return null;
            JsonNode field = node.get(fieldName);
            return field != null && !field.isNull() ? field.asText() : null;
        }

        private Long getLongValue(JsonNode node, String fieldName) {
            if (node == null) return null;
            JsonNode field = node.get(fieldName);
            return field != null && !field.isNull() ? field.asLong() : null;
        }
    }
}
