package com.example.flink.pipeline;

import com.example.flink.model.DataChangeEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Debezium JSON 到 DataChangeEvent 的映射器
 */
public class DebeziumJsonToEventMapper implements MapFunction<String, DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(DebeziumJsonToEventMapper.class);
    private static final long serialVersionUID = 1L;

    private transient ObjectMapper objectMapper;

    @Override
    public DataChangeEvent map(String json) throws Exception {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }

        try {
            JsonNode root = objectMapper.readTree(json);

            // 解析操作类型
            String op = root.path("op").asText();
            DataChangeEvent.ChangeType changeType = parseChangeType(op);

            // 解析源信息
            JsonNode source = root.path("source");
            String database = source.path("db").asText();
            String table = source.path("table").asText();
            Long tsMs = root.path("ts_ms").asLong();

            // 解析数据
            Map<String, Object> before = null;
            Map<String, Object> after = null;

            if (changeType == DataChangeEvent.ChangeType.DELETE) {
                before = parseData(root.path("before"));
            } else if (changeType == DataChangeEvent.ChangeType.INSERT) {
                after = parseData(root.path("after"));
            } else if (changeType == DataChangeEvent.ChangeType.UPDATE) {
                before = parseData(root.path("before"));
                after = parseData(root.path("after"));
            }

            return DataChangeEvent.builder()
                    .database(database)
                    .table(table)
                    .changeType(changeType)
                    .before(before)
                    .after(after)
                    .tsMs(tsMs)
                    .build();

        } catch (Exception e) {
            LOG.error("Failed to parse Debezium JSON: {}", json, e);
            throw e;
        }
    }

    /**
     * 解析变更类型
     */
    private DataChangeEvent.ChangeType parseChangeType(String op) {
        return switch (op) {
            case "c", "r" -> DataChangeEvent.ChangeType.INSERT;
            case "u" -> DataChangeEvent.ChangeType.UPDATE;
            case "d" -> DataChangeEvent.ChangeType.DELETE;
            default -> DataChangeEvent.ChangeType.INSERT;
        };
    }

    /**
     * 解析数据节点
     */
    private Map<String, Object> parseData(JsonNode dataNode) {
        if (dataNode == null || dataNode.isNull()) {
            return null;
        }

        Map<String, Object> data = new HashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = dataNode.fields();

        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String fieldName = field.getKey();
            JsonNode valueNode = field.getValue();

            Object value = parseValue(valueNode);
            data.put(fieldName, value);
        }

        return data;
    }

    /**
     * 解析值节点
     */
    private Object parseValue(JsonNode valueNode) {
        if (valueNode == null || valueNode.isNull()) {
            return null;
        }

        if (valueNode.isTextual()) {
            return valueNode.asText();
        } else if (valueNode.isNumber()) {
            if (valueNode.isIntegralNumber()) {
                return valueNode.asLong();
            } else {
                return valueNode.asDouble();
            }
        } else if (valueNode.isBoolean()) {
            return valueNode.asBoolean();
        } else {
            return valueNode.toString();
        }
    }
}
