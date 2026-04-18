package com.example.flink.transform;

import com.example.flink.model.DataChangeEvent;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 字段过滤和映射转换函数
 */
public class FieldFilterFunction extends RichMapFunction<DataChangeEvent, DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(FieldFilterFunction.class);
    private static final long serialVersionUID = 1L;

    private final List<String> includeFields;
    private final List<String> excludeFields;
    private final Map<String, String> fieldMapping;

    public FieldFilterFunction(List<String> includeFields, List<String> excludeFields, Map<String, String> fieldMapping) {
        this.includeFields = includeFields;
        this.excludeFields = excludeFields;
        this.fieldMapping = fieldMapping;
    }

    @Override
    public DataChangeEvent map(DataChangeEvent event) throws Exception {
        // 处理 before 数据
        Map<String, Object> filteredBefore = filterAndMapFields(event.getBefore());

        // 处理 after 数据
        Map<String, Object> filteredAfter = filterAndMapFields(event.getAfter());

        // 创建新的事件对象
        return DataChangeEvent.builder()
                .database(event.getDatabase())
                .table(event.getTable())
                .changeType(event.getChangeType())
                .before(filteredBefore)
                .after(filteredAfter)
                .primaryKey(event.getPrimaryKey())
                .tsMs(event.getTsMs())
                .sourcePosition(event.getSourcePosition())
                .build();
    }

    /**
     * 过滤和映射字段
     */
    private Map<String, Object> filterAndMapFields(Map<String, Object> data) {
        if (data == null) {
            return null;
        }

        Map<String, Object> result = new HashMap<>();

        for (Map.Entry<String, Object> entry : data.entrySet()) {
            String fieldName = entry.getKey();
            Object fieldValue = entry.getValue();

            // 黑名单过滤
            if (excludeFields != null && excludeFields.contains(fieldName)) {
                continue;
            }

            // 白名单过滤
            if (includeFields != null && !includeFields.isEmpty() && !includeFields.contains(fieldName)) {
                continue;
            }

            // 字段映射
            String targetFieldName = fieldName;
            if (fieldMapping != null && fieldMapping.containsKey(fieldName)) {
                targetFieldName = fieldMapping.get(fieldName);
            }

            result.put(targetFieldName, fieldValue);
        }

        return result;
    }
}
