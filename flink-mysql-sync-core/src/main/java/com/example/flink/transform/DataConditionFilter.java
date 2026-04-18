package com.example.flink.transform;

import com.example.flink.model.DataChangeEvent;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Map;

/**
 * 数据行级条件过滤
 */
public class DataConditionFilter extends RichFilterFunction<DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(DataConditionFilter.class);
    private static final long serialVersionUID = 1L;

    private final Map<String, FilterCondition> conditions;

    public DataConditionFilter(Map<String, FilterCondition> conditions) {
        this.conditions = conditions;
    }

    @Override
    public boolean filter(DataChangeEvent event) throws Exception {
        if (conditions == null || conditions.isEmpty()) {
            return true;
        }

        Map<String, Object> data = event.getAfter();
        if (data == null) {
            data = event.getBefore();
        }

        if (data == null) {
            return true;
        }

        for (Map.Entry<String, FilterCondition> entry : conditions.entrySet()) {
            String fieldName = entry.getKey();
            FilterCondition condition = entry.getValue();

            Object fieldValue = data.get(fieldName);
            if (!evaluateCondition(fieldValue, condition)) {
                return false;
            }
        }

        return true;
    }

    /**
     * 评估条件
     */
    private boolean evaluateCondition(Object value, FilterCondition condition) {
        if (value == null) {
            return condition.getOperator() == FilterOperator.IS_NULL;
        }

        switch (condition.getOperator()) {
            case EQUALS:
                return value.toString().equals(condition.getValue());
            case NOT_EQUALS:
                return !value.toString().equals(condition.getValue());
            case GREATER_THAN:
                return compareValues(value, condition.getValue()) > 0;
            case LESS_THAN:
                return compareValues(value, condition.getValue()) < 0;
            case CONTAINS:
                return value.toString().contains(condition.getValue());
            case STARTS_WITH:
                return value.toString().startsWith(condition.getValue());
            case ENDS_WITH:
                return value.toString().endsWith(condition.getValue());
            case IS_NULL:
                return value == null;
            case IS_NOT_NULL:
                return value != null;
            default:
                return true;
        }
    }

    /**
     * 比较值
     */
    @SuppressWarnings("unchecked")
    private int compareValues(Object value1, String value2) {
        try {
            if (value1 instanceof Number) {
                double num1 = ((Number) value1).doubleValue();
                double num2 = Double.parseDouble(value2);
                return Double.compare(num1, num2);
            } else {
                return value1.toString().compareTo(value2);
            }
        } catch (Exception e) {
            return value1.toString().compareTo(value2);
        }
    }

    /**
     * 过滤条件
     */
    public static class FilterCondition implements Serializable {
        private static final long serialVersionUID = 1L;

        private FilterOperator operator;
        private String value;

        public FilterCondition(FilterOperator operator, String value) {
            this.operator = operator;
            this.value = value;
        }

        public FilterOperator getOperator() {
            return operator;
        }

        public String getValue() {
            return value;
        }
    }

    /**
     * 过滤操作符
     */
    public enum FilterOperator {
        EQUALS,
        NOT_EQUALS,
        GREATER_THAN,
        LESS_THAN,
        CONTAINS,
        STARTS_WITH,
        ENDS_WITH,
        IS_NULL,
        IS_NOT_NULL
    }
}
