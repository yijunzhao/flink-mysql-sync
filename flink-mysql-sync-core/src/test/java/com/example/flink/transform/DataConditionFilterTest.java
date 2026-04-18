package com.example.flink.transform;

import com.example.flink.model.DataChangeEvent;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * DataConditionFilter 单元测试
 */
class DataConditionFilterTest {

    @Test
    void testEqualsCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("status", "1");
        data.put("name", "Test");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("status", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.EQUALS, "1"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        // 测试不匹配的情况
        data.put("status", "2");
        assertFalse(filter.filter(event));
    }

    @Test
    void testNotEqualsCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("status", "active");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("status", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.NOT_EQUALS, "deleted"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("status", "deleted");
        assertFalse(filter.filter(event));
    }

    @Test
    void testGreaterThanCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("age", 25);

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("age", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.GREATER_THAN, "18"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("age", 15);
        assertFalse(filter.filter(event));
    }

    @Test
    void testLessThanCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("score", 80);

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("score", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.LESS_THAN, "100"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("score", 100);
        assertFalse(filter.filter(event));
    }

    @Test
    void testContainsCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("email", "test@example.com");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("email", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.CONTAINS, "@example.com"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("email", "test@gmail.com");
        assertFalse(filter.filter(event));
    }

    @Test
    void testStartsWithCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "John Doe");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("name", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.STARTS_WITH, "John"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("name", "Jane Doe");
        assertFalse(filter.filter(event));
    }

    @Test
    void testEndsWithCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("filename", "document.pdf");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("filename", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.ENDS_WITH, ".pdf"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("filename", "document.doc");
        assertFalse(filter.filter(event));
    }

    @Test
    void testIsNullCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("deleted_at", null);

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("deleted_at", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.IS_NULL, null
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("deleted_at", "2024-01-01");
        assertFalse(filter.filter(event));
    }

    @Test
    void testIsNotNullCondition() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("updated_at", "2024-01-01");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("updated_at", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.IS_NOT_NULL, null
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        data.put("updated_at", null);
        assertFalse(filter.filter(event));
    }

    @Test
    void testMultipleConditions() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("status", "active");
        data.put("age", 25);

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("status", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.EQUALS, "active"
        ));
        conditions.put("age", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.GREATER_THAN, "18"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));

        // 一个条件不满足
        data.put("status", "inactive");
        assertFalse(filter.filter(event));
    }

    @Test
    void testEmptyConditions() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "Test");

        DataChangeEvent event = createEvent(data);

        DataConditionFilter filter = new DataConditionFilter(new HashMap<>());

        assertTrue(filter.filter(event));
    }

    @Test
    void testNullConditions() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "Test");

        DataChangeEvent event = createEvent(data);

        DataConditionFilter filter = new DataConditionFilter(null);

        assertTrue(filter.filter(event));
    }

    @Test
    void testFieldNotExists() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("name", "Test");

        DataChangeEvent event = createEvent(data);

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("non_existent_field", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.EQUALS, "value"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        // 字段不存在，应该返回 false
        assertFalse(filter.filter(event));
    }

    @Test
    void testNullData() throws Exception {
        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.DELETE)
                .before(null)
                .after(null)
                .build();

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("status", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.EQUALS, "active"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        // 数据为空，应该返回 true（不过滤）
        assertTrue(filter.filter(event));
    }

    @Test
    void testUseBeforeData() throws Exception {
        Map<String, Object> before = new HashMap<>();
        before.put("status", "deleted");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.DELETE)
                .before(before)
                .after(null)
                .build();

        Map<String, DataConditionFilter.FilterCondition> conditions = new HashMap<>();
        conditions.put("status", new DataConditionFilter.FilterCondition(
                DataConditionFilter.FilterOperator.EQUALS, "deleted"
        ));

        DataConditionFilter filter = new DataConditionFilter(conditions);

        assertTrue(filter.filter(event));
    }

    private DataChangeEvent createEvent(Map<String, Object> data) {
        return DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .build();
    }
}
