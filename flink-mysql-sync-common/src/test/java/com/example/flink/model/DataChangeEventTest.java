package com.example.flink.model;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * DataChangeEvent 单元测试
 */
class DataChangeEventTest {

    @Test
    void testBuilder() {
        Map<String, Object> before = new HashMap<>();
        before.put("name", "Old");

        Map<String, Object> after = new HashMap<>();
        after.put("name", "New");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.UPDATE)
                .before(before)
                .after(after)
                .tsMs(12345678L)
                .build();

        assertEquals("test_db", event.getDatabase());
        assertEquals("test_table", event.getTable());
        assertEquals(DataChangeEvent.ChangeType.UPDATE, event.getChangeType());
        assertEquals(before, event.getBefore());
        assertEquals(after, event.getAfter());
        assertEquals(12345678L, event.getTsMs());
    }

    @Test
    void testChangeTypeEnum() {
        assertEquals("INSERT", DataChangeEvent.ChangeType.INSERT.name());
        assertEquals("UPDATE", DataChangeEvent.ChangeType.UPDATE.name());
        assertEquals("DELETE", DataChangeEvent.ChangeType.DELETE.name());
    }

    @Test
    void testDataImmutability() {
        Map<String, Object> originalData = new HashMap<>();
        originalData.put("key", "value");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(originalData)
                .build();

        // 修改原始数据
        originalData.put("key", "modified");
        originalData.put("new_key", "new_value");

        // 验证事件中的数据未被修改
        assertEquals("value", event.getAfter().get("key"));
        assertFalse(event.getAfter().containsKey("new_key"));
    }

    @Test
    void testNullFields() {
        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.DELETE)
                .before(null)
                .after(null)
                .tsMs(null)
                .build();

        assertNull(event.getBefore());
        assertNull(event.getAfter());
        assertNull(event.getTsMs());
    }

    @Test
    void testToString() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(after)
                .tsMs(12345678L)
                .build();

        String str = event.toString();

        assertNotNull(str);
        assertTrue(str.contains("test_db"));
        assertTrue(str.contains("test_table"));
        assertTrue(str.contains("INSERT"));
    }

    @Test
    void testEqualsAndHashCode() {
        Map<String, Object> data1 = new HashMap<>();
        data1.put("id", 1);

        Map<String, Object> data2 = new HashMap<>();
        data2.put("id", 1);

        DataChangeEvent event1 = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data1)
                .tsMs(12345678L)
                .build();

        DataChangeEvent event2 = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data2)
                .tsMs(12345678L)
                .build();

        assertEquals(event1, event2);
        assertEquals(event1.hashCode(), event2.hashCode());
    }

    @Test
    void testSerialization() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);
        after.put("name", "Test");
        after.put("active", true);

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(after)
                .tsMs(System.currentTimeMillis())
                .build();

        // 验证对象可以被序列化（通过检查是否有 serialVersionUID）
        assertTrue(event instanceof java.io.Serializable);
    }
}
