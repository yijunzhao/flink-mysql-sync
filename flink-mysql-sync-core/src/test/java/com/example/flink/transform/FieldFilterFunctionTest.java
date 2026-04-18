package com.example.flink.transform;

import com.example.flink.model.DataChangeEvent;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * FieldFilterFunction 单元测试
 */
class FieldFilterFunctionTest {

    @Test
    void testIncludeFieldsFilter() throws Exception {
        // 准备测试数据
        Map<String, Object> before = new HashMap<>();
        before.put("id", 1);
        before.put("name", "Test");
        before.put("password", "secret");
        before.put("email", "test@example.com");

        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);
        after.put("name", "Test Updated");
        after.put("password", "new_secret");
        after.put("email", "test@example.com");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.UPDATE)
                .before(before)
                .after(after)
                .build();

        // 创建过滤器（白名单模式）
        List<String> includeFields = Arrays.asList("id", "name", "email");
        FieldFilterFunction filter = new FieldFilterFunction(includeFields, null, null);

        // 执行过滤
        DataChangeEvent result = filter.map(event);

        // 验证结果
        assertNotNull(result);
        assertNotNull(result.getBefore());
        assertNotNull(result.getAfter());

        // 验证只包含白名单字段
        assertEquals(3, result.getBefore().size());
        assertTrue(result.getBefore().containsKey("id"));
        assertTrue(result.getBefore().containsKey("name"));
        assertTrue(result.getBefore().containsKey("email"));
        assertFalse(result.getBefore().containsKey("password"));

        assertEquals(3, result.getAfter().size());
        assertTrue(result.getAfter().containsKey("id"));
        assertTrue(result.getAfter().containsKey("name"));
        assertTrue(result.getAfter().containsKey("email"));
        assertFalse(result.getAfter().containsKey("password"));
    }

    @Test
    void testExcludeFieldsFilter() throws Exception {
        // 准备测试数据
        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");
        data.put("password", "secret");
        data.put("secret_key", "key123");
        data.put("email", "test@example.com");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .build();

        // 创建过滤器（黑名单模式）
        List<String> excludeFields = Arrays.asList("password", "secret_key");
        FieldFilterFunction filter = new FieldFilterFunction(null, excludeFields, null);

        // 执行过滤
        DataChangeEvent result = filter.map(event);

        // 验证结果
        assertNotNull(result);
        assertNotNull(result.getAfter());

        // 验证不包含黑名单字段
        assertEquals(3, result.getAfter().size());
        assertTrue(result.getAfter().containsKey("id"));
        assertTrue(result.getAfter().containsKey("name"));
        assertTrue(result.getAfter().containsKey("email"));
        assertFalse(result.getAfter().containsKey("password"));
        assertFalse(result.getAfter().containsKey("secret_key"));
    }

    @Test
    void testFieldMapping() throws Exception {
        // 准备测试数据
        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");
        data.put("email", "test@example.com");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .build();

        // 创建字段映射
        Map<String, String> fieldMapping = new HashMap<>();
        fieldMapping.put("name", "full_name");
        fieldMapping.put("email", "user_email");

        FieldFilterFunction filter = new FieldFilterFunction(null, null, fieldMapping);

        // 执行映射
        DataChangeEvent result = filter.map(event);

        // 验证结果
        assertNotNull(result);
        assertNotNull(result.getAfter());

        // 验证字段名已映射
        assertTrue(result.getAfter().containsKey("id"));
        assertTrue(result.getAfter().containsKey("full_name"));
        assertTrue(result.getAfter().containsKey("user_email"));
        assertFalse(result.getAfter().containsKey("name"));
        assertFalse(result.getAfter().containsKey("email"));

        // 验证值正确
        assertEquals("Test", result.getAfter().get("full_name"));
        assertEquals("test@example.com", result.getAfter().get("user_email"));
    }

    @Test
    void testCombinedFilterAndMapping() throws Exception {
        // 准备测试数据
        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");
        data.put("password", "secret");
        data.put("email", "test@example.com");
        data.put("internal_note", "note");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .build();

        // 创建白名单 + 字段映射
        List<String> includeFields = Arrays.asList("id", "name", "email");
        Map<String, String> fieldMapping = new HashMap<>();
        fieldMapping.put("name", "full_name");

        FieldFilterFunction filter = new FieldFilterFunction(includeFields, null, fieldMapping);

        // 执行过滤和映射
        DataChangeEvent result = filter.map(event);

        // 验证结果
        assertNotNull(result);
        assertNotNull(result.getAfter());

        // 验证只包含白名单字段且已映射
        assertEquals(3, result.getAfter().size());
        assertTrue(result.getAfter().containsKey("id"));
        assertTrue(result.getAfter().containsKey("full_name"));
        assertTrue(result.getAfter().containsKey("email"));
        assertFalse(result.getAfter().containsKey("password"));
        assertFalse(result.getAfter().containsKey("internal_note"));
        assertFalse(result.getAfter().containsKey("name"));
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

        List<String> includeFields = Arrays.asList("id", "name");
        FieldFilterFunction filter = new FieldFilterFunction(includeFields, null, null);

        DataChangeEvent result = filter.map(event);

        assertNotNull(result);
        assertNull(result.getBefore());
        assertNull(result.getAfter());
    }

    @Test
    void testEmptyFields() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .build();

        // 空白名单（不过滤）
        FieldFilterFunction filter = new FieldFilterFunction(Collections.emptyList(), null, null);

        DataChangeEvent result = filter.map(event);

        assertNotNull(result);
        assertNotNull(result.getAfter());
        assertEquals(2, result.getAfter().size());
    }

    @Test
    void testPreserveOtherFields() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);

        DataChangeEvent event = DataChangeEvent.builder()
                .database("test_db")
                .table("test_table")
                .changeType(DataChangeEvent.ChangeType.INSERT)
                .after(data)
                .tsMs(12345678L)
                .build();

        FieldFilterFunction filter = new FieldFilterFunction(null, null, null);

        DataChangeEvent result = filter.map(event);

        assertNotNull(result);
        assertEquals("test_db", result.getDatabase());
        assertEquals("test_table", result.getTable());
        assertEquals(DataChangeEvent.ChangeType.INSERT, result.getChangeType());
        assertEquals(12345678L, result.getTsMs());
    }
}
