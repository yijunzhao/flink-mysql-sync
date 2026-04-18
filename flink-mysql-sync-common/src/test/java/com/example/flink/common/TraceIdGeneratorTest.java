package com.example.flink.common;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TraceIdGenerator 单元测试
 */
class TraceIdGeneratorTest {

    @Test
    void testGenerateUuid() {
        String uuid = TraceIdGenerator.generateUuid();

        assertNotNull(uuid);
        assertEquals(32, uuid.length());
        assertTrue(uuid.matches("^[0-9a-f]+$"));
    }

    @Test
    void testGenerateUniqueUuids() {
        int count = 1000;
        Set<String> uuids = new HashSet<>();

        for (int i = 0; i < count; i++) {
            String uuid = TraceIdGenerator.generateUuid();
            uuids.add(uuid);
        }

        // 验证所有生成的 ID 都是唯一的
        assertEquals(count, uuids.size());
    }

    @Test
    void testGenerateShortId() {
        String shortId = TraceIdGenerator.generateShortId();

        assertNotNull(shortId);
        assertTrue(shortId.length() > 0);
        assertTrue(shortId.matches("^[0-9a-f]+$"));
    }

    @Test
    void testGenerateUniqueShortIds() {
        int count = 1000;
        Set<String> shortIds = new HashSet<>();

        for (int i = 0; i < count; i++) {
            String shortId = TraceIdGenerator.generateShortId();
            shortIds.add(shortId);
        }

        // 验证所有生成的 ID 都是唯一的
        assertEquals(count, shortIds.size());
    }

    @Test
    void testGenerateTraceId() {
        String traceId = TraceIdGenerator.generateTraceId();

        assertNotNull(traceId);
        assertEquals(32, traceId.length());
        assertTrue(traceId.matches("^[0-9A-F]+$"));
    }

    @Test
    void testGenerateUniqueTraceIds() {
        int count = 1000;
        Set<String> traceIds = new HashSet<>();

        for (int i = 0; i < count; i++) {
            String traceId = TraceIdGenerator.generateTraceId();
            traceIds.add(traceId);
        }

        // 验证所有生成的 ID 都是唯一的
        assertEquals(count, traceIds.size());
    }

    @Test
    void testThreadSafety() throws InterruptedException {
        int threadCount = 10;
        int idsPerThread = 100;
        Set<String> allIds = new HashSet<>();

        Thread[] threads = new Thread[threadCount];
        for (int i = 0; i < threadCount; i++) {
            threads[i] = new Thread(() -> {
                for (int j = 0; j < idsPerThread; j++) {
                    String id = TraceIdGenerator.generateTraceId();
                    synchronized (allIds) {
                        allIds.add(id);
                    }
                }
            });
            threads[i].start();
        }

        for (Thread thread : threads) {
            thread.join();
        }

        // 验证所有线程生成的 ID 都是唯一的
        assertEquals(threadCount * idsPerThread, allIds.size());
    }

    @Test
    void testDifferentGeneratorsProduceDifferentFormats() {
        String uuid = TraceIdGenerator.generateUuid();
        String shortId = TraceIdGenerator.generateShortId();
        String traceId = TraceIdGenerator.generateTraceId();

        // UUID 和 TraceId 都是 32 位
        assertEquals(32, uuid.length());
        assertEquals(32, traceId.length());

        // 但格式不同：UUID 是小写，TraceId 是大写
        assertTrue(uuid.matches("^[0-9a-f]+$"));
        assertTrue(traceId.matches("^[0-9A-F]+$"));

        // ShortId 长度不固定
        assertTrue(shortId.length() <= 16);
    }
}
