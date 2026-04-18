package com.example.flink.common;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Trace ID 生成器
 */
public final class TraceIdGenerator {

    private TraceIdGenerator() {
        // 工具类，禁止实例化
    }

    /**
     * 生成标准 UUID
     */
    public static String generateUuid() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    /**
     * 生成短 ID（16位）
     */
    public static String generateShortId() {
        return Long.toHexString(ThreadLocalRandom.current().nextLong());
    }

    /**
     * 生成追踪 ID（32位十六进制字符串）
     */
    public static String generateTraceId() {
        byte[] bytes = new byte[16];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytesToHex(bytes);
    }

    private static String bytesToHex(byte[] bytes) {
        char[] hexChars = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int v = bytes[i] & 0xFF;
            hexChars[i * 2] = "0123456789ABCDEF".charAt(v >>> 4);
            hexChars[i * 2 + 1] = "0123456789ABCDEF".charAt(v & 0x0F);
        }
        return new String(hexChars);
    }
}
