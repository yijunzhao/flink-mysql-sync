package com.example.flink.common;

/**
 * 项目常量定义
 */
public final class Constants {

    private Constants() {
        // 工具类，禁止实例化
    }

    // ==================== 字段名常量 ====================
    public static final String FIELD_ID = "id";
    public static final String FIELD_BEFORE = "before";
    public static final String FIELD_AFTER = "after";
    public static final String FIELD_SOURCE = "source";
    public static final String FIELD_TS_MS = "ts_ms";
    public static final String FIELD_OP = "op";
    public static final String FIELD_DB = "db";
    public static final String FIELD_TABLE = "table";

    // ==================== 操作类型常量 ====================
    public static final String OP_CREATE = "c";
    public static final String OP_UPDATE = "u";
    public static final String OP_DELETE = "d";
    public static final String OP_READ = "r";

    // ==================== 启动模式常量 ====================
    public static final String STARTUP_MODE_INITIAL = "initial";
    public static final String STARTUP_MODE_EARLIEST = "earliest";
    public static final String STARTUP_MODE_LATEST = "latest";
    public static final String STARTUP_MODE_SPECIFIC_OFFSET = "specific-offset";
    public static final String STARTUP_MODE_TIMESTAMP = "timestamp";

    // ==================== 默认值常量 ====================
    public static final int DEFAULT_PARALLELISM = 4;
    public static final long DEFAULT_CHECKPOINT_INTERVAL_MS = 60000L;
    public static final long DEFAULT_CHECKPOINT_TIMEOUT_MS = 600000L;
    public static final int DEFAULT_JDBC_BATCH_SIZE = 1000;
    public static final long DEFAULT_JDBC_BATCH_INTERVAL_MS = 1000L;
    public static final int DEFAULT_CONNECTION_POOL_SIZE = 10;
    public static final int DEFAULT_RESTART_ATTEMPTS = 3;
    public static final long DEFAULT_RESTART_DELAY_MS = 10000L;

    // ==================== 配置前缀常量 ====================
    public static final String CONFIG_PREFIX_SOURCE = "source.";
    public static final String CONFIG_PREFIX_SINK = "sink.";
    public static final String CONFIG_PREFIX_FILTER = "filter.";
    public static final String CONFIG_PREFIX_JOB = "job.";

    // ==================== 加密相关常量 ====================
    public static final String ENCRYPTION_PREFIX = "ENC(";
    public static final String ENCRYPTION_SUFFIX = ")";
    public static final String DEFAULT_ENCRYPTION_ALGORITHM = "PBEWithMD5AndDES";
}
