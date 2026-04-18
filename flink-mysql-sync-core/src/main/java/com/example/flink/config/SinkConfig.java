package com.example.flink.config;

import com.example.flink.common.Constants;
import jakarta.validation.constraints.*;
import lombok.Builder;
import lombok.Data;

import java.io.Serializable;

/**
 * 数据目标配置
 */
@Data
@Builder
public class SinkConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    @NotBlank(message = "Sink URL is required")
    private String url;

    @NotBlank(message = "Sink username is required")
    private String username;

    @NotBlank(message = "Sink password is required")
    private String password;

    @NotBlank(message = "Sink table name is required")
    private String tableName;

    private String primaryKey;

    @Min(value = 1, message = "Batch size must be at least 1")
    private Integer batchSize;

    @Min(value = 100, message = "Batch interval must be at least 100ms")
    private Long batchIntervalMs;

    @Min(value = 1, message = "Pool max size must be at least 1")
    private Integer poolMaxSize;

    private Integer parallelism;

    public static SinkConfig defaultConfig() {
        return SinkConfig.builder()
                .primaryKey(Constants.FIELD_ID)
                .batchSize(Constants.DEFAULT_JDBC_BATCH_SIZE)
                .batchIntervalMs(Constants.DEFAULT_JDBC_BATCH_INTERVAL_MS)
                .poolMaxSize(Constants.DEFAULT_CONNECTION_POOL_SIZE)
                .parallelism(1)
                .build();
    }
}
