package com.example.flink.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import lombok.Builder;
import lombok.Data;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 同步任务配置类
 */
@Data
@Builder
public class SyncJobConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    /** Source 类型: mysql-cdc, postgres-cdc, kafka, etc. */
    @NotBlank(message = "Source type is required")
    @Builder.Default
    private String sourceType = "mysql-cdc";

    /** Sink 类型: jdbc, postgres-jdbc, kafka, elasticsearch, etc. */
    @NotBlank(message = "Sink type is required")
    @Builder.Default
    private String sinkType = "jdbc";

    @Valid
    @NotNull(message = "Source configuration is required")
    private SourceConfig sourceConfig;

    @Valid
    @NotNull(message = "Sink configuration is required")
    private SinkConfig sinkConfig;

    /** 字段映射配置: key=源字段名, value=目标字段名 */
    private Map<String, String> fieldMapping;

    /** 要过滤的字段列表(白名单模式，为空则不过滤) */
    private List<String> includeFields;

    /** 要排除的字段列表(黑名单模式) */
    private List<String> excludeFields;

    /** 字段过滤条件: key=字段名, value=过滤条件表达式 */
    private Map<String, String> filterConditions;

    @Min(value = 1000, message = "Checkpoint interval must be at least 1000ms")
    private Long checkpointInterval;

    @Min(value = 1000, message = "Checkpoint timeout must be at least 1000ms")
    private Long checkpointTimeout;

    @Min(value = 1, message = "Job parallelism must be at least 1")
    @Max(value = 100, message = "Job parallelism must not exceed 100")
    private Integer jobParallelism;

    public static SyncJobConfig defaultConfig() {
        return SyncJobConfig.builder()
                .sourceConfig(SourceConfig.defaultConfig())
                .sinkConfig(SinkConfig.defaultConfig())
                .checkpointInterval(60000L)
                .checkpointTimeout(600000L)
                .jobParallelism(4)
                .build();
    }
}
