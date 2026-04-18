package com.example.flink.config;

import com.example.flink.common.Constants;
import jakarta.validation.constraints.*;
import lombok.Builder;
import lombok.Data;

import java.io.Serializable;
import java.util.List;

/**
 * 数据源配置
 */
@Data
@Builder
public class SourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    @NotBlank(message = "Source hostname is required")
    private String hostname;

    @Min(value = 1, message = "Port must be between 1 and 65535")
    @Max(value = 65535, message = "Port must be between 1 and 65535")
    private Integer port;

    @NotBlank(message = "Source username is required")
    private String username;

    @NotBlank(message = "Source password is required")
    private String password;

    @NotEmpty(message = "At least one database must be specified")
    private List<String> databaseList;

    @NotEmpty(message = "At least one table must be specified")
    private List<String> tableList;

    /** PostgreSQL schema 列表，默认为 public */
    private List<String> schemaList;

    private String serverId;

    private String startupMode;

    public static SourceConfig defaultConfig() {
        return SourceConfig.builder()
                .port(3306)
                .serverId("5400-5404")
                .startupMode(Constants.STARTUP_MODE_INITIAL)
                .build();
    }
}
