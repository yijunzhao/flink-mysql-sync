package com.example.flink;

import com.example.flink.common.Constants;
import com.example.flink.config.SinkConfig;
import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import com.example.flink.config.loader.ConfigLoadException;
import com.example.flink.config.loader.ConfigLoader;
import com.example.flink.pipeline.*;
import com.example.flink.util.PasswordEncryptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * MySQL CDC 数据同步 Flink Job
 *
 * 使用 Pipeline 架构的简洁版本
 */
public class MySqlSyncJob {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlSyncJob.class);

    public static void main(String[] args) throws Exception {
        // 解析命令行参数
        ParameterTool params = ParameterTool.fromArgs(args);

        // 加载配置
        SyncJobConfig jobConfig = loadConfig(params);

        // 解密密码
        decryptPasswords(jobConfig, params);

        // 创建 Pipeline 并执行
        JobPipeline pipeline = createPipeline();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        pipeline.build(env, jobConfig);

        // 执行作业
        env.execute("MySQL CDC Sync Job - " + jobConfig.getSourceConfig().getTableList());
    }

    /**
     * 创建 Pipeline
     */
    private static JobPipeline createPipeline() {
        SourceBuilder sourceBuilder = new MySqlCdcSourceBuilder();
        SinkBuilder sinkBuilder = new JdbcSinkBuilder();
        
        return new MySqlSyncPipeline(sourceBuilder, sinkBuilder);
    }

    /**
     * 加载配置
     */
    private static SyncJobConfig loadConfig(ParameterTool params) {
        // 优先从配置文件加载
        String configFile = params.get("config", "application.properties");
        SyncJobConfig jobConfig;

        ConfigLoader configLoader = new ConfigLoader();
        try {
            jobConfig = configLoader.load(configFile);
            LOG.info("Loaded configuration from file: {}", configFile);
        } catch (ConfigLoadException e) {
            LOG.warn("Failed to load config from file: {}, using default configuration. Error: {}",
                    configFile, e.getMessage());
            jobConfig = createDefaultConfig();
        }

        // 命令行参数覆盖配置文件
        overrideConfigFromParams(jobConfig, params);

        LOG.info("Job configuration loaded successfully");
        return jobConfig;
    }

    /**
     * 创建默认配置
     */
    private static SyncJobConfig createDefaultConfig() {
        SourceConfig sourceConfig = SourceConfig.builder()
                .hostname("localhost")
                .port(3306)
                .username("root")
                .password("password")
                .databaseList(Arrays.asList("test_db"))
                .tableList(Arrays.asList("test_db.test_table"))
                .serverId("5400-5404")
                .startupMode(Constants.STARTUP_MODE_INITIAL)
                .build();

        SinkConfig sinkConfig = SinkConfig.builder()
                .url("jdbc:mysql://localhost:3306/target_db?useSSL=false&serverTimezone=Asia/Shanghai")
                .username("root")
                .password("password")
                .tableName("target_table")
                .primaryKey("id")
                .batchSize(1000)
                .batchIntervalMs(1000L)
                .poolMaxSize(10)
                .parallelism(1)
                .build();

        return SyncJobConfig.builder()
                .sourceConfig(sourceConfig)
                .sinkConfig(sinkConfig)
                .checkpointInterval(60000L)
                .checkpointTimeout(600000L)
                .jobParallelism(4)
                .build();
    }

    /**
     * 从命令行参数覆盖配置
     */
    private static void overrideConfigFromParams(SyncJobConfig config, ParameterTool params) {
        // 字段过滤配置
        String includeFields = params.get("filter.include-fields");
        if (includeFields != null) {
            config.setIncludeFields(Arrays.asList(includeFields.split(",")));
        }

        String excludeFields = params.get("filter.exclude-fields");
        if (excludeFields != null) {
            config.setExcludeFields(Arrays.asList(excludeFields.split(",")));
        }

        // 并行度配置
        if (params.has("parallelism")) {
            config.setJobParallelism(params.getInt("parallelism"));
        }
    }

    /**
     * 解密密码
     * 支持从环境变量 ENCRYPT_PASSWORD 或命令行参数 -encrypt.password 获取密钥
     */
    private static void decryptPasswords(SyncJobConfig config, ParameterTool params) {
        // 获取加密密钥，优先级：命令行参数 > 环境变量
        String encryptPassword = params.get("encrypt.password");
        if (encryptPassword == null || encryptPassword.isEmpty()) {
            encryptPassword = System.getenv("ENCRYPT_PASSWORD");
        }

        // 如果没有配置密钥，但密码是加密格式，使用默认密钥尝试解密
        if (encryptPassword == null || encryptPassword.isEmpty()) {
            SourceConfig sourceConfig = config.getSourceConfig();
            SinkConfig sinkConfig = config.getSinkConfig();

            boolean hasEncryptedPassword =
                    (sourceConfig.getPassword() != null && sourceConfig.getPassword().startsWith("ENC(")) ||
                            (sinkConfig.getPassword() != null && sinkConfig.getPassword().startsWith("ENC("));

            if (hasEncryptedPassword) {
                LOG.warn("Encrypted password detected but no encryption key provided. " +
                        "Use -encrypt.password or set ENCRYPT_PASSWORD environment variable.");
                // 使用默认密钥
                encryptPassword = "defaultPassword";
            } else {
                // 没有加密密码，无需解密
                return;
            }
        }

        PasswordEncryptor encryptor = new PasswordEncryptor(encryptPassword);

        // 解密 Source 密码
        SourceConfig sourceConfig = config.getSourceConfig();
        if (sourceConfig.getPassword() != null && encryptor.isEncrypted(sourceConfig.getPassword())) {
            String decrypted = encryptor.decrypt(sourceConfig.getPassword());
            sourceConfig.setPassword(decrypted);
            LOG.info("Source password decrypted successfully");
        }

        // 解密 Sink 密码
        SinkConfig sinkConfig = config.getSinkConfig();
        if (sinkConfig.getPassword() != null && encryptor.isEncrypted(sinkConfig.getPassword())) {
            String decrypted = encryptor.decrypt(sinkConfig.getPassword());
            sinkConfig.setPassword(decrypted);
            LOG.info("Sink password decrypted successfully");
        }
    }
}
