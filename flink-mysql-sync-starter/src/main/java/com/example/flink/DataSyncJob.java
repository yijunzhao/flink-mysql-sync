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
 * 通用数据同步 Flink Job
 *
 * 支持多种数据库类型的数据同步：
 * - Source: MySQL CDC, PostgreSQL CDC, Kafka, etc.
 * - Sink: JDBC (MySQL, PostgreSQL), Kafka, Elasticsearch, etc.
 *
 * 通过配置文件指定 source.type 和 sink.type 来切换不同的数据库类型
 */
public class DataSyncJob {
    private static final Logger LOG = LoggerFactory.getLogger(DataSyncJob.class);

    public static void main(String[] args) throws Exception {
        // 解析命令行参数
        ParameterTool params = ParameterTool.fromArgs(args);

        // 加载配置
        SyncJobConfig jobConfig = loadConfig(params);

        // 解密密码
        decryptPasswords(jobConfig, params);

        // 创建 Pipeline 工厂
        PipelineFactory factory = createPipelineFactory();

        // 根据配置动态创建 Source 和 Sink 构建器
        SourceBuilder sourceBuilder = factory.getSourceBuilder(jobConfig.getSourceType());
        SinkBuilder sinkBuilder = factory.getSinkBuilder(jobConfig.getSinkType());

        LOG.info("Using Source: {}, Sink: {}",
                sourceBuilder.getSourceType(), sinkBuilder.getSinkType());

        // 创建 Pipeline 并执行
        JobPipeline pipeline = new MySqlSyncPipeline(sourceBuilder, sinkBuilder);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        pipeline.build(env, jobConfig);

        // 执行作业
        env.execute("Data Sync Job - " + jobConfig.getSourceType() + " to " + jobConfig.getSinkType());
    }

    /**
     * 创建 Pipeline 工厂并注册所有支持的 Source/Sink 构建器
     */
    private static PipelineFactory createPipelineFactory() {
        PipelineFactory factory = new PipelineFactory();

        // 注册 Source 构建器
        factory.registerSourceBuilder(new MySqlCdcSourceBuilder());
        factory.registerSourceBuilder(new PostgresCdcSourceBuilder());
        // TODO: 注册更多 Source 构建器
        // factory.registerSourceBuilder(new KafkaSourceBuilder());
        // factory.registerSourceBuilder(new OracleCdcSourceBuilder());

        // 注册 Sink 构建器
        factory.registerSinkBuilder(new JdbcSinkBuilder());
        factory.registerSinkBuilder(new PostgresSinkBuilder());
        // TODO: 注册更多 Sink 构建器
        // factory.registerSinkBuilder(new KafkaSinkBuilder());
        // factory.registerSinkBuilder(new ElasticsearchSinkBuilder());

        return factory;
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

        LOG.info("Job configuration loaded: sourceType={}, sinkType={}",
                jobConfig.getSourceType(), jobConfig.getSinkType());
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
                .batchSize(100)
                .batchIntervalMs(1000L)
                .poolMaxSize(10)
                .parallelism(1)
                .build();

        return SyncJobConfig.builder()
                .sourceType("mysql-cdc")
                .sinkType("jdbc")
                .sourceConfig(sourceConfig)
                .sinkConfig(sinkConfig)
                .checkpointInterval(60000L)
                .checkpointTimeout(300000L)
                .jobParallelism(1)
                .build();
    }

    /**
     * 从命令行参数覆盖配置
     */
    private static void overrideConfigFromParams(SyncJobConfig config, ParameterTool params) {
        // Source 配置覆盖
        if (params.has("source.type")) {
            config.setSourceType(params.get("source.type"));
        }
        if (params.has("source.host")) {
            config.getSourceConfig().setHostname(params.get("source.host"));
        }
        if (params.has("source.port")) {
            config.getSourceConfig().setPort(params.getInt("source.port"));
        }
        if (params.has("source.user")) {
            config.getSourceConfig().setUsername(params.get("source.user"));
        }
        if (params.has("source.password")) {
            config.getSourceConfig().setPassword(params.get("source.password"));
        }
        if (params.has("source.database")) {
            config.getSourceConfig().setDatabaseList(Arrays.asList(params.get("source.database").split(",")));
        }
        if (params.has("source.table")) {
            config.getSourceConfig().setTableList(Arrays.asList(params.get("source.table").split(",")));
        }

        // Sink 配置覆盖
        if (params.has("sink.type")) {
            config.setSinkType(params.get("sink.type"));
        }
        if (params.has("sink.url")) {
            config.getSinkConfig().setUrl(params.get("sink.url"));
        }
        if (params.has("sink.user")) {
            config.getSinkConfig().setUsername(params.get("sink.user"));
        }
        if (params.has("sink.password")) {
            config.getSinkConfig().setPassword(params.get("sink.password"));
        }
        if (params.has("sink.table")) {
            config.getSinkConfig().setTableName(params.get("sink.table"));
        }

        LOG.debug("Configuration overridden from command line parameters");
    }

    /**
     * 解密密码
     */
    private static void decryptPasswords(SyncJobConfig config, ParameterTool params) {
        String encryptorPassword = params.get("jasypt.encryptor.password", "defaultPassword");
        PasswordEncryptor encryptor = new PasswordEncryptor(encryptorPassword);

        // 解密 Source 密码
        String sourcePassword = config.getSourceConfig().getPassword();
        if (sourcePassword != null && sourcePassword.startsWith("ENC(")) {
            String decrypted = encryptor.decrypt(sourcePassword);
            config.getSourceConfig().setPassword(decrypted);
            LOG.info("Source password decrypted successfully");
        }

        // 解密 Sink 密码
        String sinkPassword = config.getSinkConfig().getPassword();
        if (sinkPassword != null && sinkPassword.startsWith("ENC(")) {
            String decrypted = encryptor.decrypt(sinkPassword);
            config.getSinkConfig().setPassword(decrypted);
            LOG.info("Sink password decrypted successfully");
        }
    }
}
