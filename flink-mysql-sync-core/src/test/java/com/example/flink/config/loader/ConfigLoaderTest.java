package com.example.flink.config.loader;

import com.example.flink.config.SinkConfig;
import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * ConfigLoader 单元测试
 */
class ConfigLoaderTest {

    private ConfigLoader configLoader;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        configLoader = new ConfigLoader();
    }

    @Test
    void testLoadFromYaml() throws IOException {
        // 创建 YAML 配置文件
        String yamlContent = """
            source:
              hostname: localhost
              port: 3306
              username: test_user
              password: test_pass
              database-list:
                - test_db
              table-list:
                - test_db.test_table
              server-id: 5400-5404
              startup-mode: initial
            
            sink:
              url: jdbc:mysql://localhost:3306/target_db
              username: target_user
              password: target_pass
              table-name: target_table
              primary-key: id
              batch-size: 1000
              batch-interval-ms: 1000
              pool-max-size: 10
              parallelism: 2
            
            filter:
              include-fields:
                - id
                - name
                - email
              field-mapping:
                name: full_name
            
            job:
              parallelism: 4
            
            checkpoint:
              interval: 60000
              timeout: 600000
            """;

        Path configFile = tempDir.resolve("config.yml");
        Files.writeString(configFile, yamlContent);

        // 加载配置
        SyncJobConfig config = configLoader.load(configFile.toString());

        // 验证 Source 配置
        assertNotNull(config.getSourceConfig());
        assertEquals("localhost", config.getSourceConfig().getHostname());
        assertEquals(3306, config.getSourceConfig().getPort());
        assertEquals("test_user", config.getSourceConfig().getUsername());
        assertEquals("test_pass", config.getSourceConfig().getPassword());
        assertEquals(List.of("test_db"), config.getSourceConfig().getDatabaseList());
        assertEquals(List.of("test_db.test_table"), config.getSourceConfig().getTableList());
        assertEquals("5400-5404", config.getSourceConfig().getServerId());
        assertEquals("initial", config.getSourceConfig().getStartupMode());

        // 验证 Sink 配置
        assertNotNull(config.getSinkConfig());
        assertEquals("jdbc:mysql://localhost:3306/target_db", config.getSinkConfig().getUrl());
        assertEquals("target_user", config.getSinkConfig().getUsername());
        assertEquals("target_pass", config.getSinkConfig().getPassword());
        assertEquals("target_table", config.getSinkConfig().getTableName());
        assertEquals("id", config.getSinkConfig().getPrimaryKey());
        assertEquals(1000, config.getSinkConfig().getBatchSize());
        assertEquals(1000L, config.getSinkConfig().getBatchIntervalMs());
        assertEquals(10, config.getSinkConfig().getPoolMaxSize());
        assertEquals(2, config.getSinkConfig().getParallelism());

        // 验证 Filter 配置
        assertNotNull(config.getIncludeFields());
        assertEquals(3, config.getIncludeFields().size());
        assertTrue(config.getIncludeFields().contains("id"));
        assertTrue(config.getIncludeFields().contains("name"));
        assertTrue(config.getIncludeFields().contains("email"));
        assertNotNull(config.getFieldMapping());
        assertEquals("full_name", config.getFieldMapping().get("name"));

        // 验证 Job 配置
        assertEquals(4, config.getJobParallelism());

        // 验证 Checkpoint 配置
        assertEquals(60000L, config.getCheckpointInterval());
        assertEquals(600000L, config.getCheckpointTimeout());
    }

    @Test
    void testLoadFromProperties() throws IOException {
        // 创建 Properties 配置文件
        String propertiesContent = """
            source.hostname=localhost
            source.port=3306
            source.username=test_user
            source.password=test_pass
            source.database-list=test_db
            source.table-list=test_db.test_table
            source.server-id=5400-5404
            source.startup-mode=initial
            sink.url=jdbc:mysql://localhost:3306/target_db
            sink.username=target_user
            sink.password=target_pass
            sink.table-name=target_table
            sink.primary-key=id
            sink.batch-size=1000
            sink.batch-interval-ms=1000
            sink.pool-max-size=10
            sink.parallelism=2
            filter.include-fields=id,name,email
            filter.exclude-fields=password,secret
            filter.field-mapping=name:full_name;email:user_email
            job.parallelism=4
            checkpoint.interval=60000
            checkpoint.timeout=600000
            """;

        Path configFile = tempDir.resolve("config.properties");
        Files.writeString(configFile, propertiesContent);

        // 加载配置
        SyncJobConfig config = configLoader.load(configFile.toString());

        // 验证 Source 配置
        assertNotNull(config.getSourceConfig());
        assertEquals("localhost", config.getSourceConfig().getHostname());
        assertEquals(3306, config.getSourceConfig().getPort());

        // 验证 Sink 配置
        assertNotNull(config.getSinkConfig());
        assertEquals("target_table", config.getSinkConfig().getTableName());

        // 验证 Filter 配置
        assertNotNull(config.getIncludeFields());
        assertEquals(3, config.getIncludeFields().size());
        assertNotNull(config.getExcludeFields());
        assertEquals(2, config.getExcludeFields().size());
        assertNotNull(config.getFieldMapping());
        assertEquals("full_name", config.getFieldMapping().get("name"));
        assertEquals("user_email", config.getFieldMapping().get("email"));
    }

    @Test
    void testLoadFromYamlInputStream() {
        String yamlContent = """
            source:
              hostname: test_host
              port: 3307
            sink:
              url: jdbc:mysql://test:3306/db
            """;

        ByteArrayInputStream is = new ByteArrayInputStream(yamlContent.getBytes());
        SyncJobConfig config = configLoader.loadFromYaml(is);

        assertNotNull(config);
        assertEquals("test_host", config.getSourceConfig().getHostname());
        assertEquals(3307, config.getSourceConfig().getPort());
    }

    @Test
    void testLoadFromPropertiesInputStream() {
        String propertiesContent = """
            source.hostname=test_host
            source.port=3307
            sink.url=jdbc:mysql://test:3306/db
            """;

        ByteArrayInputStream is = new ByteArrayInputStream(propertiesContent.getBytes());
        SyncJobConfig config = configLoader.loadFromProperties(is);

        assertNotNull(config);
        assertEquals("test_host", config.getSourceConfig().getHostname());
        assertEquals(3307, config.getSourceConfig().getPort());
    }

    @Test
    void testLoadNonExistentFile() {
        Path nonExistentFile = tempDir.resolve("non_existent.yml");
        ConfigLoadException exception = assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(nonExistentFile.toString());
        });
        assertTrue(exception.getMessage().contains("Config file not found"));
    }

    @Test
    void testLoadUnsupportedFormat() throws IOException {
        Path configFile = tempDir.resolve("config.txt");
        Files.writeString(configFile, "some content");

        ConfigLoadException exception = assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile.toString());
        });
        assertTrue(exception.getMessage().contains("Unsupported config format"));
    }

    @Test
    void testLoadInvalidYaml() throws IOException {
        String invalidYaml = """
            source: [
              hostname: localhost
              port: not_a_number
            """;

        Path configFile = tempDir.resolve("invalid.yml");
        Files.writeString(configFile, invalidYaml);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile.toString());
        });
    }

    @Test
    void testDefaultConfig() {
        SyncJobConfig config = SyncJobConfig.defaultConfig();

        assertNotNull(config);
        assertNotNull(config.getSourceConfig());
        assertNotNull(config.getSinkConfig());
        assertEquals(60000L, config.getCheckpointInterval());
        assertEquals(600000L, config.getCheckpointTimeout());
        assertEquals(4, config.getJobParallelism());
    }

    @Test
    void testWatchConfigChanges() throws IOException, InterruptedException {
        String initialContent = """
            source:
              hostname: localhost
            sink:
              url: jdbc:mysql://localhost:3306/db
            """;

        Path configFile = tempDir.resolve("watch_config.yml");
        Files.writeString(configFile, initialContent);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<SyncJobConfig> updatedConfig = new AtomicReference<>();

        // 开始监听
        configLoader.watchConfigChanges(configFile.toString(), config -> {
            updatedConfig.set(config);
            latch.countDown();
        });

        // 等待监听线程启动
        Thread.sleep(100);

        // 修改配置文件
        String updatedContent = """
            source:
              hostname: updated_host
            sink:
              url: jdbc:mysql://updated:3306/db
            """;
        Files.writeString(configFile, updatedContent);

        // 等待回调被触发（最多5秒）
        boolean triggered = latch.await(5, TimeUnit.SECONDS);
        assertTrue(triggered, "Config change callback should be triggered");

        // 验证更新后的配置
        assertNotNull(updatedConfig.get());
        assertEquals("updated_host", updatedConfig.get().getSourceConfig().getHostname());

        // 停止监听
        configLoader.stopWatching();
    }
}
