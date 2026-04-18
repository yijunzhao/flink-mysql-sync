package com.example.flink.config.loader;

import com.example.flink.config.SinkConfig;
import com.example.flink.config.SourceConfig;
import com.example.flink.config.SyncJobConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;

/**
 * 配置加载器
 * 支持 Properties 和 YAML 格式
 * 支持配置热更新
 */
public class ConfigLoader {
    private static final Logger LOG = LoggerFactory.getLogger(ConfigLoader.class);

    private final Yaml yaml;
    private WatchService watchService;
    private final Map<Path, Consumer<SyncJobConfig>> watchers;
    private volatile boolean watching;

    public ConfigLoader() {
        this.yaml = new Yaml();
        this.watchers = new HashMap<>();
        this.watching = false;
    }

    /**
     * 从文件加载配置（自动识别格式）
     */
    public SyncJobConfig load(String path) throws ConfigLoadException {
        Path configPath = Paths.get(path);
        if (!Files.exists(configPath)) {
            throw new ConfigLoadException("Config file not found: " + path);
        }

        String fileName = configPath.getFileName().toString().toLowerCase();
        if (fileName.endsWith(".yml") || fileName.endsWith(".yaml")) {
            return loadFromYaml(configPath);
        } else if (fileName.endsWith(".properties")) {
            return loadFromProperties(configPath);
        } else {
            throw new ConfigLoadException("Unsupported config format: " + fileName);
        }
    }

    /**
     * 从 YAML 文件加载配置
     */
    public SyncJobConfig loadFromYaml(Path path) throws ConfigLoadException {
        LOG.info("Loading config from YAML file: {}", path);
        try (InputStream is = Files.newInputStream(path)) {
            Map<String, Object> configMap = yaml.load(is);
            return parseConfigMap(configMap);
        } catch (Exception e) {
            throw new ConfigLoadException("Failed to load YAML config from: " + path, e);
        }
    }

    /**
     * 从 Properties 文件加载配置
     */
    public SyncJobConfig loadFromProperties(Path path) throws ConfigLoadException {
        LOG.info("Loading config from Properties file: {}", path);
        Properties props = new Properties();
        try (InputStream is = Files.newInputStream(path)) {
            props.load(is);
            return parseProperties(props);
        } catch (Exception e) {
            throw new ConfigLoadException("Failed to load Properties config from: " + path, e);
        }
    }

    /**
     * 从 InputStream 加载 YAML 配置
     */
    public SyncJobConfig loadFromYaml(InputStream is) throws ConfigLoadException {
        try {
            Map<String, Object> configMap = yaml.load(is);
            return parseConfigMap(configMap);
        } catch (Exception e) {
            throw new ConfigLoadException("Failed to load YAML config", e);
        }
    }

    /**
     * 从 InputStream 加载 Properties 配置
     */
    public SyncJobConfig loadFromProperties(InputStream is) throws ConfigLoadException {
        Properties props = new Properties();
        try {
            props.load(is);
            return parseProperties(props);
        } catch (Exception e) {
            throw new ConfigLoadException("Failed to load Properties config", e);
        }
    }

    /**
     * 监听配置文件变化（热更新）
     */
    public void watchConfigChanges(String path, Consumer<SyncJobConfig> callback) throws ConfigLoadException {
        Path configPath = Paths.get(path).toAbsolutePath().normalize();
        Path parentDir = configPath.getParent();

        if (parentDir == null) {
            throw new ConfigLoadException("Cannot watch config file without parent directory: " + path);
        }

        try {
            if (watchService == null) {
                watchService = FileSystems.getDefault().newWatchService();
                startWatching();
            }

            parentDir.register(watchService, StandardWatchEventKinds.ENTRY_MODIFY);
            watchers.put(configPath, callback);
            LOG.info("Started watching config file: {}", configPath);

        } catch (IOException e) {
            throw new ConfigLoadException("Failed to watch config file: " + path, e);
        }
    }

    /**
     * 停止监听
     */
    public void stopWatching() {
        watching = false;
        if (watchService != null) {
            try {
                watchService.close();
            } catch (IOException e) {
                LOG.warn("Error closing watch service", e);
            }
        }
    }

    /**
     * 启动监听线程
     */
    private void startWatching() {
        if (watching) {
            return;
        }
        watching = true;

        Thread watchThread = new Thread(this::watchLoop, "ConfigWatchThread");
        watchThread.setDaemon(true);
        watchThread.start();
    }

    /**
     * 监听循环
     */
    private void watchLoop() {
        while (watching && watchService != null) {
            try {
                WatchKey key = watchService.poll(1, java.util.concurrent.TimeUnit.SECONDS);
                if (key == null) {
                    continue;
                }

                for (WatchEvent<?> event : key.pollEvents()) {
                    if (event.kind() == StandardWatchEventKinds.ENTRY_MODIFY) {
                        Path changedFile = (Path) event.context();
                        handleFileChange(changedFile);
                    }
                }

                key.reset();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("Error in config watch loop", e);
            }
        }
    }

    /**
     * 处理文件变更
     */
    private void handleFileChange(Path changedFile) {
        watchers.forEach((configPath, callback) -> {
            if (configPath.getFileName().equals(changedFile)) {
                try {
                    LOG.info("Config file changed, reloading: {}", configPath);
                    SyncJobConfig newConfig = load(configPath.toString());
                    callback.accept(newConfig);
                } catch (Exception e) {
                    LOG.error("Failed to reload config: {}", configPath, e);
                }
            }
        });
    }

    /**
     * 解析配置 Map（YAML）
     */
    private SyncJobConfig parseConfigMap(Map<String, Object> configMap) {
        if (configMap == null) {
            throw new ConfigLoadException("Config map is null");
        }

        SyncJobConfig.SyncJobConfigBuilder builder = SyncJobConfig.builder();

        // 解析 Source 配置（带类型安全检查）
        Object sourceObj = configMap.get("source");
        if (sourceObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> sourceMap = (Map<String, Object>) sourceObj;
            builder.sourceConfig(parseSourceConfig(sourceMap));
        } else if (sourceObj != null) {
            LOG.warn("Invalid source configuration type: {}", sourceObj.getClass().getName());
        }

        // 解析 Sink 配置（带类型安全检查）
        Object sinkObj = configMap.get("sink");
        if (sinkObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> sinkMap = (Map<String, Object>) sinkObj;
            builder.sinkConfig(parseSinkConfig(sinkMap));
        } else if (sinkObj != null) {
            LOG.warn("Invalid sink configuration type: {}", sinkObj.getClass().getName());
        }

        // 解析 Filter 配置
        Object filterObj = configMap.get("filter");
        if (filterObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> filterMap = (Map<String, Object>) filterObj;
            parseFilterConfig(filterMap, builder);
        }

        // 解析 Job 配置
        Object jobObj = configMap.get("job");
        if (jobObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> jobMap = (Map<String, Object>) jobObj;
            parseJobConfig(jobMap, builder);
        }

        // 解析 Checkpoint 配置
        Object checkpointObj = configMap.get("checkpoint");
        if (checkpointObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> checkpointMap = (Map<String, Object>) checkpointObj;
            parseCheckpointConfig(checkpointMap, builder);
        }

        return builder.build();
    }

    /**
     * 解析 Source 配置
     */
    private SourceConfig parseSourceConfig(Map<String, Object> sourceMap) {
        SourceConfig.SourceConfigBuilder builder = SourceConfig.builder();

        getString(sourceMap, "hostname").ifPresent(builder::hostname);
        getInteger(sourceMap, "port").ifPresent(builder::port);
        getString(sourceMap, "username").ifPresent(builder::username);
        getString(sourceMap, "password").ifPresent(builder::password);
        getStringList(sourceMap, "database-list").ifPresent(builder::databaseList);
        getStringList(sourceMap, "table-list").ifPresent(builder::tableList);
        getString(sourceMap, "server-id").ifPresent(builder::serverId);
        getString(sourceMap, "startup-mode").ifPresent(builder::startupMode);

        return builder.build();
    }

    /**
     * 解析 Sink 配置
     */
    private SinkConfig parseSinkConfig(Map<String, Object> sinkMap) {
        SinkConfig.SinkConfigBuilder builder = SinkConfig.builder();

        getString(sinkMap, "url").ifPresent(builder::url);
        getString(sinkMap, "username").ifPresent(builder::username);
        getString(sinkMap, "password").ifPresent(builder::password);
        getString(sinkMap, "table-name").ifPresent(builder::tableName);
        getString(sinkMap, "primary-key").ifPresent(builder::primaryKey);
        getInteger(sinkMap, "batch-size").ifPresent(builder::batchSize);
        getLong(sinkMap, "batch-interval-ms").ifPresent(builder::batchIntervalMs);
        getInteger(sinkMap, "pool-max-size").ifPresent(builder::poolMaxSize);
        getInteger(sinkMap, "parallelism").ifPresent(builder::parallelism);

        return builder.build();
    }

    /**
     * 解析 Filter 配置
     */
    private void parseFilterConfig(Map<String, Object> filterMap, SyncJobConfig.SyncJobConfigBuilder builder) {
        getStringList(filterMap, "include-fields").ifPresent(builder::includeFields);
        getStringList(filterMap, "exclude-fields").ifPresent(builder::excludeFields);

        Map<String, String> fieldMapping = getStringMap(filterMap, "field-mapping");
        if (!fieldMapping.isEmpty()) {
            builder.fieldMapping(fieldMapping);
        }
    }

    /**
     * 解析 Job 配置
     */
    private void parseJobConfig(Map<String, Object> jobMap, SyncJobConfig.SyncJobConfigBuilder builder) {
        getInteger(jobMap, "parallelism").ifPresent(builder::jobParallelism);
    }

    /**
     * 解析 Checkpoint 配置
     */
    private void parseCheckpointConfig(Map<String, Object> checkpointMap, SyncJobConfig.SyncJobConfigBuilder builder) {
        getLong(checkpointMap, "interval").ifPresent(builder::checkpointInterval);
        getLong(checkpointMap, "timeout").ifPresent(builder::checkpointTimeout);
    }

    /**
     * 解析 Properties
     */
    private SyncJobConfig parseProperties(Properties props) {
        SyncJobConfig.SyncJobConfigBuilder builder = SyncJobConfig.builder();

        // Source 配置
        SourceConfig.SourceConfigBuilder sourceBuilder = SourceConfig.builder();
        getProperty(props, "source.hostname").ifPresent(sourceBuilder::hostname);
        getPropertyInt(props, "source.port").ifPresent(sourceBuilder::port);
        getProperty(props, "source.username").ifPresent(sourceBuilder::username);
        getProperty(props, "source.password").ifPresent(sourceBuilder::password);
        getPropertyList(props, "source.database-list").ifPresent(sourceBuilder::databaseList);
        getPropertyList(props, "source.table-list").ifPresent(sourceBuilder::tableList);
        getProperty(props, "source.server-id").ifPresent(sourceBuilder::serverId);
        getProperty(props, "source.startup-mode").ifPresent(sourceBuilder::startupMode);
        builder.sourceConfig(sourceBuilder.build());

        // Sink 配置
        SinkConfig.SinkConfigBuilder sinkBuilder = SinkConfig.builder();
        getProperty(props, "sink.url").ifPresent(sinkBuilder::url);
        getProperty(props, "sink.username").ifPresent(sinkBuilder::username);
        getProperty(props, "sink.password").ifPresent(sinkBuilder::password);
        getProperty(props, "sink.table-name").ifPresent(sinkBuilder::tableName);
        getProperty(props, "sink.primary-key").ifPresent(sinkBuilder::primaryKey);
        getPropertyInt(props, "sink.batch-size").ifPresent(sinkBuilder::batchSize);
        getPropertyLong(props, "sink.batch-interval-ms").ifPresent(sinkBuilder::batchIntervalMs);
        getPropertyInt(props, "sink.pool-max-size").ifPresent(sinkBuilder::poolMaxSize);
        getPropertyInt(props, "sink.parallelism").ifPresent(sinkBuilder::parallelism);
        builder.sinkConfig(sinkBuilder.build());

        // Filter 配置
        getPropertyList(props, "filter.include-fields").ifPresent(builder::includeFields);
        getPropertyList(props, "filter.exclude-fields").ifPresent(builder::excludeFields);

        String fieldMappingStr = props.getProperty("filter.field-mapping");
        if (fieldMappingStr != null && !fieldMappingStr.isEmpty()) {
            builder.fieldMapping(parseFieldMapping(fieldMappingStr));
        }

        // Job 配置
        getPropertyInt(props, "job.parallelism").ifPresent(builder::jobParallelism);

        // Checkpoint 配置
        getPropertyLong(props, "checkpoint.interval").ifPresent(builder::checkpointInterval);
        getPropertyLong(props, "checkpoint.timeout").ifPresent(builder::checkpointTimeout);

        return builder.build();
    }

    /**
     * 解析字段映射字符串
     */
    private Map<String, String> parseFieldMapping(String mappingStr) {
        Map<String, String> mapping = new HashMap<>();
        String[] pairs = mappingStr.split(";");
        for (String pair : pairs) {
            String[] parts = pair.split(":");
            if (parts.length == 2) {
                mapping.put(parts[0].trim(), parts[1].trim());
            }
        }
        return mapping;
    }

    // Helper methods

    private Optional<String> getString(Map<String, Object> map, String key) {
        Object value = map.get(key);
        return value != null ? Optional.of(value.toString()) : Optional.empty();
    }

    private Optional<Integer> getInteger(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value instanceof Number) {
            return Optional.of(((Number) value).intValue());
        }
        return value != null ? Optional.of(Integer.parseInt(value.toString())) : Optional.empty();
    }

    private Optional<Long> getLong(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value instanceof Number) {
            return Optional.of(((Number) value).longValue());
        }
        return value != null ? Optional.of(Long.parseLong(value.toString())) : Optional.empty();
    }

    private Optional<List<String>> getStringList(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value instanceof List) {
            List<?> list = (List<?>) value;
            List<String> result = new ArrayList<>();
            for (Object item : list) {
                result.add(item.toString());
            }
            return Optional.of(result);
        }
        if (value instanceof String) {
            String str = (String) value;
            if (str.contains(",")) {
                return Optional.of(Arrays.asList(str.split(",")));
            } else {
                return Optional.of(Collections.singletonList(str));
            }
        }
        return Optional.empty();
    }

    private Map<String, String> getStringMap(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value instanceof Map) {
            Map<?, ?> rawMap = (Map<?, ?>) value;
            Map<String, String> result = new HashMap<>();
            rawMap.forEach((k, v) -> result.put(k.toString(), v.toString()));
            return result;
        }
        return Collections.emptyMap();
    }

    private Optional<String> getProperty(Properties props, String key) {
        String value = props.getProperty(key);
        return value != null && !value.isEmpty() ? Optional.of(value) : Optional.empty();
    }

    private Optional<Integer> getPropertyInt(Properties props, String key) {
        String value = props.getProperty(key);
        return value != null && !value.isEmpty() ? Optional.of(Integer.parseInt(value)) : Optional.empty();
    }

    private Optional<Long> getPropertyLong(Properties props, String key) {
        String value = props.getProperty(key);
        return value != null && !value.isEmpty() ? Optional.of(Long.parseLong(value)) : Optional.empty();
    }

    private Optional<List<String>> getPropertyList(Properties props, String key) {
        String value = props.getProperty(key);
        if (value != null && !value.isEmpty()) {
            return Optional.of(Arrays.asList(value.split(",")));
        }
        return Optional.empty();
    }
}
