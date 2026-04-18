package com.example.flink.config.dynamic;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * 动态配置管理器
 * 支持运行时调整配置参数
 * 
 * 线程安全：所有操作都是线程安全的
 */
public class DynamicConfigManager {
    private static final Logger LOG = LoggerFactory.getLogger(DynamicConfigManager.class);
    private static final DynamicConfigManager INSTANCE = new DynamicConfigManager();

    private final Map<String, ConfigValue<?>> configValues;
    private final Map<String, Consumer<Object>> changeListeners;

    private DynamicConfigManager() {
        this.configValues = new ConcurrentHashMap<>();
        this.changeListeners = new ConcurrentHashMap<>();
    }

    public static DynamicConfigManager getInstance() {
        return INSTANCE;
    }

    /**
     * 注册整型配置
     */
    public void registerInt(String key, int defaultValue) {
        configValues.put(key, new ConfigValue<>(key, defaultValue, Integer.class));
        LOG.debug("Registered int config: {} = {}", key, defaultValue);
    }

    /**
     * 注册长整型配置
     */
    public void registerLong(String key, long defaultValue) {
        configValues.put(key, new ConfigValue<>(key, defaultValue, Long.class));
        LOG.debug("Registered long config: {} = {}", key, defaultValue);
    }

    /**
     * 注册布尔配置
     */
    public void registerBoolean(String key, boolean defaultValue) {
        configValues.put(key, new ConfigValue<>(key, defaultValue, Boolean.class));
        LOG.debug("Registered boolean config: {} = {}", key, defaultValue);
    }

    /**
     * 注册字符串配置
     */
    public void registerString(String key, String defaultValue) {
        configValues.put(key, new ConfigValue<>(key, defaultValue, String.class));
        LOG.debug("Registered string config: {} = {}", key, defaultValue);
    }

    /**
     * 获取整型配置值
     */
    public int getInt(String key) {
        ConfigValue<?> value = configValues.get(key);
        if (value != null && value.type == Integer.class) {
            return (Integer) value.getValue();
        }
        LOG.warn("Int config not found or type mismatch: {}", key);
        return 0;
    }

    /**
     * 获取长整型配置值
     */
    public long getLong(String key) {
        ConfigValue<?> value = configValues.get(key);
        if (value != null && value.type == Long.class) {
            return (Long) value.getValue();
        }
        LOG.warn("Long config not found or type mismatch: {}", key);
        return 0L;
    }

    /**
     * 获取布尔配置值
     */
    public boolean getBoolean(String key) {
        ConfigValue<?> value = configValues.get(key);
        if (value != null && value.type == Boolean.class) {
            return (Boolean) value.getValue();
        }
        LOG.warn("Boolean config not found or type mismatch: {}", key);
        return false;
    }

    /**
     * 获取字符串配置值
     */
    public String getString(String key) {
        ConfigValue<?> value = configValues.get(key);
        if (value != null && value.type == String.class) {
            return (String) value.getValue();
        }
        LOG.warn("String config not found or type mismatch: {}", key);
        return null;
    }

    /**
     * 更新配置值（带类型检查和转换）
     */
    public void updateValue(String key, Object newValue) {
        if (key == null || newValue == null) {
            LOG.warn("Cannot update config with null key or value");
            return;
        }

        ConfigValue<?> configValue = configValues.get(key);
        if (configValue == null) {
            LOG.warn("Config key not registered: {}", key);
            return;
        }

        // 类型检查
        if (!isTypeCompatible(newValue, configValue.type)) {
            LOG.error("Type mismatch for config {}: expected {}, got {}",
                    key, configValue.type.getSimpleName(), newValue.getClass().getSimpleName());
            return;
        }

        Object oldValue = configValue.getValue();
        if (configValue.updateValue(newValue)) {
            LOG.info("Config updated: {} = {} (was: {})", key, newValue, oldValue);

            // 触发监听器
            Consumer<Object> listener = changeListeners.get(key);
            if (listener != null) {
                try {
                    listener.accept(configValue.getValue());
                } catch (Exception e) {
                    LOG.error("Config change listener failed for key: {}", key, e);
                }
            }
        }
    }

    /**
     * 检查类型是否兼容
     */
    private boolean isTypeCompatible(Object value, Class<?> targetType) {
        if (value == null) {
            return false;
        }

        // 直接类型匹配
        if (targetType.isInstance(value)) {
            return true;
        }

        // 支持从字符串转换
        if (value instanceof String) {
            return canConvertFromString((String) value, targetType);
        }

        // 数字类型之间的转换
        if (isNumericType(value.getClass()) && isNumericType(targetType)) {
            return true;
        }

        return false;
    }

    /**
     * 检查是否可以从字符串转换
     */
    private boolean canConvertFromString(String value, Class<?> targetType) {
        try {
            if (targetType == Integer.class || targetType == int.class) {
                Integer.parseInt(value);
                return true;
            } else if (targetType == Long.class || targetType == long.class) {
                Long.parseLong(value);
                return true;
            } else if (targetType == Boolean.class || targetType == boolean.class) {
                // 支持多种布尔格式
                return value.equalsIgnoreCase("true") ||
                       value.equalsIgnoreCase("false") ||
                       value.equals("1") ||
                       value.equals("0");
            } else if (targetType == String.class) {
                return true;
            }
        } catch (NumberFormatException e) {
            return false;
        }
        return false;
    }

    /**
     * 检查是否为数字类型
     */
    private boolean isNumericType(Class<?> type) {
        return type == Integer.class || type == int.class ||
               type == Long.class || type == long.class ||
               type == Double.class || type == double.class ||
               type == Float.class || type == float.class;
    }

    /**
     * 添加变更监听器
     */
    public void addChangeListener(String key, Consumer<Object> listener) {
        if (key == null || listener == null) {
            LOG.warn("Cannot add null key or listener");
            return;
        }
        changeListeners.put(key, listener);
        LOG.debug("Added change listener for config: {}", key);
    }

    /**
     * 移除变更监听器
     */
    public void removeChangeListener(String key) {
        if (key != null) {
            changeListeners.remove(key);
            LOG.debug("Removed change listener for config: {}", key);
        }
    }

    /**
     * 批量更新配置
     */
    public void updateBatch(Map<String, Object> updates) {
        if (updates == null || updates.isEmpty()) {
            return;
        }

        LOG.info("Batch updating {} configs", updates.size());
        int successCount = 0;
        int failCount = 0;

        for (Map.Entry<String, Object> entry : updates.entrySet()) {
            try {
                updateValue(entry.getKey(), entry.getValue());
                successCount++;
            } catch (Exception e) {
                LOG.error("Failed to update config: {}", entry.getKey(), e);
                failCount++;
            }
        }

        LOG.info("Batch update completed: {} succeeded, {} failed", successCount, failCount);
    }

    /**
     * 获取所有配置
     */
    public Map<String, Object> getAllConfigs() {
        Map<String, Object> result = new ConcurrentHashMap<>();
        for (Map.Entry<String, ConfigValue<?>> entry : configValues.entrySet()) {
            result.put(entry.getKey(), entry.getValue().getValue());
        }
        return result;
    }

    /**
     * 检查配置键是否存在
     */
    public boolean hasConfig(String key) {
        return configValues.containsKey(key);
    }

    /**
     * 获取配置类型
     */
    public Class<?> getConfigType(String key) {
        ConfigValue<?> value = configValues.get(key);
        return value != null ? value.type : null;
    }

    /**
     * 配置值包装类
     */
    private static class ConfigValue<T> {
        final String key;
        final Class<T> type;
        private volatile T value;

        ConfigValue(String key, T defaultValue, Class<T> type) {
            this.key = key;
            this.type = type;
            this.value = defaultValue;
        }

        T getValue() {
            return value;
        }

        @SuppressWarnings("unchecked")
        boolean updateValue(Object newValue) {
            if (newValue == null) {
                return false;
            }

            try {
                T converted = convertValue(newValue, type);
                if (converted != null) {
                    this.value = converted;
                    return true;
                }
            } catch (Exception e) {
                LOG.warn("Failed to convert config value for {}: {}", key, newValue);
            }
            return false;
        }

        @SuppressWarnings("unchecked")
        private T convertValue(Object value, Class<T> targetType) {
            if (targetType.isInstance(value)) {
                return (T) value;
            }

            String strValue = value.toString();
            if (targetType == Integer.class || targetType == int.class) {
                return (T) Integer.valueOf(strValue);
            } else if (targetType == Long.class || targetType == long.class) {
                return (T) Long.valueOf(strValue);
            } else if (targetType == Boolean.class || targetType == boolean.class) {
                return (T) Boolean.valueOf(strValue);
            } else if (targetType == String.class) {
                return (T) strValue;
            }
            return null;
        }
    }

    // 预定义的配置键
    public static class Keys {
        public static final String BATCH_SIZE = "sink.batch.size";
        public static final String BATCH_INTERVAL_MS = "sink.batch.interval.ms";
        public static final String ADAPTIVE_BATCH_ENABLED = "sink.batch.adaptive.enabled";
        public static final String CHECKPOINT_INTERVAL_MS = "checkpoint.interval.ms";
        public static final String PARALLELISM = "job.parallelism";
        public static final String RETRY_ATTEMPTS = "sink.retry.attempts";
        public static final String RETRY_DELAY_MS = "sink.retry.delay.ms";
    }
}
