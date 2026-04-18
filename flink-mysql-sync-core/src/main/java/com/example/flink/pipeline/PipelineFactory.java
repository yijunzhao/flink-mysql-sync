package com.example.flink.pipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * Pipeline 工厂
 * 根据配置动态创建 SourceBuilder 和 SinkBuilder
 *
 * 支持 SPI 扩展机制，自动加载 classpath 中的所有实现
 */
public class PipelineFactory {
    private static final Logger LOG = LoggerFactory.getLogger(PipelineFactory.class);

    private final Map<String, SourceBuilder> sourceBuilders = new HashMap<>();
    private final Map<String, SinkBuilder> sinkBuilders = new HashMap<>();

    public PipelineFactory() {
        // 通过 SPI 加载所有 SourceBuilder 实现
        ServiceLoader.load(SourceBuilder.class).forEach(builder -> {
            sourceBuilders.put(builder.getSourceType(), builder);
            LOG.info("Registered SourceBuilder: {}", builder.getSourceType());
        });

        // 通过 SPI 加载所有 SinkBuilder 实现
        ServiceLoader.load(SinkBuilder.class).forEach(builder -> {
            sinkBuilders.put(builder.getSinkType(), builder);
            LOG.info("Registered SinkBuilder: {}", builder.getSinkType());
        });
    }

    /**
     * 手动注册 SourceBuilder
     */
    public void registerSourceBuilder(SourceBuilder builder) {
        sourceBuilders.put(builder.getSourceType(), builder);
        LOG.info("Manually registered SourceBuilder: {}", builder.getSourceType());
    }

    /**
     * 手动注册 SinkBuilder
     */
    public void registerSinkBuilder(SinkBuilder builder) {
        sinkBuilders.put(builder.getSinkType(), builder);
        LOG.info("Manually registered SinkBuilder: {}", builder.getSinkType());
    }

    /**
     * 获取 SourceBuilder
     *
     * @param sourceType Source 类型，如 "mysql-cdc", "postgres-cdc", "kafka"
     * @return SourceBuilder 实例
     * @throws IllegalArgumentException 如果找不到对应的实现
     */
    public SourceBuilder getSourceBuilder(String sourceType) {
        SourceBuilder builder = sourceBuilders.get(sourceType);
        if (builder == null) {
            throw new IllegalArgumentException(
                    "No SourceBuilder found for type: " + sourceType +
                    ". Available types: " + sourceBuilders.keySet());
        }
        return builder;
    }

    /**
     * 获取 SinkBuilder
     *
     * @param sinkType Sink 类型，如 "jdbc", "postgres-jdbc", "kafka"
     * @return SinkBuilder 实例
     * @throws IllegalArgumentException 如果找不到对应的实现
     */
    public SinkBuilder getSinkBuilder(String sinkType) {
        SinkBuilder builder = sinkBuilders.get(sinkType);
        if (builder == null) {
            throw new IllegalArgumentException(
                    "No SinkBuilder found for type: " + sinkType +
                    ". Available types: " + sinkBuilders.keySet());
        }
        return builder;
    }

    /**
     * 检查是否支持指定的 Source 类型
     */
    public boolean isSourceSupported(String sourceType) {
        return sourceBuilders.containsKey(sourceType);
    }

    /**
     * 检查是否支持指定的 Sink 类型
     */
    public boolean isSinkSupported(String sinkType) {
        return sinkBuilders.containsKey(sinkType);
    }

    /**
     * 获取所有支持的 Source 类型
     */
    public Map<String, SourceBuilder> getAllSourceBuilders() {
        return new HashMap<>(sourceBuilders);
    }

    /**
     * 获取所有支持的 Sink 类型
     */
    public Map<String, SinkBuilder> getAllSinkBuilders() {
        return new HashMap<>(sinkBuilders);
    }
}
