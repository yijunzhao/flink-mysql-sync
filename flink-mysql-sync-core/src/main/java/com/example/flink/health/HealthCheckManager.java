package com.example.flink.health;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;

/**
 * 健康检查管理器
 */
public class HealthCheckManager {
    private static final Logger LOG = LoggerFactory.getLogger(HealthCheckManager.class);

    private final Map<String, HealthIndicator> indicators;
    private final ScheduledExecutorService executor;
    private final long checkIntervalMs;
    private volatile HealthStatus currentStatus;

    public HealthCheckManager(long checkIntervalMs) {
        this.indicators = new ConcurrentHashMap<>();
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "HealthCheckThread");
            t.setDaemon(true);
            return t;
        });
        this.checkIntervalMs = checkIntervalMs;
        this.currentStatus = HealthStatus.up();
    }

    /**
     * 注册健康检查指标
     */
    public void registerIndicator(String name, HealthIndicator indicator) {
        indicators.put(name, indicator);
        LOG.info("Registered health indicator: {}", name);
    }

    /**
     * 移除健康检查指标
     */
    public void unregisterIndicator(String name) {
        indicators.remove(name);
        LOG.info("Unregistered health indicator: {}", name);
    }

    /**
     * 启动健康检查
     */
    public void start() {
        executor.scheduleAtFixedRate(
                this::performHealthCheck,
                checkIntervalMs,
                checkIntervalMs,
                TimeUnit.MILLISECONDS
        );
        LOG.info("Health check manager started with interval: {}ms", checkIntervalMs);
    }

    /**
     * 停止健康检查
     */
    public void stop() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        LOG.info("Health check manager stopped");
    }

    /**
     * 执行健康检查（带超时保护）
     */
    private void performHealthCheck() {
        HealthStatus.Builder builder = HealthStatus.builder();
        boolean overallHealthy = true;

        for (Map.Entry<String, HealthIndicator> entry : indicators.entrySet()) {
            String name = entry.getKey();
            HealthIndicator indicator = entry.getValue();

            try {
                // 使用 Future 实现超时控制，防止某个 indicator 阻塞
                Future<Health> future = executor.submit(indicator::health);
                Health health = future.get(5, TimeUnit.SECONDS);  // 5秒超时

                builder.withDetail(name, health);

                if (!health.isHealthy()) {
                    overallHealthy = false;
                }
            } catch (TimeoutException e) {
                LOG.error("Health check timeout for: {}", name);
                Health timeoutHealth = Health.builder().down()
                        .withDetail("error", "Health check timeout after 5 seconds")
                        .build();
                builder.withDetail(name, timeoutHealth);
                overallHealthy = false;
            } catch (Exception e) {
                LOG.error("Health check failed for: {}", name, e);
                Health errorHealth = Health.builder().down().withDetail("error", e.getMessage()).build();
                builder.withDetail(name, errorHealth);
                overallHealthy = false;
            }
        }

        currentStatus = overallHealthy ? builder.up().build() : builder.down().build();

        if (!overallHealthy) {
            LOG.warn("Health check failed: {}", currentStatus);
        }
    }

    /**
     * 获取当前健康状态
     */
    public HealthStatus getCurrentStatus() {
        return currentStatus;
    }

    /**
     * 检查是否健康
     */
    public boolean isHealthy() {
        return currentStatus.isHealthy();
    }
}
