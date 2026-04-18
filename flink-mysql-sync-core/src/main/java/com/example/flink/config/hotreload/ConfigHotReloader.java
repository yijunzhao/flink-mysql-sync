package com.example.flink.config.hotreload;

import com.example.flink.config.SyncJobConfig;
import com.example.flink.config.loader.ConfigLoadException;
import com.example.flink.config.loader.ConfigLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * 配置热重载器
 * 监听配置文件变化并触发重载
 */
public class ConfigHotReloader {
    private static final Logger LOG = LoggerFactory.getLogger(ConfigHotReloader.class);
    private static final long DEBOUNCE_MS = 500; // 防抖时间
    private static final long MIN_RELOAD_INTERVAL_MS = 1000; // 最小重载间隔

    private final WatchService watchService;
    private final ExecutorService executorService;
    private final Path configPath;
    private final ConfigLoader configLoader;
    private volatile boolean running;
    private volatile long lastReloadTime;
    private final AtomicLong pendingReloadCount;
    private Consumer<SyncJobConfig> configChangeListener;

    public ConfigHotReloader(Path configPath) throws IOException {
        this.configPath = configPath;
        this.watchService = FileSystems.getDefault().newWatchService();
        this.executorService = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "config-reloader");
            t.setDaemon(true);
            return t;
        });
        this.configLoader = new ConfigLoader();
        this.running = false;
        this.lastReloadTime = 0;
        this.pendingReloadCount = new AtomicLong(0);
    }

    /**
     * 启动监听
     */
    public void start() throws IOException {
        if (running) {
            LOG.warn("Config hot reloader is already running");
            return;
        }

        Path parentDir = configPath.getParent();
        if (parentDir == null) {
            parentDir = Paths.get(".");
        }

        parentDir.register(watchService,
                StandardWatchEventKinds.ENTRY_MODIFY,
                StandardWatchEventKinds.ENTRY_CREATE);

        running = true;
        executorService.submit(this::watchLoop);

        LOG.info("Config hot reloader started for: {}", configPath);
    }

    /**
     * 停止监听
     */
    public void stop() {
        if (!running) {
            return;
        }

        running = false;
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }

        try {
            watchService.close();
        } catch (IOException e) {
            LOG.warn("Failed to close watch service", e);
        }

        LOG.info("Config hot reloader stopped");
    }

    /**
     * 设置配置变更监听器
     */
    public void setConfigChangeListener(Consumer<SyncJobConfig> listener) {
        this.configChangeListener = listener;
    }

    /**
     * 监听循环
     */
    private void watchLoop() {
        while (running) {
            try {
                WatchKey key = watchService.poll(1, TimeUnit.SECONDS);
                if (key == null) {
                    continue;
                }

                for (WatchEvent<?> event : key.pollEvents()) {
                    WatchEvent.Kind<?> kind = event.kind();
                    Path changedFile = (Path) event.context();

                    if (changedFile != null && changedFile.endsWith(configPath.getFileName())) {
                        LOG.debug("Config file event: {} - {}", kind, changedFile);

                        // 增加待处理计数
                        pendingReloadCount.incrementAndGet();

                        // 防抖处理
                        Thread.sleep(DEBOUNCE_MS);

                        // 检查是否还有更多事件，如果有则继续等待
                        if (pendingReloadCount.decrementAndGet() > 0) {
                            continue;
                        }

                        // 触发重载
                        reloadConfig();
                    }
                }

                key.reset();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("Error in watch loop", e);
            }
        }
    }

    /**
     * 重载配置
     */
    private void reloadConfig() {
        try {
            // 检查重载间隔，避免过于频繁的重载
            long currentTime = System.currentTimeMillis();
            if (currentTime - lastReloadTime < MIN_RELOAD_INTERVAL_MS) {
                LOG.debug("Skipping reload, too soon since last reload");
                return;
            }
            lastReloadTime = currentTime;

            LOG.info("Reloading configuration from: {}", configPath);

            // 使用 ConfigLoader 加载新配置
            SyncJobConfig newConfig = configLoader.load(configPath.toString());

            if (newConfig == null) {
                LOG.error("Failed to reload configuration: loaded config is null");
                return;
            }

            // 验证配置
            if (!validateConfig(newConfig)) {
                LOG.error("Configuration validation failed, aborting reload");
                return;
            }

            LOG.info("Configuration reloaded successfully");

            // 通知监听器
            if (configChangeListener != null) {
                try {
                    configChangeListener.accept(newConfig);
                    LOG.info("Configuration change listener notified successfully");
                } catch (Exception e) {
                    LOG.error("Configuration change listener failed", e);
                }
            }

        } catch (ConfigLoadException e) {
            LOG.error("Failed to reload configuration: {}", e.getMessage(), e);
        } catch (Exception e) {
            LOG.error("Unexpected error during configuration reload", e);
        }
    }

    /**
     * 验证配置
     */
    private boolean validateConfig(SyncJobConfig config) {
        if (config.getSourceConfig() == null) {
            LOG.error("Validation failed: source config is null");
            return false;
        }
        if (config.getSinkConfig() == null) {
            LOG.error("Validation failed: sink config is null");
            return false;
        }

        // 验证必要字段
        if (config.getSourceConfig().getHostname() == null ||
                config.getSourceConfig().getHostname().isEmpty()) {
            LOG.error("Validation failed: source hostname is empty");
            return false;
        }

        if (config.getSinkConfig().getUrl() == null ||
                config.getSinkConfig().getUrl().isEmpty()) {
            LOG.error("Validation failed: sink URL is empty");
            return false;
        }

        return true;
    }

    /**
     * 检查是否正在运行
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * 获取上次重载时间
     */
    public long getLastReloadTime() {
        return lastReloadTime;
    }
}
