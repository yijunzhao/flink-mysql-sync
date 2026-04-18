package com.example.flink.sink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 自适应批量策略
 * 根据写入延迟动态调整批大小
 *
 * 线程安全实现：使用 ReadWriteLock 保护批大小调整
 */
public class AdaptiveBatchStrategy implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AdaptiveBatchStrategy.class);

    // 批大小范围
    private final int minBatchSize;
    private final int maxBatchSize;
    private final int initialBatchSize;

    // 延迟阈值（毫秒）
    private final long lowLatencyThreshold;
    private final long highLatencyThreshold;

    // 调整步长
    private final int adjustmentStep;

    // 当前批大小 - 使用 volatile 保证可见性
    private volatile int currentBatchSize;
    private final ReadWriteLock batchSizeLock = new ReentrantReadWriteLock();

    // 统计信息 - 使用原子类保证线程安全
    private final AtomicLong totalFlushCount = new AtomicLong(0);
    private final AtomicLong totalLatencySum = new AtomicLong(0);

    public AdaptiveBatchStrategy(int minBatchSize, int maxBatchSize, int initialBatchSize,
                                  long lowLatencyThreshold, long highLatencyThreshold) {
        this.minBatchSize = Math.max(1, minBatchSize);
        this.maxBatchSize = Math.max(this.minBatchSize, maxBatchSize);
        this.initialBatchSize = Math.max(this.minBatchSize, Math.min(initialBatchSize, this.maxBatchSize));
        this.lowLatencyThreshold = lowLatencyThreshold;
        this.highLatencyThreshold = highLatencyThreshold;
        this.adjustmentStep = Math.max(1, (maxBatchSize - minBatchSize) / 10);

        this.currentBatchSize = this.initialBatchSize;

        LOG.info("AdaptiveBatchStrategy initialized: min={}, max={}, initial={}, lowThreshold={}, highThreshold={}",
                this.minBatchSize, this.maxBatchSize, this.currentBatchSize,
                this.lowLatencyThreshold, this.highLatencyThreshold);
    }

    /**
     * 记录一次刷新操作的延迟（线程安全）
     */
    public void recordFlush(long latencyMs, int batchSize) {
        totalFlushCount.incrementAndGet();
        totalLatencySum.addAndGet(latencyMs);

        // 每10次刷新调整一次
        if (totalFlushCount.get() % 10 == 0) {
            adjustBatchSize();
        }
    }

    /**
     * 获取当前批大小（线程安全）
     */
    public int getCurrentBatchSize() {
        batchSizeLock.readLock().lock();
        try {
            return currentBatchSize;
        } finally {
            batchSizeLock.readLock().unlock();
        }
    }

    /**
     * 调整批大小（线程安全）
     */
    private void adjustBatchSize() {
        long flushCount = totalFlushCount.get();
        if (flushCount == 0) {
            return;
        }

        long avgLatency = totalLatencySum.get() / flushCount;

        batchSizeLock.writeLock().lock();
        try {
            int oldBatchSize = currentBatchSize;

            if (avgLatency < lowLatencyThreshold) {
                // 延迟低，可以增加批大小
                currentBatchSize = Math.min(maxBatchSize, currentBatchSize + adjustmentStep);
            } else if (avgLatency > highLatencyThreshold) {
                // 延迟高，需要减小批大小
                currentBatchSize = Math.max(minBatchSize, currentBatchSize - adjustmentStep);
            }

            if (oldBatchSize != currentBatchSize) {
                LOG.info("Batch size adjusted: {} -> {} (avgLatency={}ms)",
                        oldBatchSize, currentBatchSize, avgLatency);
            }
        } finally {
            batchSizeLock.writeLock().unlock();
        }

        // 重置统计
        totalFlushCount.set(0);
        totalLatencySum.set(0);
    }

    /**
     * 获取平均延迟
     */
    public long getAverageLatency() {
        long count = totalFlushCount.get();
        return count > 0 ? totalLatencySum.get() / count : 0;
    }

    /**
     * 重置策略（线程安全）
     */
    public void reset() {
        batchSizeLock.writeLock().lock();
        try {
            currentBatchSize = initialBatchSize;
        } finally {
            batchSizeLock.writeLock().unlock();
        }
        totalFlushCount.set(0);
        totalLatencySum.set(0);
        LOG.info("AdaptiveBatchStrategy reset to initial batch size: {}", currentBatchSize);
    }

    /**
     * 创建默认策略
     */
    public static AdaptiveBatchStrategy defaultStrategy() {
        return new AdaptiveBatchStrategy(
                100,      // minBatchSize
                5000,     // maxBatchSize
                1000,     // initialBatchSize
                50,       // lowLatencyThreshold (ms)
                500       // highLatencyThreshold (ms)
        );
    }
}
