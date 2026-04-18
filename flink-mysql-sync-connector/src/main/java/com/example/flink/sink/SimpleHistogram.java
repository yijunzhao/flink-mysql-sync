package com.example.flink.sink;

import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.HistogramStatistics;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 简单的 Histogram 实现 - 线程安全版本
 * 用于 Flink Metrics
 */
public class SimpleHistogram implements Histogram, Serializable {
    private static final long serialVersionUID = 1L;

    private final LongAdder count = new LongAdder();
    private final LongAdder sum = new LongAdder();
    private final AtomicLong min = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong max = new AtomicLong(Long.MIN_VALUE);

    @Override
    public void update(long value) {
        count.increment();
        sum.add(value);

        // 更新最小值
        long currentMin;
        do {
            currentMin = min.get();
            if (value >= currentMin) break;
        } while (!min.compareAndSet(currentMin, value));

        // 更新最大值
        long currentMax;
        do {
            currentMax = max.get();
            if (value <= currentMax) break;
        } while (!max.compareAndSet(currentMax, value));
    }

    @Override
    public long getCount() {
        return count.sum();
    }

    @Override
    public HistogramStatistics getStatistics() {
        return new SimpleHistogramStatistics(
                count.sum(),
                sum.sum(),
                min.get(),
                max.get()
        );
    }

    /**
     * 简单的 HistogramStatistics 实现
     */
    private static class SimpleHistogramStatistics extends HistogramStatistics {
        private final long count;
        private final long sum;
        private final long min;
        private final long max;

        SimpleHistogramStatistics(long count, long sum, long min, long max) {
            this.count = count;
            this.sum = sum;
            this.min = min == Long.MAX_VALUE ? 0 : min;
            this.max = max == Long.MIN_VALUE ? 0 : max;
        }

        @Override
        public double getQuantile(double quantile) {
            // 简单实现，返回平均值
            return getMean();
        }

        @Override
        public long[] getValues() {
            return new long[0];
        }

        @Override
        public int size() {
            return (int) count;
        }

        @Override
        public double getMean() {
            return count > 0 ? (double) sum / count : 0;
        }

        @Override
        public double getStdDev() {
            return 0;
        }

        @Override
        public long getMax() {
            return max;
        }

        @Override
        public long getMin() {
            return min;
        }
    }
}
