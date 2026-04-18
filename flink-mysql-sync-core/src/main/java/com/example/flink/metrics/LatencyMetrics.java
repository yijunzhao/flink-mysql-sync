package com.example.flink.metrics;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

/**
 * 延迟监控指标
 */
public class LatencyMetrics {
    private static final Logger LOG = LoggerFactory.getLogger(LatencyMetrics.class);

    /**
     * 延迟测量函数
     */
    public static class LatencyMeasureFunction<T> extends RichMapFunction<T, T> {
        private static final long serialVersionUID = 1L;

        private final TimestampExtractor<T> extractor;
        private transient long totalLatency;
        private transient long recordCount;

        public LatencyMeasureFunction(TimestampExtractor<T> extractor) {
            this.extractor = extractor;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            this.totalLatency = 0;
            this.recordCount = 0;
        }

        @Override
        public T map(T record) throws Exception {
            Long eventTime = extractor.extract(record);
            if (eventTime != null) {
                long latency = System.currentTimeMillis() - eventTime;
                totalLatency += latency;
                recordCount++;

                // 每1000条记录输出一次平均延迟
                if (recordCount % 1000 == 0) {
                    long avgLatency = totalLatency / recordCount;
                    LOG.info("Average latency: {} ms, Total records: {}", avgLatency, recordCount);
                }
            }
            return record;
        }
    }

    /**
     * 时间戳提取器接口
     */
    public interface TimestampExtractor<T> extends Serializable {
        Long extract(T record);
    }
}
