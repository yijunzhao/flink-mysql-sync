package com.example.flink.pipeline;

import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Sink 构建器接口
 */
public interface SinkBuilder {

    /**
     * 构建 Sink
     *
     * @param stream 输入数据流
     * @param config 同步任务配置
     */
    void buildSink(DataStream<DataChangeEvent> stream, SyncJobConfig config);

    /**
     * 获取 Sink 类型
     */
    String getSinkType();
}
