package com.example.flink.pipeline;

import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Source 构建器接口
 */
public interface SourceBuilder {

    /**
     * 构建 Source 数据流
     *
     * @param env    Flink 执行环境
     * @param config 同步任务配置
     * @return Source 数据流
     */
    DataStream<DataChangeEvent> buildSource(StreamExecutionEnvironment env, SyncJobConfig config);

    /**
     * 获取 Source 类型
     */
    String getSourceType();
}
