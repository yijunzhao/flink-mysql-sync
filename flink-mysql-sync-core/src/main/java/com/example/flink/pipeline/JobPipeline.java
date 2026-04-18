package com.example.flink.pipeline;

import com.example.flink.config.SyncJobConfig;
import com.example.flink.model.DataChangeEvent;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Job Pipeline 接口
 * 定义数据同步管道的构建流程
 */
public interface JobPipeline {

    /**
     * 构建完整的数据同步管道
     *
     * @param env    Flink 执行环境
     * @param config 同步任务配置
     * @return 构建好的数据流
     */
    DataStream<DataChangeEvent> build(StreamExecutionEnvironment env, SyncJobConfig config);

    /**
     * 获取 Pipeline 名称
     */
    String getName();

    /**
     * 获取 Pipeline 描述
     */
    default String getDescription() {
        return "Data synchronization pipeline";
    }
}
