package com.example.flink.health;

/**
 * 健康检查指标接口
 */
public interface HealthIndicator {

    /**
     * 执行健康检查
     *
     * @return 健康检查结果
     */
    Health health();

    /**
     * 获取指标名称
     */
    default String getName() {
        return this.getClass().getSimpleName();
    }
}
