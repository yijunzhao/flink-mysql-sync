package com.example.flink.health;

import lombok.Data;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 健康状态
 */
@Data
public class HealthStatus implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Status status;
    private final Map<String, Health> details;

    public HealthStatus(Status status, Map<String, Health> details) {
        this.status = status;
        this.details = details != null ? details : new HashMap<>();
    }

    /**
     * 状态枚举
     */
    public enum Status {
        UP, DOWN, UNKNOWN
    }

    /**
     * 是否健康
     */
    public boolean isHealthy() {
        return status == Status.UP;
    }

    /**
     * 创建 Builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 创建 UP 状态
     */
    public static HealthStatus up() {
        return new HealthStatus(Status.UP, null);
    }

    /**
     * 创建 DOWN 状态
     */
    public static HealthStatus down() {
        return new HealthStatus(Status.DOWN, null);
    }

    /**
     * Builder 类
     */
    public static class Builder {
        private Status status = Status.UNKNOWN;
        private final Map<String, Health> details = new HashMap<>();

        public Builder up() {
            this.status = Status.UP;
            return this;
        }

        public Builder down() {
            this.status = Status.DOWN;
            return this;
        }

        public Builder unknown() {
            this.status = Status.UNKNOWN;
            return this;
        }

        public Builder withDetail(String key, Health health) {
            this.details.put(key, health);
            return this;
        }

        public HealthStatus build() {
            return new HealthStatus(status, details);
        }
    }
}
