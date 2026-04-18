package com.example.flink.health;

import lombok.Data;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 健康检查结果
 */
@Data
public class Health implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Status status;
    private final Map<String, Object> details;

    public Health(Status status, Map<String, Object> details) {
        this.status = status;
        this.details = details != null ? details : new HashMap<>();
    }

    /**
     * 状态枚举
     */
    public enum Status {
        UP, DOWN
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
    public static Health up() {
        return new Health(Status.UP, null);
    }

    /**
     * 创建 DOWN 状态
     */
    public static Health down() {
        return new Health(Status.DOWN, null);
    }

    /**
     * Builder 类
     */
    public static class Builder {
        private Status status = Status.UP;
        private final Map<String, Object> details = new HashMap<>();

        public Builder up() {
            this.status = Status.UP;
            return this;
        }

        public Builder down() {
            this.status = Status.DOWN;
            return this;
        }

        public Builder withDetail(String key, Object value) {
            this.details.put(key, value);
            return this;
        }

        public Health build() {
            return new Health(status, details);
        }
    }
}
