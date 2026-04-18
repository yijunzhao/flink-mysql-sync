package com.example.flink.exception;

import com.example.flink.model.DataChangeEvent;
import lombok.Getter;

/**
 * 同步异常
 */
@Getter
public class SyncException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final ErrorCode errorCode;
    private final boolean recoverable;
    private final DataChangeEvent event;

    public SyncException(ErrorCode errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
        this.recoverable = errorCode.isRecoverable();
        this.event = null;
    }

    public SyncException(ErrorCode errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.recoverable = errorCode.isRecoverable();
        this.event = null;
    }

    public SyncException(ErrorCode errorCode, String message, DataChangeEvent event) {
        super(message);
        this.errorCode = errorCode;
        this.recoverable = errorCode.isRecoverable();
        this.event = event;
    }

    public SyncException(ErrorCode errorCode, String message, DataChangeEvent event, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.recoverable = errorCode.isRecoverable();
        this.event = event;
    }

    /**
     * 错误代码枚举
     */
    public enum ErrorCode {
        // 配置错误
        CONFIG_ERROR(false),
        CONFIG_VALIDATION_ERROR(false),

        // 连接错误
        SOURCE_CONNECTION_ERROR(true),
        SINK_CONNECTION_ERROR(true),

        // 数据错误
        DATA_PARSE_ERROR(false),
        DATA_VALIDATION_ERROR(false),
        DATA_TYPE_MISMATCH(false),

        // 处理错误
        PROCESSING_ERROR(true),
        SERIALIZATION_ERROR(false),
        DESERIALIZATION_ERROR(false),

        // 存储错误
        WRITE_ERROR(true),
        READ_ERROR(true),

        // 系统错误
        SYSTEM_ERROR(true),
        TIMEOUT_ERROR(true),
        RESOURCE_EXHAUSTED(true);

        private final boolean recoverable;

        ErrorCode(boolean recoverable) {
            this.recoverable = recoverable;
        }

        public boolean isRecoverable() {
            return recoverable;
        }
    }

    @Override
    public String toString() {
        return String.format("SyncException[code=%s, recoverable=%s, message=%s]",
                errorCode, recoverable, getMessage());
    }
}
