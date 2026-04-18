package com.example.flink.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.Map;

/**
 * 数据变更事件
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DataChangeEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    /** 数据库名 */
    private String database;

    /** 表名 */
    private String table;

    /** 变更类型: INSERT, UPDATE, DELETE */
    private ChangeType changeType;

    /** 变更前的数据 (UPDATE/DELETE时有值) */
    private Map<String, Object> before;

    /** 变更后的数据 (INSERT/UPDATE时有值) */
    private Map<String, Object> after;

    /** 主键值 */
    private Map<String, Object> primaryKey;

    /** 时间戳 */
    private Long tsMs;

    /** 源位置信息 */
    private SourcePosition sourcePosition;

    public enum ChangeType {
        INSERT, UPDATE, DELETE
    }
}
