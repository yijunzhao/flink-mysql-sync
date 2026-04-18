package com.example.flink.ddl;

import lombok.Builder;
import lombok.Data;

import java.io.Serializable;
import java.util.Map;

/**
 * DDL 事件
 */
@Data
@Builder
public class DdlEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * DDL 类型
     */
    public enum DdlType {
        CREATE_TABLE,
        ALTER_TABLE,
        DROP_TABLE,
        CREATE_INDEX,
        DROP_INDEX,
        TRUNCATE_TABLE,
        RENAME_TABLE
    }

    /** 数据库名 */
    private String database;

    /** 表名 */
    private String table;

    /** DDL 类型 */
    private DdlType ddlType;

    /** DDL SQL 语句 */
    private String sql;

    /** 变更前的表结构（ALTER 时使用） */
    private TableSchema oldSchema;

    /** 变更后的表结构 */
    private TableSchema newSchema;

    /** 时间戳 */
    private Long tsMs;

    /**
     * 表结构定义
     */
    @Data
    @Builder
    public static class TableSchema implements Serializable {
        private static final long serialVersionUID = 1L;

        /** 表名 */
        private String tableName;

        /** 字段定义 */
        private Map<String, ColumnDefinition> columns;

        /** 主键 */
        private String primaryKey;

        /** 索引 */
        private Map<String, IndexDefinition> indexes;

        /** 存储引擎 */
        private String engine;

        /** 字符集 */
        private String charset;
    }

    /**
     * 字段定义
     */
    @Data
    @Builder
    public static class ColumnDefinition implements Serializable {
        private static final long serialVersionUID = 1L;

        /** 字段名 */
        private String name;

        /** 数据类型 */
        private String type;

        /** 是否可空 */
        private boolean nullable;

        /** 默认值 */
        private String defaultValue;

        /** 注释 */
        private String comment;

        /** 长度（VARCHAR 等） */
        private Integer length;

        /** 精度（DECIMAL 等） */
        private Integer precision;

        /** 小数位（DECIMAL 等） */
        private Integer scale;

        /** 是否自增 */
        private boolean autoIncrement;

        /** 字符集 */
        private String charset;

        /** 排序规则 */
        private String collation;
    }

    /**
     * 索引定义
     */
    @Data
    @Builder
    public static class IndexDefinition implements Serializable {
        private static final long serialVersionUID = 1L;

        /** 索引名 */
        private String name;

        /** 索引类型：PRIMARY, UNIQUE, INDEX */
        private String type;

        /** 索引字段 */
        private java.util.List<String> columns;
    }
}
