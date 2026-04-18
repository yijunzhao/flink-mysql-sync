package com.example.flink.config;

import lombok.Builder;
import lombok.Data;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 表映射配置
 * 支持源表到目标表的多对多映射
 */
@Data
@Builder
public class TableMapping implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 源数据库名
     */
    private String sourceDatabase;

    /**
     * 源表名（支持通配符 *）
     */
    private String sourceTable;

    /**
     * 目标数据库名
     */
    private String targetDatabase;

    /**
     * 目标表名
     * 支持变量替换：${db}, ${table}
     */
    private String targetTable;

    /**
     * 字段映射
     */
    private Map<String, String> fieldMapping;

    /**
     * 包含字段（白名单）
     */
    private List<String> includeFields;

    /**
     * 排除字段（黑名单）
     */
    private List<String> excludeFields;

    /**
     * 主键字段名
     */
    private String primaryKey;

    /**
     * 是否启用 DDL 同步
     */
    private boolean enableDdlSync;

    /**
     * 自定义过滤条件
     */
    private Map<String, String> filterConditions;

    /**
     * 获取目标表完整名
     */
    public String getTargetTableFullName() {
        String table = targetTable != null ? targetTable : sourceTable;
        // 替换变量
        table = table.replace("${db}", sourceDatabase != null ? sourceDatabase : "");
        table = table.replace("${table}", sourceTable != null ? sourceTable : "");

        if (targetDatabase != null && !targetDatabase.isEmpty()) {
            return targetDatabase + "." + table;
        }
        return table;
    }

    /**
     * 匹配源表
     *
     * @param database 数据库名
     * @param table    表名
     * @return 是否匹配
     */
    public boolean matches(String database, String table) {
        boolean dbMatch = sourceDatabase == null ||
                sourceDatabase.equals(database) ||
                sourceDatabase.equals("*");
        boolean tableMatch = sourceTable == null ||
                sourceTable.equals(table) ||
                sourceTable.equals("*") ||
                matchesWildcard(sourceTable, table);
        return dbMatch && tableMatch;
    }

    /**
     * 通配符匹配
     */
    private boolean matchesWildcard(String pattern, String value) {
        if (pattern == null || value == null) {
            return false;
        }
        // 简单通配符支持：prefix* 或 *suffix
        if (pattern.endsWith("*")) {
            String prefix = pattern.substring(0, pattern.length() - 1);
            return value.startsWith(prefix);
        }
        if (pattern.startsWith("*")) {
            String suffix = pattern.substring(1);
            return value.endsWith(suffix);
        }
        return pattern.equals(value);
    }
}
