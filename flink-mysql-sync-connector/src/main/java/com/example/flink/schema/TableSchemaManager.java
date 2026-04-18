package com.example.flink.schema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;

/**
 * 表结构管理器
 */
public class TableSchemaManager {
    private static final Logger LOG = LoggerFactory.getLogger(TableSchemaManager.class);

    private final String jdbcUrl;
    private final String username;
    private final String password;

    public TableSchemaManager(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    /**
     * 获取表结构信息
     */
    public Map<String, ColumnInfo> getTableSchema(String tableName) throws SQLException {
        Map<String, ColumnInfo> columns = new HashMap<>();

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
            DatabaseMetaData metaData = connection.getMetaData();
            String catalog = connection.getCatalog();

            // 获取列信息
            try (ResultSet rs = metaData.getColumns(catalog, null, tableName, null)) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    String dataType = rs.getString("TYPE_NAME");
                    int columnSize = rs.getInt("COLUMN_SIZE");
                    boolean nullable = rs.getInt("NULLABLE") == DatabaseMetaData.columnNullable;

                    columns.put(columnName, new ColumnInfo(columnName, dataType, columnSize, nullable));
                }
            }

            // 获取主键信息
            try (ResultSet rs = metaData.getPrimaryKeys(catalog, null, tableName)) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    if (columns.containsKey(columnName)) {
                        columns.get(columnName).setPrimaryKey(true);
                    }
                }
            }
        }

        LOG.info("Loaded schema for table {}: {} columns", tableName, columns.size());
        return columns;
    }

    /**
     * 检查表是否存在
     */
    public boolean tableExists(String tableName) throws SQLException {
        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
            DatabaseMetaData metaData = connection.getMetaData();
            String catalog = connection.getCatalog();

            try (ResultSet rs = metaData.getTables(catalog, null, tableName, null)) {
                return rs.next();
            }
        }
    }

    /**
     * 创建目标表（基于源表结构）
     */
    public void createTable(String sourceTable, String targetTable) throws SQLException {
        Map<String, ColumnInfo> schema = getTableSchema(sourceTable);

        StringBuilder sql = new StringBuilder("CREATE TABLE IF NOT EXISTS ")
                .append(targetTable)
                .append(" (");

        boolean first = true;
        String primaryKey = null;

        for (ColumnInfo column : schema.values()) {
            if (!first) {
                sql.append(", ");
            }
            sql.append(column.getName())
                    .append(" ")
                    .append(column.getDataType());

            if (column.getSize() > 0) {
                sql.append("(").append(column.getSize()).append(")");
            }

            if (!column.isNullable()) {
                sql.append(" NOT NULL");
            }

            if (column.isPrimaryKey()) {
                primaryKey = column.getName();
            }

            first = false;
        }

        if (primaryKey != null) {
            sql.append(", PRIMARY KEY (").append(primaryKey).append(")");
        }

        sql.append(")");

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
             Statement stmt = connection.createStatement()) {
            stmt.execute(sql.toString());
            LOG.info("Created table: {}", targetTable);
        }
    }

    /**
     * 列信息
     */
    public static class ColumnInfo {
        private final String name;
        private final String dataType;
        private final int size;
        private final boolean nullable;
        private boolean primaryKey;

        public ColumnInfo(String name, String dataType, int size, boolean nullable) {
            this.name = name;
            this.dataType = dataType;
            this.size = size;
            this.nullable = nullable;
            this.primaryKey = false;
        }

        public String getName() {
            return name;
        }

        public String getDataType() {
            return dataType;
        }

        public int getSize() {
            return size;
        }

        public boolean isNullable() {
            return nullable;
        }

        public boolean isPrimaryKey() {
            return primaryKey;
        }

        public void setPrimaryKey(boolean primaryKey) {
            this.primaryKey = primaryKey;
        }
    }
}
