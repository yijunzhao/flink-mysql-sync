package com.example.flink.ddl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * DDL 同步处理器
 * 支持事务管理和错误恢复
 */
public class DdlSyncHandler {
    private static final Logger LOG = LoggerFactory.getLogger(DdlSyncHandler.class);

    // 最大重试次数
    private static final int MAX_RETRIES = 3;
    // 重试延迟（毫秒）
    private static final long RETRY_DELAY_MS = 1000;

    /**
     * 处理 DDL 事件（带事务管理）
     *
     * @param connection 数据库连接
     * @param event      DDL 事件
     * @throws SQLException 执行异常
     */
    public void handleDdlEvent(Connection connection, DdlEvent event) throws SQLException {
        if (event == null || event.getDdlType() == null) {
            LOG.warn("Invalid DDL event");
            return;
        }

        LOG.info("Handling DDL event: {} for table {}.{}",
                event.getDdlType(), event.getDatabase(), event.getTable());

        // 保存原始自动提交状态
        boolean originalAutoCommit = connection.getAutoCommit();

        try {
            // 禁用自动提交，启用事务
            connection.setAutoCommit(false);

            // 执行 DDL
            executeDdlWithRetry(connection, event);

            // 提交事务
            connection.commit();
            LOG.info("DDL event committed successfully: {} for table {}.{}",
                    event.getDdlType(), event.getDatabase(), event.getTable());

        } catch (SQLException e) {
            // 回滚事务
            try {
                connection.rollback();
                LOG.warn("DDL transaction rolled back due to error", e);
            } catch (SQLException rollbackEx) {
                LOG.error("Failed to rollback DDL transaction", rollbackEx);
            }
            throw e;
        } finally {
            // 恢复原始自动提交状态
            try {
                connection.setAutoCommit(originalAutoCommit);
            } catch (SQLException e) {
                LOG.error("Failed to restore auto-commit state", e);
            }
        }
    }

    /**
     * 带重试机制的 DDL 执行
     */
    private void executeDdlWithRetry(Connection connection, DdlEvent event) throws SQLException {
        int attempts = 0;
        SQLException lastException = null;

        while (attempts < MAX_RETRIES) {
            attempts++;
            try {
                executeDdl(connection, event);
                return; // 成功执行，退出
            } catch (SQLException e) {
                lastException = e;
                LOG.warn("DDL execution failed (attempt {}/{}): {}",
                        attempts, MAX_RETRIES, e.getMessage());

                if (attempts < MAX_RETRIES) {
                    try {
                        Thread.sleep(RETRY_DELAY_MS * attempts); // 指数退避
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("DDL execution interrupted", ie);
                    }
                }
            }
        }

        // 所有重试都失败了
        throw new SQLException("DDL execution failed after " + MAX_RETRIES + " attempts", lastException);
    }

    /**
     * 执行 DDL 操作
     */
    private void executeDdl(Connection connection, DdlEvent event) throws SQLException {
        switch (event.getDdlType()) {
            case CREATE_TABLE:
                handleCreateTable(connection, event);
                break;
            case ALTER_TABLE:
                handleAlterTable(connection, event);
                break;
            case DROP_TABLE:
                handleDropTable(connection, event);
                break;
            case CREATE_INDEX:
                handleCreateIndex(connection, event);
                break;
            case DROP_INDEX:
                handleDropIndex(connection, event);
                break;
            case TRUNCATE_TABLE:
                handleTruncateTable(connection, event);
                break;
            case RENAME_TABLE:
                handleRenameTable(connection, event);
                break;
            default:
                LOG.warn("Unsupported DDL type: {}", event.getDdlType());
        }
    }

    /**
     * 处理 CREATE TABLE
     */
    private void handleCreateTable(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        DdlEvent.TableSchema schema = event.getNewSchema();

        if (schema == null || schema.getColumns() == null || schema.getColumns().isEmpty()) {
            LOG.warn("Cannot create table without schema: {}", tableName);
            return;
        }

        StringBuilder sql = new StringBuilder("CREATE TABLE IF NOT EXISTS ")
                .append(tableName)
                .append(" (");

        // 添加字段
        boolean first = true;
        for (DdlEvent.ColumnDefinition column : schema.getColumns().values()) {
            if (!first) {
                sql.append(", ");
            }
            sql.append(buildColumnDefinition(column));
            first = false;
        }

        // 添加主键
        if (schema.getPrimaryKey() != null) {
            sql.append(", PRIMARY KEY (").append(schema.getPrimaryKey()).append(")");
        }

        sql.append(")");

        // 添加表选项
        if (schema.getEngine() != null) {
            sql.append(" ENGINE=").append(schema.getEngine());
        }
        if (schema.getCharset() != null) {
            sql.append(" DEFAULT CHARSET=").append(schema.getCharset());
        }

        executeSql(connection, sql.toString());
        LOG.info("Table created: {}", tableName);

        // 创建索引（在表创建后）
        if (schema.getIndexes() != null) {
            for (DdlEvent.IndexDefinition index : schema.getIndexes().values()) {
                if (!"PRIMARY".equals(index.getType())) {
                    createIndex(connection, tableName, index);
                }
            }
        }
    }

    /**
     * 处理 ALTER TABLE（带事务管理）
     */
    private void handleAlterTable(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        DdlEvent.TableSchema oldSchema = event.getOldSchema();
        DdlEvent.TableSchema newSchema = event.getNewSchema();

        if (newSchema == null || oldSchema == null) {
            LOG.warn("Cannot alter table without both old and new schema: {}", tableName);
            return;
        }

        Map<String, DdlEvent.ColumnDefinition> oldColumns = oldSchema.getColumns();
        Map<String, DdlEvent.ColumnDefinition> newColumns = newSchema.getColumns();

        // 收集所有 ALTER 语句
        List<String> alterStatements = new ArrayList<>();

        // 添加新字段
        for (Map.Entry<String, DdlEvent.ColumnDefinition> entry : newColumns.entrySet()) {
            String columnName = entry.getKey();
            DdlEvent.ColumnDefinition newColumn = entry.getValue();

            if (!oldColumns.containsKey(columnName)) {
                alterStatements.add(String.format("ADD COLUMN %s", buildColumnDefinition(newColumn)));
                LOG.debug("Adding column: {}.{}", tableName, columnName);
            } else {
                // 检查字段变更
                DdlEvent.ColumnDefinition oldColumn = oldColumns.get(columnName);
                if (isColumnChanged(oldColumn, newColumn)) {
                    alterStatements.add(String.format("MODIFY COLUMN %s", buildColumnDefinition(newColumn)));
                    LOG.debug("Modifying column: {}.{}", tableName, columnName);
                }
            }
        }

        // 删除字段
        for (String columnName : oldColumns.keySet()) {
            if (!newColumns.containsKey(columnName)) {
                alterStatements.add(String.format("DROP COLUMN %s", columnName));
                LOG.debug("Dropping column: {}.{}", tableName, columnName);
            }
        }

        // 批量执行 ALTER 语句（MySQL 支持在一个 ALTER TABLE 中执行多个操作）
        if (!alterStatements.isEmpty()) {
            // 将多个操作合并为一个 ALTER TABLE 语句
            StringBuilder sql = new StringBuilder("ALTER TABLE ").append(tableName).append(" ");
            for (int i = 0; i < alterStatements.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(alterStatements.get(i));
            }

            executeSql(connection, sql.toString());
            LOG.info("Table altered: {} ({} operations)", tableName, alterStatements.size());
        }
    }

    /**
     * 处理 DROP TABLE
     */
    private void handleDropTable(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        String sql = String.format("DROP TABLE IF EXISTS %s", tableName);
        executeSql(connection, sql);
        LOG.info("Table dropped: {}", tableName);
    }

    /**
     * 处理 CREATE INDEX
     */
    private void handleCreateIndex(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        DdlEvent.TableSchema schema = event.getNewSchema();

        if (schema == null || schema.getIndexes() == null) {
            return;
        }

        for (DdlEvent.IndexDefinition index : schema.getIndexes().values()) {
            if ("PRIMARY".equals(index.getType())) {
                continue; // 主键在 CREATE TABLE 时已处理
            }
            createIndex(connection, tableName, index);
        }
    }

    /**
     * 创建索引
     */
    private void createIndex(Connection connection, String tableName,
                              DdlEvent.IndexDefinition index) throws SQLException {
        String indexType = "UNIQUE".equals(index.getType()) ? "UNIQUE INDEX" : "INDEX";
        String columns = String.join(", ", index.getColumns());
        String sql = String.format("CREATE %s %s ON %s (%s)",
                indexType, index.getName(), tableName, columns);

        executeSql(connection, sql);
        LOG.info("Index created: {} on {}", index.getName(), tableName);
    }

    /**
     * 处理 DROP INDEX
     */
    private void handleDropIndex(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        DdlEvent.TableSchema oldSchema = event.getOldSchema();

        if (oldSchema == null || oldSchema.getIndexes() == null) {
            return;
        }

        for (String indexName : oldSchema.getIndexes().keySet()) {
            String sql = String.format("DROP INDEX %s ON %s", indexName, tableName);
            executeSql(connection, sql);
            LOG.info("Index dropped: {} from {}", indexName, tableName);
        }
    }

    /**
     * 处理 TRUNCATE TABLE
     */
    private void handleTruncateTable(Connection connection, DdlEvent event) throws SQLException {
        String tableName = event.getTable();
        String sql = String.format("TRUNCATE TABLE %s", tableName);
        executeSql(connection, sql);
        LOG.info("Table truncated: {}", tableName);
    }

    /**
     * 处理 RENAME TABLE
     */
    private void handleRenameTable(Connection connection, DdlEvent event) throws SQLException {
        String oldTableName = event.getTable();
        String newTableName = event.getNewSchema() != null ? event.getNewSchema().getTableName() : null;

        if (newTableName == null) {
            LOG.warn("Cannot rename table without new name");
            return;
        }

        String sql = String.format("RENAME TABLE %s TO %s", oldTableName, newTableName);
        executeSql(connection, sql);
        LOG.info("Table renamed: {} -> {}", oldTableName, newTableName);
    }

    /**
     * 构建字段定义 SQL
     */
    private String buildColumnDefinition(DdlEvent.ColumnDefinition column) {
        StringBuilder sb = new StringBuilder();
        sb.append(column.getName()).append(" ");

        // 数据类型
        sb.append(column.getType());
        if (column.getLength() != null) {
            sb.append("(").append(column.getLength());
            if (column.getPrecision() != null) {
                sb.append(",").append(column.getPrecision());
            }
            sb.append(")");
        }

        // 字符集
        if (column.getCharset() != null) {
            sb.append(" CHARACTER SET ").append(column.getCharset());
        }

        // 排序规则
        if (column.getCollation() != null) {
            sb.append(" COLLATE ").append(column.getCollation());
        }

        // 是否可空
        if (!column.isNullable()) {
            sb.append(" NOT NULL");
        }

        // 默认值
        if (column.getDefaultValue() != null) {
            sb.append(" DEFAULT ").append(column.getDefaultValue());
        }

        // 自增
        if (column.isAutoIncrement()) {
            sb.append(" AUTO_INCREMENT");
        }

        // 注释
        if (column.getComment() != null) {
            sb.append(" COMMENT '").append(column.getComment()).append("'");
        }

        return sb.toString();
    }

    /**
     * 判断字段是否变更
     */
    private boolean isColumnChanged(DdlEvent.ColumnDefinition oldCol, DdlEvent.ColumnDefinition newCol) {
        if (!oldCol.getType().equals(newCol.getType())) {
            return true;
        }
        if (oldCol.isNullable() != newCol.isNullable()) {
            return true;
        }
        if (oldCol.isAutoIncrement() != newCol.isAutoIncrement()) {
            return true;
        }
        if (oldCol.getLength() != null && !oldCol.getLength().equals(newCol.getLength())) {
            return true;
        }
        if (oldCol.getDefaultValue() != null && !oldCol.getDefaultValue().equals(newCol.getDefaultValue())) {
            return true;
        }
        return false;
    }

    /**
     * 执行 SQL
     */
    private void executeSql(Connection connection, String sql) throws SQLException {
        LOG.debug("Executing SQL: {}", sql);
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql);
        }
    }
}
