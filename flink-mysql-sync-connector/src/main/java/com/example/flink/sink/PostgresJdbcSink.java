package com.example.flink.sink;

import com.example.flink.config.SinkConfig;
import com.example.flink.model.DataChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * PostgreSQL JDBC Sink
 * 针对 PostgreSQL 的 UPSERT 语法优化
 */
public class PostgresJdbcSink extends AbstractJdbcSink<DataChangeEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(PostgresJdbcSink.class);
    private static final long serialVersionUID = 1L;

    private final List<String> fieldNames;
    private final String primaryKey;

    public PostgresJdbcSink(SinkConfig sinkConfig, List<String> fieldNames, String primaryKey) {
        this(sinkConfig, fieldNames, primaryKey, true);
    }

    public PostgresJdbcSink(SinkConfig sinkConfig, List<String> fieldNames,
                            String primaryKey, boolean adaptiveBatchEnabled) {
        super(sinkConfig, adaptiveBatchEnabled);
        this.fieldNames = fieldNames;
        this.primaryKey = primaryKey;
    }

    @Override
    protected void executeBatchUpsert(Connection connection, List<DataChangeEvent> events,
                                      String tableName, List<String> fieldNames,
                                      String primaryKey) throws SQLException {
        if (events.isEmpty()) {
            return;
        }

        // PostgreSQL 使用 ON CONFLICT 语法实现 UPSERT
        StringBuilder sql = new StringBuilder("INSERT INTO ")
                .append(tableName)
                .append(" (");

        // 字段列表
        for (int i = 0; i < fieldNames.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append(fieldNames.get(i));
        }

        sql.append(") VALUES (");

        // 占位符
        for (int i = 0; i < fieldNames.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("?");
        }

        sql.append(") ON CONFLICT (").append(primaryKey).append(") DO UPDATE SET ");

        // 更新字段（排除主键）
        boolean first = true;
        for (String field : fieldNames) {
            if (field.equals(primaryKey)) continue;
            if (!first) sql.append(", ");
            sql.append(field).append(" = EXCLUDED.").append(field);
            first = false;
        }

        try (var stmt = connection.prepareStatement(sql.toString())) {
            for (DataChangeEvent event : events) {
                var data = event.getAfter();
                if (data == null) continue;

                for (int i = 0; i < fieldNames.size(); i++) {
                    stmt.setObject(i + 1, data.get(fieldNames.get(i)));
                }
                stmt.addBatch();
            }
            stmt.executeBatch();
        }

        LOG.debug("Executed PostgreSQL UPSERT for {} records", events.size());
    }
}
