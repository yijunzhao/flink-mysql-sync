package com.example.flink.router;

import com.example.flink.config.TableMapping;
import com.example.flink.model.DataChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 表路由器
 * 根据源表路由到目标表，支持路由缓存提升性能
 */
public class TableRouter implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(TableRouter.class);

    // 路由缓存大小限制
    private static final int MAX_CACHE_SIZE = 1000;

    private final List<TableMapping> tableMappings;

    // 路由缓存: database.table -> targetTable
    private transient Map<String, String> routeCache;

    public TableRouter(List<TableMapping> tableMappings) {
        this.tableMappings = tableMappings != null ? tableMappings : new ArrayList<>();
    }

    /**
     * 初始化缓存（在 open 方法中调用）
     */
    public void initialize() {
        this.routeCache = new ConcurrentHashMap<>();
        LOG.info("TableRouter initialized with cache, mappings: {}", tableMappings.size());
    }

    /**
     * 路由事件到目标表
     *
     * @param event 数据变更事件
     * @return 路由后的目标表名，如果没有匹配返回 null
     */
    public String route(DataChangeEvent event) {
        if (tableMappings.isEmpty()) {
            // 如果没有配置映射，返回原表名
            return event.getTable();
        }

        String database = event.getDatabase();
        String table = event.getTable();
        String cacheKey = database + "." + table;

        // 先检查缓存
        if (routeCache != null) {
            String cachedResult = routeCache.get(cacheKey);
            if (cachedResult != null) {
                LOG.trace("Cache hit for routing: {}.{}", database, table);
                return cachedResult;
            }
        }

        // 缓存未命中，执行路由逻辑
        String targetTable = null;
        for (TableMapping mapping : tableMappings) {
            if (mapping.matches(database, table)) {
                targetTable = mapping.getTargetTableFullName();
                LOG.debug("Routed {}.{} -> {}", database, table, targetTable);
                break;
            }
        }

        if (targetTable == null) {
            LOG.warn("No routing rule found for {}.{}", database, table);
        }

        // 写入缓存（包括 null 结果，避免重复查找）
        if (routeCache != null && routeCache.size() < MAX_CACHE_SIZE) {
            routeCache.put(cacheKey, targetTable);
        }

        return targetTable;
    }

    /**
     * 根据源表获取目标表（带缓存）
     *
     * @param database 数据库名
     * @param table    表名
     * @return 目标表名
     */
    public String getTargetTable(String database, String table) {
        String cacheKey = database + "." + table;

        // 检查缓存
        if (routeCache != null) {
            String cached = routeCache.get(cacheKey);
            if (cached != null) {
                return cached;
            }
        }

        // 执行查找
        for (TableMapping mapping : tableMappings) {
            if (mapping.matches(database, table)) {
                String targetTable = mapping.getTargetTableFullName();

                // 缓存结果
                if (routeCache != null && routeCache.size() < MAX_CACHE_SIZE) {
                    routeCache.put(cacheKey, targetTable);
                }

                return targetTable;
            }
        }

        return null;
    }

    /**
     * 获取匹配的表映射
     *
     * @param database 数据库名
     * @param table    表名
     * @return 表映射配置
     */
    public TableMapping getMapping(String database, String table) {
        for (TableMapping mapping : tableMappings) {
            if (mapping.matches(database, table)) {
                return mapping;
            }
        }
        return null;
    }

    /**
     * 根据目标表名获取表映射
     *
     * @param targetTable 目标表名
     * @return 表映射配置
     */
    public TableMapping getMappingByTargetTable(String targetTable) {
        for (TableMapping mapping : tableMappings) {
            if (targetTable.equals(mapping.getTargetTableFullName())) {
                return mapping;
            }
        }
        return null;
    }

    /**
     * 添加表映射
     */
    public void addMapping(TableMapping mapping) {
        tableMappings.add(mapping);
        // 清除缓存，因为映射发生了变化
        if (routeCache != null) {
            routeCache.clear();
        }
    }

    /**
     * 检查是否有配置
     */
    public boolean hasMappings() {
        return !tableMappings.isEmpty();
    }

    /**
     * 清除路由缓存
     */
    public void clearCache() {
        if (routeCache != null) {
            routeCache.clear();
            LOG.info("Route cache cleared");
        }
    }

    /**
     * 获取缓存大小
     */
    public int getCacheSize() {
        return routeCache != null ? routeCache.size() : 0;
    }
}
