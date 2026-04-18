# Flink CDC 实时数据同步作业

基于 Flink 1.20 + Flink CDC 3.2 实现的多数据库实时数据同步解决方案。

## 功能特性

- **实时同步**: 基于 CDC 实现毫秒级延迟的数据同步
- **多数据库支持**: 支持 MySQL、PostgreSQL 等多种数据库作为 Source 和 Sink
- **动态字段过滤**: 支持白名单(include)和黑名单(exclude)两种字段过滤模式
- **字段映射**: 支持源表和目标表之间的字段名映射
- **数据过滤**: 支持基于字段值的条件过滤
- **全量+增量**: 支持全量历史数据同步和增量实时同步
- **断点续传**: 基于 Checkpoint 机制实现故障恢复
- **幂等写入**: 使用 UPSERT 语义保证数据一致性
- **批量写入优化**: 自适应批量大小调整，提升写入性能
- **多表路由**: 支持单表到多表、多表到单表的数据路由
- **DDL同步**: 支持表结构变更自动同步
- **死信队列**: 失败消息自动进入死信队列，便于问题排查
- **配置热更新**: 支持配置文件修改后自动热加载
- **健康检查**: 内置健康检查机制，支持监控集成
- **密码加密**: 支持 Jasypt 加密敏感配置
- **高可用**: 支持 Flink 集群部署和自动故障转移
- **多模块架构**: 采用 Maven 多模块设计，职责清晰，易于扩展

## 技术栈

- **Flink**: 1.20.0
- **Flink CDC**: 3.2.1
- **Java**: 17
- **MySQL**: 5.7/8.0 (源/目标)
- **PostgreSQL**: 12+ (源/目标)
- **Maven**: 多模块项目

## 项目结构

```
FlinkPureJob2/
├── pom.xml                                  # 父 POM
├── README.md                                # 项目说明
├── flink-mysql-sync-common/                 # 公共模块 - 数据模型、常量、工具类
│   └── src/main/java/com/example/flink/
│       ├── common/                          # 常量、工具类
│       │   ├── Constants.java               # 项目常量
│       │   └── TraceIdGenerator.java        # 追踪ID生成器
│       ├── model/                           # 数据模型
│       │   ├── DataChangeEvent.java         # 数据变更事件
│       │   ├── SourcePosition.java          # 数据源位置
│       │   └── FieldMapping.java            # 字段映射
│       └── exception/                       # 异常类
│           └── SyncException.java           # 同步异常
├── flink-mysql-sync-core/                   # 核心逻辑模块 - 配置、转换、监控、健康检查
│   └── src/main/java/com/example/flink/
│       ├── config/                          # 配置类
│       │   ├── SyncJobConfig.java           # 作业配置
│       │   ├── SourceConfig.java            # 源库配置
│       │   ├── SinkConfig.java              # 目标库配置
│       │   └── TableMapping.java            # 表映射配置
│       ├── config/loader/                   # 配置加载器
│       │   ├── ConfigLoader.java            # 配置加载器(支持Properties/YAML)
│       │   └── ConfigLoadException.java     # 配置加载异常
│       ├── config/hotreload/                # 配置热更新
│       │   └── ConfigHotReloader.java       # 配置热重载器
│       ├── config/dynamic/                  # 动态配置
│       │   └── DynamicConfigManager.java    # 动态配置管理器
│       ├── transform/                       # 转换逻辑
│       │   ├── FieldFilterFunction.java     # 字段过滤和映射
│       │   └── DataConditionFilter.java     # 数据行级条件过滤
│       ├── metrics/                         # 监控指标
│       │   └── LatencyMetrics.java          # 延迟监控
│       ├── health/                          # 健康检查
│       │   ├── HealthIndicator.java         # 健康检查接口
│       │   ├── HealthCheckManager.java      # 健康检查管理器
│       │   ├── Health.java                  # 健康状态
│       │   └── HealthStatus.java            # 健康状态枚举
│       ├── router/                          # 表路由
│       │   └── TableRouter.java             # 表路由器
│       ├── dlq/                             # 死信队列
│       │   └── DeadLetterQueue.java         # 死信队列实现
│       ├── ddl/                             # DDL同步
│       │   ├── DdlEvent.java                # DDL事件
│       │   └── DdlSyncHandler.java          # DDL同步处理器
│       ├── pipeline/                        # Pipeline接口
│       │   ├── JobPipeline.java             # Pipeline接口
│       │   ├── SourceBuilder.java           # Source构建器接口
│       │   ├── SinkBuilder.java             # Sink构建器接口
│       │   ├── PipelineFactory.java         # Pipeline工厂
│       │   └── MySqlSyncPipeline.java       # MySQL同步Pipeline实现
│       └── exception/                       # 异常处理
│           └── SyncException.java           # 同步异常
├── flink-mysql-sync-connector/              # 连接器模块 - Source/Sink 实现
│   └── src/main/java/com/example/flink/
│       ├── source/                          # Source 实现
│       │   └── MySqlCdcSourceBuilder.java   # MySQL CDC Source 构建器
│       ├── pipeline/                        # Pipeline构建器
│       │   ├── MySqlCdcSourceBuilder.java   # MySQL CDC Source构建器
│       │   ├── PostgresCdcSourceBuilder.java# PostgreSQL CDC Source构建器
│       │   ├── JdbcSinkBuilder.java         # JDBC Sink构建器
│       │   ├── PostgresSinkBuilder.java     # PostgreSQL Sink构建器
│       │   └── DebeziumJsonToEventMapper.java# JSON事件映射器
│       ├── sink/                            # Sink 实现
│       │   ├── AbstractJdbcSink.java        # JDBC Sink抽象基类
│       │   ├── PooledJdbcSink.java          # 连接池 JDBC Sink
│       │   ├── MultiTableJdbcSink.java      # 多表 JDBC Sink
│       │   ├── PostgresJdbcSink.java        # PostgreSQL专用Sink
│       │   ├── AdaptiveBatchStrategy.java   # 自适应批量策略
│       │   └── SimpleHistogram.java         # 简单Histogram实现
│       ├── schema/                          # 表结构管理
│       │   └── TableSchemaManager.java      # 表结构管理器
│       ├── resource/                        # 资源管理
│       │   └── ManagedDataSource.java       # 托管数据源
│       └── util/                            # 工具类
│           └── PasswordEncryptor.java       # 密码加密工具
└── flink-mysql-sync-starter/                # 启动模块 - 应用程序入口
    └── src/main/
        ├── java/com/example/flink/
        │   ├── DataSyncJob.java             # 通用数据同步主程序(支持多数据库)
        │   ├── MySqlSyncJob.java            # MySQL同步主程序
        │   └── util/
        │       ├── EncryptionTool.java      # 命令行加密工具
        │       └── EncryptionExample.java   # 加密示例
        └── resources/
            ├── application.properties       # 默认配置文件
            ├── application-postgres.properties # PostgreSQL配置示例
            └── log4j2.xml                   # 日志配置
```

## 模块说明

| 模块 | 职责 | 依赖 |
|------|------|------|
| **flink-mysql-sync-common** | 数据模型、常量、工具类、异常定义 | 无 |
| **flink-mysql-sync-core** | 配置类、转换逻辑、监控指标、健康检查、路由、DLQ | common |
| **flink-mysql-sync-connector** | Source/Sink 实现、连接管理、表结构管理 | common, core |
| **flink-mysql-sync-starter** | 应用程序入口、打包 | 所有模块 |

## 支持的数据库

### Source (CDC)
- ✅ MySQL CDC (flink-connector-mysql-cdc)
- ✅ PostgreSQL CDC (flink-connector-postgres-cdc)
- 🔄 Oracle CDC (待扩展)
- 🔄 SQLServer CDC (待扩展)
- 🔄 Kafka (待扩展)

### Sink (JDBC)
- ✅ MySQL (JDBC)
- ✅ PostgreSQL (JDBC + ON CONFLICT UPSERT)
- 🔄 Oracle (待扩展)
- 🔄 SQLServer (待扩展)
- 🔄 Kafka (待扩展)
- 🔄 Elasticsearch (待扩展)

## 快速开始

### 1. 环境准备

#### MySQL 源数据库配置

```sql
-- 创建同步用户
CREATE USER 'flink_user'@'%' IDENTIFIED BY 'flink_password';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_user'@'%';
FLUSH PRIVILEGES;

-- 开启 Binlog (my.cnf)
[mysqld]
server-id=1
log-bin=mysql-bin
binlog-format=ROW
binlog-row-image=FULL
```

#### PostgreSQL 源数据库配置

```sql
-- 创建同步用户
CREATE USER flink_user WITH REPLICATION LOGIN PASSWORD 'flink_password';
GRANT CONNECT ON DATABASE source_db TO flink_user;
GRANT USAGE ON SCHEMA public TO flink_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO flink_user;

-- 修改 postgresql.conf
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
```

#### 目标数据库配置

```sql
-- MySQL 目标表
CREATE DATABASE target_db;
CREATE TABLE target_users (
    id BIGINT PRIMARY KEY,
    name VARCHAR(255),
    email VARCHAR(255),
    status INT,
    created_at TIMESTAMP
);

-- PostgreSQL 目标表
CREATE TABLE target_users (
    id BIGINT PRIMARY KEY,
    name VARCHAR(255),
    email VARCHAR(255),
    status INT,
    created_at TIMESTAMP
);
```

### 2. 编译打包

```bash
# 克隆项目
git clone <repository-url>
cd FlinkPureJob2

# 编译打包
mvn clean package -DskipTests

# 生成的 JAR 文件位置
flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar
```

### 3. 配置作业

#### MySQL 到 MySQL 同步

编辑 `application.properties`：

```properties
# ===================================
# MySQL CDC Sync Job Configuration
# ===================================

# ---------------- Source Configuration ----------------
source.type=mysql-cdc
source.hostname=localhost
source.port=3306
source.username=flink_user
source.password=ENC(加密后的密码)
source.database-list=source_db
source.table-list=source_db.users
source.server-id=5400-5404
source.startup-mode=initial

# ---------------- Sink Configuration ----------------
sink.type=jdbc
sink.url=jdbc:mysql://localhost:3306/target_db?useSSL=false&serverTimezone=Asia/Shanghai
sink.username=flink_user
sink.password=ENC(加密后的密码)
sink.table-name=target_users
sink.primary-key=id
sink.batch-size=100
sink.batch-interval-ms=1000
sink.pool-max-size=10
sink.parallelism=1

# ---------------- Filter Configuration ----------------
filter.include-fields=id,name,email,status,created_at
# filter.exclude-fields=password,internal_note
# filter.field-mapping=name:full_name;email:user_email

# ---------------- Job Configuration ----------------
job.parallelism=4
checkpoint.interval=60000
checkpoint.timeout=300000

# ---------------- Encryption Configuration ----------------
jasypt.encryptor.password=your-secret-key
```

#### PostgreSQL 到 MySQL 同步

编辑 `application-postgres.properties`：

```properties
# ===================================
# PostgreSQL CDC Sync Job Configuration
# ===================================

# ---------------- Source Configuration (PostgreSQL) ----------------
source.type=postgres-cdc
source.hostname=localhost
source.port=5432
source.username=flink_user
source.password=ENC(加密后的密码)
source.database-list=source_db
source.schema=public
source.table-list=public.users,public.orders
source.startup-mode=initial

# ---------------- Sink Configuration (MySQL) ----------------
sink.type=jdbc
sink.url=jdbc:mysql://localhost:3306/target_db?useSSL=false&serverTimezone=Asia/Shanghai
sink.username=flink_user
sink.password=ENC(加密后的密码)
sink.table-name=target_users
sink.primary-key=id
sink.batch-size=100
sink.batch-interval-ms=1000
sink.pool-max-size=10
sink.parallelism=1

# ---------------- Filter Configuration ----------------
filter.include-fields=id,name,email,created_at,updated_at

# ---------------- Job Configuration ----------------
job.checkpoint-interval=60000
job.checkpoint-timeout=300000
job.parallelism=1

# ---------------- Encryption Configuration ----------------
jasypt.encryptor.password=your-secret-key
```

### 4. 提交作业

#### 方式一: 本地运行

```bash
# 使用默认配置 (MySQL CDC)
java -jar flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar

# 使用指定配置文件
java -jar flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  --config application-postgres.properties
```

#### 方式二: 提交到 Flink 集群

```bash
# MySQL CDC 同步
flink run \
  -c com.example.flink.DataSyncJob \
  -p 4 \
  flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  --config application.properties

# PostgreSQL CDC 同步
flink run \
  -c com.example.flink.DataSyncJob \
  -p 4 \
  flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  --config application-postgres.properties
```

#### 方式三: 使用命令行参数

```bash
flink run \
  -c com.example.flink.DataSyncJob \
  -p 4 \
  flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  --source.type mysql-cdc \
  --source.hostname localhost \
  --source.port 3306 \
  --source.username flink_user \
  --source.password flink_password \
  --source.database-list source_db \
  --source.table-list source_db.users \
  --sink.type jdbc \
  --sink.url "jdbc:mysql://localhost:3306/target_db?useSSL=false" \
  --sink.username flink_user \
  --sink.password flink_password \
  --sink.table-name target_users
```

## 配置详解

### Source 配置

| 参数 | 说明 | 默认值 | 适用数据库 |
|------|------|--------|-----------|
| source.type | Source类型 | mysql-cdc | mysql-cdc, postgres-cdc |
| source.hostname | 源数据库主机 | localhost | 全部 |
| source.port | 源数据库端口 | 3306 | 全部 |
| source.username | 用户名 | root | 全部 |
| source.password | 密码 | password | 全部 |
| source.database-list | 数据库名列表(逗号分隔) | test_db | 全部 |
| source.table-list | 表名列表(逗号分隔) | test_db.test_table | 全部 |
| source.schema | Schema列表(PostgreSQL) | public | postgres-cdc |
| source.server-id | CDC 服务器ID范围 | 5400-5404 | mysql-cdc |
| source.startup-mode | 启动模式 | initial | 全部 |

**启动模式说明:**
- `initial`: 先全量同步历史数据，再同步增量
- `earliest`: 从最早binlog/LSN开始同步
- `latest`: 只同步最新增量数据
- `specific-offset`: 从特定位置开始同步

### Sink 配置

| 参数 | 说明 | 默认值 | 适用数据库 |
|------|------|--------|-----------|
| sink.type | Sink类型 | jdbc | jdbc, postgres-jdbc |
| sink.url | JDBC URL | 必填 | 全部 |
| sink.username | 用户名 | root | 全部 |
| sink.password | 密码 | password | 全部 |
| sink.table-name | 目标表名 | target_table | 全部 |
| sink.primary-key | 主键字段 | id | 全部 |
| sink.batch-size | 批量写入大小 | 100 | 全部 |
| sink.batch-interval-ms | 批量写入间隔(毫秒) | 1000 | 全部 |
| sink.pool-max-size | 连接池最大大小 | 10 | 全部 |
| sink.parallelism | Sink并行度 | 1 | 全部 |

### 字段过滤配置

```properties
# 白名单模式: 只同步指定字段
filter.include-fields=id,name,email,status,created_at

# 黑名单模式: 排除指定字段
filter.exclude-fields=password,internal_note

# 字段映射: 源字段:目标字段
filter.field-mapping=id:id;name:full_name;email:user_email
```

### Checkpoint 配置

```properties
checkpoint.interval=60000          # Checkpoint间隔(毫秒)
checkpoint.timeout=300000          # Checkpoint超时时间(毫秒)
```

## 高级用法

### 1. 多表同步与表路由

```properties
# 多表同步
source.table-list=source_db.users,source_db.orders,source_db.products

# 表路由配置 (通过 TableMapping)
# users -> target_users
# orders -> target_orders
# products -> target_products
```

### 2. 密码加密

```bash
# 方式一: 使用命令行工具加密
java -cp flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  com.example.flink.util.EncryptionTool \
  -p your-secret-key \
  -t your-password

# 方式二: 使用代码加密
java -cp flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar \
  com.example.flink.util.EncryptionExample
```

在配置文件中：
```properties
source.password=ENC(加密后的密码)
sink.password=ENC(加密后的密码)
```

运行时需要提供解密密钥：
```bash
java -jar flink-mysql-sync-starter-1.0.0.jar \
  --jasypt.encryptor.password your-secret-key
```

### 3. 配置热更新

```java
// 启用配置热更新
ConfigLoader configLoader = new ConfigLoader();
configLoader.watchConfigChanges("application.properties", newConfig -> {
    // 配置变更回调
    LOG.info("Config reloaded: {}", newConfig);
});
```

### 4. 健康检查

```java
// 注册健康检查指标
HealthCheckManager healthManager = new HealthCheckManager(30000);
healthManager.registerIndicator("database", new DatabaseHealthIndicator());
healthManager.start();

// 获取健康状态
HealthStatus status = healthManager.getCurrentStatus();
boolean healthy = healthManager.isHealthy();
```

### 5. 死信队列 (DLQ)

失败的消息会自动进入死信队列：
```
/tmp/flink-dlq/<task-index>.log
```

消息格式：
```json
{
  "event": {...},
  "errorMessage": "...",
  "errorClass": "...",
  "errorCode": "BATCH_FLUSH_ERROR",
  "timestamp": 1234567890,
  "datetime": "2024-01-01 12:00:00"
}
```

### 6. 自适应批量写入

Sink 会自动根据写入延迟调整批量大小：
- 延迟低 → 增加批量大小（提升吞吐）
- 延迟高 → 减小批量大小（降低延迟）

配置参数：
```properties
sink.batch-size=100          # 初始批量大小
sink.adaptive-batch=true     # 启用自适应批量(默认启用)
```

### 7. 程序中使用

```java
// 构建配置
SyncJobConfig config = SyncJobConfig.builder()
    .sourceType("mysql-cdc")
    .sinkType("jdbc")
    .sourceConfig(SourceConfig.builder()
        .hostname("localhost")
        .port(3306)
        .username("flink_user")
        .password("flink_password")
        .databaseList(Arrays.asList("source_db"))
        .tableList(Arrays.asList("source_db.users"))
        .build())
    .sinkConfig(SinkConfig.builder()
        .url("jdbc:mysql://localhost:3306/target_db")
        .username("flink_user")
        .password("flink_password")
        .tableName("target_users")
        .build())
    .includeFields(Arrays.asList("id", "name", "email"))
    .build();

// 执行作业
DataSyncJob.run(config);
```

## 生产部署

### 1. Flink 集群配置

```bash
# flink-conf.yaml
jobmanager.memory.process.size: 2048m
taskmanager.memory.process.size: 4096m
taskmanager.numberOfTaskSlots: 4
parallelism.default: 4

# Checkpoint 配置
state.backend: rocksdb
state.checkpoints.dir: hdfs://namenode:9000/flink/checkpoints
state.savepoints.dir: hdfs://namenode:9000/flink/savepoints
```

### 2. 提交到集群

```bash
# 上传 JAR 包到 HDFS
hdfs dfs -put flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar /flink/jobs/

# 提交作业
flink run \
  -m yarn-cluster \
  -ynm "CDC Sync Job" \
  -yjm 2048 \
  -ytm 4096 \
  -ys 4 \
  -p 4 \
  -c com.example.flink.DataSyncJob \
  hdfs:///flink/jobs/flink-mysql-sync-starter-1.0.0.jar \
  --config application.properties
```

### 3. 监控与运维

```bash
# 查看作业列表
flink list

# 取消作业
flink cancel <job-id>

# 触发 Savepoint
flink savepoint <job-id> hdfs://namenode:9000/flink/savepoints

# 从 Savepoint 恢复
flink run -s hdfs://namenode:9000/flink/savepoints/savepoint-xxxxx \
  -c com.example.flink.DataSyncJob \
  flink-mysql-sync-starter/target/flink-mysql-sync-starter-1.0.0.jar
```

## 性能优化

1. **调整并行度**: 根据数据量和集群资源调整 `job.parallelism`
2. **批量写入**: 增大 `sink.batch-size` 提高吞吐量
3. **自适应批量**: 启用自适应批量策略自动优化
4. **Checkpoint 间隔**: 根据数据延迟要求调整 `checkpoint.interval`
5. **JDBC 连接池**: 确保目标数据库连接数充足
6. **RocksDB 调优**: 配置合适的 state backend 内存
7. **SQL 预编译缓存**: 启用连接池的 prepared statement 缓存

## 扩展开发

### 添加新的 Source 类型

1. 实现 `SourceBuilder` 接口：

```java
public class OracleCdcSourceBuilder implements SourceBuilder {
    @Override
    public DataStream<DataChangeEvent> buildSource(StreamExecutionEnvironment env, SyncJobConfig config) {
        // 实现 CDC Source
    }
    
    @Override
    public String getSourceType() {
        return "oracle-cdc";
    }
}
```

2. 注册到 `PipelineFactory`：

```java
factory.registerSourceBuilder(new OracleCdcSourceBuilder());
```

### 添加新的 Sink 类型

1. 实现 `SinkBuilder` 接口：

```java
public class KafkaSinkBuilder implements SinkBuilder {
    @Override
    public void buildSink(DataStream<DataChangeEvent> stream, SyncJobConfig config) {
        // 实现 Kafka Sink
    }
    
    @Override
    public String getSinkType() {
        return "kafka";
    }
}
```

2. 注册到 `PipelineFactory`：

```java
factory.registerSinkBuilder(new KafkaSinkBuilder());
```

## 常见问题

### 1. 权限错误

```
Access denied; you need (at least one of) the SUPER, REPLICATION CLIENT privilege(s)
```

**解决**: 确保同步用户有 `REPLICATION SLAVE` 和 `REPLICATION CLIENT` 权限

### 2. Binlog 未开启

```
The MySQL server is not configured to use a row-based binary log
```

**解决**: 在 my.cnf 中设置 `binlog-format=ROW`

### 3. PostgreSQL WAL 配置

```
FATAL: logical decoding requires wal_level >= logical
```

**解决**: 在 postgresql.conf 中设置 `wal_level = logical`

### 4. 时区问题

```
The server time zone value 'XXX' is unrecognized
```

**解决**: 在 JDBC URL 中添加 `serverTimezone=Asia/Shanghai`

### 5. 模块依赖问题

```
找不到符号: 类 DataChangeEvent
```

**解决**: 确保先编译 `flink-mysql-sync-common` 模块

```bash
mvn clean install -DskipTests
```

## 许可证

Apache License 2.0
