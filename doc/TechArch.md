两个模块中 pipeline 目录的区别
模块	文件	职责	说明
core	JobPipeline.java	接口	定义 Pipeline 构建流程
core	SourceBuilder.java	接口	定义 Source 构建器接口
core	SinkBuilder.java	接口	定义 Sink 构建器接口
core	MySqlSyncPipeline.java	实现	核心 Pipeline 编排逻辑
connector	MySqlCdcSourceBuilder.java	实现	MySQL CDC Source 具体实现
connector	JdbcSinkBuilder.java	实现	JDBC Sink 具体实现
connector	DebeziumJsonToEventMapper.java	工具	JSON 到 Event 的映射转换
架构分层说明
PlainText



┌─────────────────────────────────────────────────────────┐│                    core 模块 (抽象层)                      ││  ┌─────────────────┐  ┌─────────────────┐                ││  │  JobPipeline    │  │  流程编排接口    │                ││  │  (接口)          │  │  定义构建步骤    │                ││  └─────────────────┘  └─────────────────┘                ││  ┌─────────────────┐  ┌─────────────────┐                ││  │  SourceBuilder  │  │  SinkBuilder    │                ││  │  (接口)          │  │  (接口)          │                ││  │  定义 Source     │  │  定义 Sink       │                ││  │  构建规范        │  │  构建规范        │                ││  └─────────────────┘  └─────────────────┘                ││  ┌─────────────────────────────────────┐                 ││  │      MySqlSyncPipeline              │                 ││  │      (核心实现)                      │                 ││  │  1. 配置环境 → 2. 构建Source →        │                 ││  │  3. 应用转换 → 4. 监控 → 5. 构建Sink  │                 ││  └─────────────────────────────────────┘                 │└─────────────────────────────────────────────────────────┘                            ▲                            │ 依赖接口                            ▼┌─────────────────────────────────────────────────────────┐│                 connector 模块 (实现层)                    ││  ┌─────────────────────────────────────┐                 ││  │    MySqlCdcSourceBuilder            │                 ││  │    (具体实现)                        │                 ││  │  - MySQL CDC 连接配置                │                 ││  │  - Debezium 反序列化                 │                 ││  │  - 异常处理和重试                    │                 ││  └─────────────────────────────────────┘                 ││  ┌─────────────────────────────────────┐                 ││  │    JdbcSinkBuilder                  │                 ││  │    (具体实现)                        │                 ││  │  - JDBC 连接池配置                   │                 ││  │  - PooledJdbcSink 创建              │                 ││  └─────────────────────────────────────┘                 ││  ┌─────────────────────────────────────┐                 ││  │    DebeziumJsonToEventMapper        │                 ││  │    (数据转换)                        │                 ││  │  - JSON 解析                         │                 ││  │  - DataChangeEvent 构建             │                 ││  └─────────────────────────────────────┘                 │└─────────────────────────────────────────────────────────┘
设计优势
依赖倒置：core 模块定义接口，connector 模块实现接口
可扩展性：可以轻松添加新的 Source/Sink 实现（如 KafkaSourceBuilder、MongoSinkBuilder）
解耦合：核心流程与具体技术实现分离
可测试性：可以 mock 接口进行单元测试
依赖关系
PlainText



connector 模块 ──depends──> core 模块     │                          │     │                          │     ▼                          ▼MySqlCdcSourceBuilder    SourceBuilder (接口)JdbcSinkBuilder          SinkBuilder (接口)                         JobPipeline (接口)
这种分层符合依赖倒置原则（DIP）：高层模块（core）不依赖低层模块（connector），两者都依赖抽象（接口）。