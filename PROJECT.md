# Canal-Dameng-Sync 项目文档

> 基于 Canal 的 MySQL 到达梦（DM）数据库实时同步工具，支持全量同步、增量同步、DDL 同步、表依赖拓扑排序、外键/唯一约束错误重试等功能。

---

## 1. 技术栈

| 组件 | 版本 | 说明 |
|------|------|------|
| Java | 1.8 | 编译与运行目标 |
| Canal Client | 1.1.8 | 监听 MySQL binlog 获取增量变更 |
| 达梦 JDBC | DmJdbcDriver18 8.1.3.140 | 目标数据库驱动 |
| MySQL Connector/J | 8.0.33 | 源数据库驱动 |
| Druid | 1.2.20 | 数据库连接池 |
| FastJSON | 1.2.83 | JSON 处理（断点续传） |
| SLF4J + Logback | 1.7.36 / 1.2.12 | 日志框架 |
| Protobuf | 3.6.1 | Canal 协议序列化 |
| Maven Shade Plugin | 3.2.4 | 打包为可执行 fat-jar |

---

## 2. 目录结构

```
canal-dameng-sync/
├── src/main/java/com/tddq/sync/
│   ├── SyncApplication.java          # 应用入口
│   ├── config/                        # 配置加载
│   │   ├── SyncConfig.java            #   单例配置类（DCL）
│   │   ├── ConfigResourceLoader.java  #   配置文件加载器（classpath / 外部路径）
│   │   └── TableDependencyXmlParser.java  # table-dependencies.xml 解析
│   ├── connector/
│   │   └── CanalConnectorFactory.java # Canal 连接器工厂
│   ├── database/
│   │   ├── connection/
│   │   │   └── ConnectionManager.java #   Druid 连接池管理（MySQL + 达梦）
│   │   └── dameng/
│   │       ├── DamengUtil.java        #   达梦 DML 操作（batchInsert/Merge、外键/触发器管理）
│   │       ├── DamengTableOperator.java  # 达梦表元数据操作（主键、外键查询）
│   │       └── PrimaryKeyCache.java   #   主键信息缓存（ConcurrentHashMap）
│   ├── ddl/                           # DDL 同步
│   │   ├── converter/
│   │   │   ├── DdlConverter.java      #   DDL 转换接口
│   │   │   └── MysqlToDamengConverter.java  # MySQL DDL → 达梦 DDL 转换（正则替换）
│   │   ├── executor/
│   │   │   ├── DdlExecutor.java       #   DDL 执行接口
│   │   │   └── DamengDdlExecutor.java #   达梦 DDL 执行实现
│   │   └── strategy/
│   │       ├── DdlStrategy.java       #   DDL 策略接口
│   │       ├── DefaultDdlStrategy.java  # 默认策略（同步表结构）
│   │       └── SkipDdlStrategy.java   #   跳过策略（不同步表结构）
│   ├── handler/                       # 增量事件处理器
│   │   ├── basic/
│   │   │   ├── DataChangeHandler.java #   处理器接口
│   │   │   ├── AbstractDataHandler.java  # 抽象基类（值转换、列名引号）
│   │   │   └── HandlerContext.java    #   处理上下文（Connection + tableName）
│   │   ├── insert/
│   │   │   ├── InsertHandler.java     #   INSERT 事件处理
│   │   │   └── InsertSqlBuilder.java  #   INSERT SQL 构建（带缓存）
│   │   ├── update/
│   │   │   ├── UpdateHandler.java     #   UPDATE 事件处理
│   │   │   ├── UpdateSqlBuilder.java  #   UPDATE SQL 构建（带缓存）
│   │   │   └── PrimaryKeyResolver.java  # 主键判断工具
│   │   └── delete/
│   │       ├── DeleteHandler.java     #   DELETE 事件处理
│   │       └── DeleteSqlBuilder.java  #   DELETE SQL 构建（带缓存）
│   ├── sync/                          # 同步核心逻辑
│   │   ├── manager/
│   │   │   ├── SyncManager.java       #   同步管理器（入口、线程池、生命周期）
│   │   │   ├── SyncModeStrategy.java  #   同步模式策略接口
│   │   │   ├── SyncModeStrategyFactory.java  # 策略工厂（全量+增量/仅全量/仅增量/无操作）
│   │   │   └── NewTableHandler.java   #   新建表 DDL 事件处理（自动同步新表）
│   │   ├── full/
│   │   │   ├── FullSyncService.java   #   全量同步服务（流式/非流式/单条插入）
│   │   │   └── FullSyncUniqueConstraintException.java  # 唯一约束异常（延后同步）
│   │   ├── incremental/
│   │   │   ├── IncrementalSyncService.java  # 增量同步服务（每表一个实例）
│   │   │   ├── CanalMessageDispatcher.java  # Canal 消息分发器（共享 connector）
│   │   │   ├── DdlEventListener.java  #   DDL 事件监听接口
│   │   │   └── CacheInvalidationDdlListener.java  # DDL 变更时清除 SQL 缓存
│   │   └── execution/
│   │       ├── TableSyncExecutionStrategy.java  # 表同步执行策略接口 + SyncContext
│   │       ├── TableSyncExecutionStrategyFactory.java  # 执行策略工厂
│   │       ├── PhasedExecutionStrategy.java  # 分阶段执行策略
│   │       └── phase/                 #   执行阶段实现
│   │           ├── ExecutionPhase.java #     阶段接口
│   │           ├── PhaseContext.java   #     阶段共享上下文
│   │           ├── RegistrationPhase.java  # 1. 注册阶段
│   │           ├── DependencyPhase.java    # 2. 依赖阶段（拓扑排序后按序全量同步）
│   │           ├── FullBulkPhase.java      # 3. 批量全量阶段（并行同步无依赖表）
│   │           ├── CheckPhase.java         # 4. 检查阶段（重试失败表）
│   │           └── IncrementalPhase.java   # 5. 增量阶段（启动 Canal 监听）
│   └── util/                          # 工具类
│       ├── DamengUtil.java            #   达梦操作工具（DDL转换 + DML，与 database.dameng.DamengUtil 有重复）
│       ├── DatabaseUtil.java          #   通用数据库工具
│       ├── TableDependencyResolver.java  # 表依赖解析与拓扑排序
│       ├── TableNode.java             #   拓扑图节点（Builder 模式）
│       ├── TableTopology.java         #   拓扑图（循环依赖检测）
│       ├── TableTopologyBuilder.java  #   拓扑图构建器（Builder 模式）
│       ├── CheckpointManager.java     #   断点续传管理（JSON 文件）
│       ├── ErrorLogRecorder.java      #   错误日志记录（写入 ./error-logs/）
│       └── CanalConnectionChecker.java  # Canal 连接检查
├── src/main/resources/
│   └── application.properties         # 主配置文件
├── docker/                            # Docker 部署
│   ├── Dockerfile                     #   x86 构建
│   ├── Dockerfile.arm64               #   ARM64 构建
│   ├── Dockerfile.multiarch           #   多架构构建
│   ├── docker-compose.yml             #   编排（sync + canal-server + mysql）
│   ├── conf/
│   │   ├── application.properties     #   容器内配置模板
│   │   └── table-dependencies.xml     #   表依赖示例
│   └── canal-server/conf/             #   Canal Server 配置
├── docs/                              # 文档
├── pom.xml                            # Maven 构建文件
└── 达梦.sql                           # 达梦数据库初始化 SQL
```

---

## 3. 核心架构

### 3.1 启动流程

```
SyncApplication.main()
  └─ SyncManager.start()
       ├─ getTablesToSync()           // 从配置或 SHOW TABLES 获取表列表
       ├─ loadTableConfig()           // 加载 table-dependencies.xml
       ├─ buildTopology()             // 构建表依赖拓扑图（DAG）
       ├─ syncTableStructures()       // 可选：DDL 同步
       └─ SyncModeStrategyFactory.create()  // 根据配置选择执行模式
            ├─ FullAndIncrementalStrategy  → executeFullSyncWithIncremental()
            ├─ FullOnlyStrategy            → executeFullSyncOnly()
            ├─ IncrementalOnlyStrategy     → startIncrementalSync()
            └─ NoopStrategy                → 无操作
```

### 3.2 全量同步流程（分阶段执行）

```
PhasedExecutionStrategy.execute()
  ├─ RegistrationPhase    // 注册消息分发器和增量同步服务
  ├─ DependencyPhase      // 按拓扑排序顺序，串行同步有依赖的表
  ├─ FullBulkPhase        // 并行同步无依赖的表（线程池）
  ├─ CheckPhase           // 检查并重试失败的表
  └─ IncrementalPhase     // 启动增量同步

每个表的全量同步流程（FullSyncService.syncTable）：
  1. DDL 同步（可选）：MySQL CREATE TABLE → 正则转换 → 达梦 CREATE TABLE
  2. 禁用外键约束（可选）
  3. 禁用触发器
  4. 清空目标表（TRUNCATE/DELETE）
  5. 数据同步（流式读取 → 批量 MERGE/INSERT）
  6. 恢复触发器和外键约束
```

### 3.3 增量同步流程

```
CanalMessageDispatcher（单线程循环）
  ├─ connector.getWithoutAck()        // 获取 Canal 消息
  ├─ 按表名分组
  │   ├─ 全量同步中的表 → 加入延迟队列
  │   └─ 已注册的表 → 分发到对应的 IncrementalSyncService
  ├─ DDL 事件 → 通知 DdlEventListener（NewTableHandler、CacheInvalidationDdlListener）
  └─ connector.ack(batchId)           // 确认消息

IncrementalSyncService.processBatch()
  └─ processEntryRealtime()           // 单条事务处理
       ├─ INSERT → InsertHandler → PreparedStatement INSERT
       ├─ UPDATE → UpdateHandler → PreparedStatement UPDATE
       └─ DELETE → DeleteHandler → PreparedStatement DELETE
       异常处理：
       ├─ 外键约束错误 → 加入重试队列（延迟重试）
       ├─ 唯一约束错误 → 加入重试队列（最终丢弃并 ACK）
       └─ 连接错误 → 重建连接
```

### 3.4 数据流图

```
┌─────────┐    binlog     ┌──────────────┐    Canal协议    ┌───────────────────┐
│  MySQL   │ ──────────── │ Canal Server │ ──────────────── │ CanalMessageDispatcher │
│ (源数据库) │              │  (1.1.8)     │                  │   (共享connector)      │
└─────────┘              └──────────────┘                  └──────────┬────────┘
                                                                      │ 按表名分发
                                                         ┌────────────┼────────────┐
                                                         ▼            ▼            ▼
                                                  ┌──────────┐ ┌──────────┐ ┌──────────┐
                                                  │IncSync-A │ │IncSync-B │ │IncSync-C │
                                                  │(表A)     │ │(表B)     │ │(表C)     │
                                                  └────┬─────┘ └────┬─────┘ └────┬─────┘
                                                       │            │            │
                                                       ▼            ▼            ▼
                                                  ┌──────────────────────────────────┐
                                                  │   Druid 连接池（达梦数据库）      │
                                                  │   ConnectionManager              │
                                                  └─────────────┬────────────────────┘
                                                                ▼
                                                         ┌──────────┐
                                                         │  达梦 DB  │
                                                         │ (目标数据库) │
                                                         └──────────┘
```

---

## 4. 设计模式

| 模式 | 应用位置 | 说明 |
|------|----------|------|
| **Strategy** | `SyncModeStrategy` / `SyncModeStrategyFactory` | 根据配置选择同步模式（全量+增量/仅全量/仅增量） |
| **Strategy** | `DdlStrategy` / `DefaultDdlStrategy` / `SkipDdlStrategy` | DDL 同步策略 |
| **Strategy** | `TableSyncExecutionStrategy` / `PhasedExecutionStrategy` | 表同步执行策略 |
| **Template Method** | `AbstractDataHandler` | 数据处理器基类，子类实现具体处理逻辑 |
| **Builder** | `TableNode.Builder` / `TableTopologyBuilder` | 拓扑图节点和拓扑图的构建 |
| **Singleton** | `SyncConfig` / `PrimaryKeyCache` | 全局配置和主键缓存 |
| **Factory** | `CanalConnectorFactory` / `TableSyncExecutionStrategyFactory` | 对象创建封装 |
| **Observer** | `DdlEventListener` / `CanalMessageDispatcher` | DDL 事件监听和分发 |
| **Pipeline/Phase** | `ExecutionPhase` / `PhasedExecutionStrategy` | 分阶段执行（注册→依赖→全量→检查→增量） |
| **Cache** | `PrimaryKeyCache` / SQL Builder 缓存 / `tableColumnsCache` | 缓存主键、SQL 模板、列信息 |

---

## 5. 关键类详解

### 5.1 `SyncManager`（同步管理器）
- **职责**：应用生命周期管理、线程池管理、同步流程编排
- **线程池**：`ThreadPoolExecutor`，线程数由 `sync.threads` 配置，用于并行全量同步多个表
- **关键方法**：
  - `start()` — 启动同步（获取表列表 → 构建拓扑 → 选择策略 → 执行）
  - `stop()` — 停止同步（停止分发器 → 停止增量服务 → 关闭线程池 → 关闭连接池）
  - `executeFullSyncWithIncremental()` — 全量+增量模式
  - `startIncrementalSync()` — 仅增量模式

### 5.2 `FullSyncService`（全量同步服务）
- **同步策略**：
  - `syncTableDataWithStreaming()` — 流式读取（`setFetchSize`），推荐方式
  - `syncTableDataWithoutStreaming()` — 非流式读取（兼容模式）
  - `syncTableDataWithOrderedSingleInsert()` — 按排序字段单条插入（自引用外键场景）
- **数据写入**：调用 `DamengUtil.batchInsert()` → 自动选择 MERGE（有主键）或 INSERT（无主键）
- **列信息缓存**：`ConcurrentHashMap<String, List<String>>`，避免重复查询 INFORMATION_SCHEMA

### 5.3 `CanalMessageDispatcher`（消息分发器）
- **职责**：管理唯一的 Canal Connector，拉取消息，按表名分发到对应的 `IncrementalSyncService`
- **重连机制**：指数退避重连，冷却时间 10 秒
- **全量同步协调**：正在全量同步的表，消息暂存到延迟队列，全量完成后回放
- **DDL 事件**：通知所有 `DdlEventListener`（如 `NewTableHandler`、`CacheInvalidationDdlListener`）

### 5.4 `IncrementalSyncService`（增量同步服务）
- **每表一个实例**，由 `CanalMessageDispatcher` 分发消息
- **连接复用**：`reusableConnection`（`volatile`），通过 `getOrCreateConnection()` 获取/重建
- **重试机制**：
  - 外键约束错误 → 延迟重试（`fk.retry.max` 次）
  - 唯一约束错误 → 延迟重试（`unique.retry.max` 次），最终丢弃并 ACK
- **重试处理器**：`ScheduledExecutorService`，定期扫描重试队列

### 5.5 `DamengUtil`（达梦工具类）
- **注意**：项目中存在两个同名类：
  - `com.tddq.sync.util.DamengUtil` — DDL 转换 + DML 操作（898 行）
  - `com.tddq.sync.database.dameng.DamengUtil` — DML 操作 + 外键/触发器管理（407 行）
  - `batchInsert/batchMerge/batchInsertOnly` 在两个类中重复实现
- **MERGE 语句**：`MERGE INTO ... USING (SELECT ? AS col FROM DUAL) S ON (...) WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`
- **引用约束错误处理**：批量失败 → 回滚 → 逐行重试 → 失败行加入延迟队列

### 5.6 `MysqlToDamengConverter`（DDL 转换器）
- **转换规则**（30+ 步正则替换）：
  - 移除反引号 → 类型转换（TEXT→CLOB, DATETIME→TIMESTAMP, INT(n)→INT 等）
  - 移除 UNSIGNED、ON UPDATE CURRENT_TIMESTAMP、COMMENT
  - 提取 PRIMARY KEY / FOREIGN KEY → 移除 KEY/INDEX 定义 → AUTO_INCREMENT → IDENTITY(1,1)
  - 移除 MySQL 表选项（ENGINE, CHARSET, COLLATE, ROW_FORMAT）
  - 转大写 → 为列名加引号（避免达梦保留字冲突）

### 5.7 `TableTopologyBuilder`（拓扑图构建器）
- 从 `table-dependencies.xml` 加载依赖关系
- 构建 DAG（有向无环图），节点为表，边为依赖关系
- 循环依赖检测（DFS）
- 拓扑排序后确定全量同步顺序

### 5.8 `PhasedExecutionStrategy`（分阶段执行策略）
- **阶段流水线**：`RegistrationPhase` → `DependencyPhase` → `FullBulkPhase` → `CheckPhase` → `IncrementalPhase`
- `DependencyPhase`：按拓扑排序顺序，串行同步有依赖关系的表
- `FullBulkPhase`：并行同步无依赖关系的表
- `CheckPhase`：重试失败的表（唯一约束冲突延后同步等场景）
- `IncrementalPhase`：启动 Canal 消息分发器

---

## 6. 配置项速查

### 6.1 Canal 配置
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `canal.enabled` | `true` | 是否启用 Canal 连接 |
| `canal.host` | `127.0.0.1` | Canal Server 地址 |
| `canal.port` | `11111` | Canal Server 端口 |
| `canal.destination` | `example` | Canal 实例名 |
| `canal.username` | (空) | Canal 认证用户名 |
| `canal.password` | (空) | Canal 认证密码 |
| `canal.batch` | `1000` | 批量获取消息数量 |
| `canal.subscribe` | `.*\\..*` | 订阅正则（库名.表名） |
| `canal.timeout` | `3000` | 获取消息超时（ms） |
| `canal.retry.max` | `10` | 连接重试次数 |
| `canal.retry.delay` | `1000` | 重试基础延迟（ms），指数退避 |
| `canal.rollback.on.connect` | `true` | 连接时是否丢弃历史消息 |

### 6.2 MySQL 源库配置
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `mysql.host` | `127.0.0.1` | MySQL 地址 |
| `mysql.port` | `3306` | MySQL 端口 |
| `mysql.db` | `test` | 数据库名 |
| `mysql.username` | `root` | 用户名 |
| `mysql.password` | `root` | 密码 |
| `mysql.pool.init` | `5` | 连接池初始大小 |
| `mysql.pool.max` | `20` | 连接池最大大小 |

### 6.3 达梦目标库配置
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `dameng.host` | `127.0.0.1` | 达梦地址 |
| `dameng.port` | `5236` | 达梦端口 |
| `dameng.db` | `DAMENG` | 数据库名 |
| `dameng.username` | `SYSDBA` | 用户名 |
| `dameng.password` | `SYSDBA` | 密码 |
| `dameng.pool.init` | `5` | 连接池初始大小 |
| `dameng.pool.max` | `20` | 连接池最大大小 |

### 6.4 同步配置
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `sync.threads` | `5` | 并行同步线程数 |
| `sync.batch` | `1000` | 批量数据大小 |
| `sync.checkpoint` | `./checkpoint` | 断点文件目录 |
| `sync.full.enabled` | `true` | 启用全量同步 |
| `sync.incremental.enabled` | `true` | 启用增量同步 |
| `sync.ddl` | `true` | 启用 DDL 同步 |
| `sync.tables` | (空=全部) | 同步表列表（逗号分隔） |
| `sync.full.clear.table` | `true` | 全量前清空目标表 |
| `sync.full.streaming.enabled` | `true` | 流式读取 |
| `sync.full.disableForeignKeys` | `false` | 全量时禁用外键 |
| `sync.table.dependencies.xml` | `table-dependencies.xml` | 表依赖 XML 配置文件 |

### 6.5 重试配置
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `fk.retry.max` | `3` | 外键约束错误最大重试次数 |
| `fk.retry.delay` | `3000` | 外键重试延迟（ms） |
| `fk.retry.queue.max` | `1000` | 外键重试队列最大容量 |
| `fk.retry.max.cycles` | `3` | 全量同步延后队列最大循环次数 |
| `unique.retry.max` | `3` | 唯一约束错误最大重试次数 |
| `unique.retry.delay` | `3000` | 唯一约束重试延迟（ms） |
| `unique.retry.queue.max` | `1000` | 唯一约束重试队列最大容量 |

### 6.6 表依赖 XML 配置格式

```xml
<table-dependencies>
    <table name="t_s_operation">
        <depends>
            <depends-on>t_s_icon</depends-on>
            <depends-on>t_s_function</depends-on>
        </depends>
    </table>
    <table name="t_s_function">
        <depends>
            <depends-on>t_s_icon</depends-on>
        </depends>
        <sync>
            <order-by>functionlevel ASC</order-by>
            <strategy>single</strategy>  <!-- ALL(默认批量) 或 SINGLE(单条插入) -->
        </sync>
    </table>
</table-dependencies>
```

---

## 7. 部署方式

### 7.1 JAR 包直接运行
```bash
mvn clean package -DskipTests
java -jar target/canal-dameng-sync-1.0.0.jar
```

### 7.2 Docker 部署
```bash
# 构建镜像
docker build -t canal-dameng-sync -f docker/Dockerfile .

# Docker Compose（含 Canal Server）
cd docker && docker-compose up -d
```

### 7.3 环境变量覆盖
- `SYNC_FULL_DISABLE_FOREIGN_KEYS` — 覆盖 `sync.full.disableForeignKeys` 配置

---

## 8. 错误处理机制

### 8.1 全量同步
- **唯一约束冲突**：抛出 `FullSyncUniqueConstraintException`，由 `CheckPhase` 延后重试
- **引用约束错误**：`batchMerge` 中批量失败 → 回滚 → 逐行重试 → 失败行加入延迟队列再次重试
- **主键为 NULL**：跳过该行并记录警告

### 8.2 增量同步
- **外键约束错误**：加入 `retryQueue`，由 `ScheduledExecutorService` 定期重试，最大重试 `fk.retry.max` 次
- **唯一约束错误**：加入 `retryQueue`，最大重试 `unique.retry.max` 次后丢弃并 ACK
- **连接错误**：标记连接失效，下次使用时重建
- **Canal 连接断开**：自动重连（指数退避，最多 3 次）
- **错误日志**：写入 `./error-logs/{tableName}-error-{date}.log`

---

## 9. 关键注意事项

1. **两个 DamengUtil 类有代码重复**：`util.DamengUtil`（DDL+DML）和 `database.dameng.DamengUtil`（DML+外键管理），`batchInsert/batchMerge` 等方法重复存在
2. **DDL 转换基于正则**：`MysqlToDamengConverter` 使用 30+ 步正则替换，复杂 DDL 可能需要手动调整
3. **外键处理**：CREATE TABLE 时不创建外键约束（避免引用表未创建的问题），仅创建索引
4. **达梦标识符大写**：所有表名、列名在 SQL 中使用大写并加双引号
5. **Canal 共享 Connector**：所有表共用一个 Canal Connector，由 `CanalMessageDispatcher` 统一管理和分发
6. **全量同步期间的增量消息**：暂存到内存延迟队列，全量完成后回放（无容量限制，长时间全量同步可能导致内存增长）
7. **断点续传**：`CheckpointManager` 支持保存/恢复 binlog 位点，但当前代码中未广泛使用
8. **SQL 缓存**：`InsertSqlBuilder/UpdateSqlBuilder/DeleteSqlBuilder` 均使用 `ConcurrentHashMap` 缓存 SQL 模板，DDL 变更时通过 `CacheInvalidationDdlListener` 自动清除
