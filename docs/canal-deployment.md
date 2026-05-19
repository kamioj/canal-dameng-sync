# Canal 1.1.8 Server Docker 部署文档

## 目录
- [环境要求](#环境要求)
- [快速开始](#快速开始)
- [详细配置](#详细配置)
- [MySQL 配置](#mysql-配置)
- [验证部署](#验证部署)
- [常见问题](#常见问题)

## 环境要求

- Docker 和 Docker Compose
- MySQL 5.7+ 或 MySQL 8.0（需要开启 binlog）
- 至少 2GB 可用内存

## 快速开始

### 1. 使用 Docker Compose 部署（推荐）

创建 `docker-compose.yml` 文件：

```yaml
version: '3.8'

services:
  canal-server:
    image: canal/canal-server:v1.1.8
    container_name: canal-server
    ports:
      - "11111:11111"
      - "8089:8089"
    environment:
      - canal.instance.mysql.slaveId=1234
      - canal.zkServers=
    volumes:
      - ./canal-server/conf:/home/admin/canal-server/conf
      - ./canal-server/logs:/home/admin/canal-server/logs
    restart: unless-stopped
    networks:
      - canal-network

networks:
  canal-network:
    driver: bridge
```

启动服务：

```bash
# 创建配置目录
mkdir -p canal-server/conf canal-server/logs

# 启动服务
docker-compose up -d

# 查看日志
docker-compose logs -f canal-server
```

### 2. 使用 Docker 命令部署

#### Linux/Mac 版本

```bash
# 创建配置目录
mkdir -p canal-server/conf canal-server/logs

# 启动容器
docker run -d \
  --name canal-server \
  -p 11111:11111 \
  -p 8089:8089 \
  -v $(pwd)/canal-server/conf:/home/admin/canal-server/conf \
  -v $(pwd)/canal-server/logs:/home/admin/canal-server/logs \
  -e canal.instance.mysql.slaveId=1234 \
  canal/canal-server:v1.1.8
```

#### Windows PowerShell 版本

```powershell
# 创建配置目录
New-Item -ItemType Directory -Force -Path canal-server\conf, canal-server\logs

# 启动容器（使用 ${PWD}）
docker run -d `
  --name canal-server `
  -p 11111:11111 `
  -p 8089:8089 `
  -v ${PWD}/canal-server/conf:/home/admin/canal-server/conf `
  -v ${PWD}/canal-server/logs:/home/admin/canal-server/logs `
  -e canal.instance.mysql.slaveId=1234 `
  canal/canal-server:v1.1.8
```

#### Windows CMD 版本

```cmd
REM 创建配置目录
if not exist canal-server\conf mkdir canal-server\conf
if not exist canal-server\logs mkdir canal-server\logs

REM 启动容器（使用 %cd%）
docker run -d ^
  --name canal-server ^
  -p 11111:11111 ^
  -p 8089:8089 ^
  -v %cd%/canal-server/conf:/home/admin/canal-server/conf ^
  -v %cd%/canal-server/logs:/home/admin/canal-server/logs ^
  -e canal.instance.mysql.slaveId=1234 ^
  canal/canal-server:v1.1.8
```

**注意：**
- Windows 中使用反引号 `` ` `` (PowerShell) 或 `^` (CMD) 作为行续符
- 路径分隔符在 Docker 中统一使用 `/`，Windows 会自动转换
- 如果路径包含空格，请使用引号包裹：`"${PWD}/canal-server/conf"`

## 详细配置

### 1. 创建配置文件

进入容器或使用挂载目录创建配置文件：

```bash
# 进入容器
docker exec -it canal-server bash

# 或直接创建配置文件
mkdir -p canal-server/conf/example
```

### 2. 主配置文件 `canal-server/conf/canal.properties`

```properties
#################################################
#########  common argument  #############
#################################################
# canal server绑定的本地IP信息
canal.ip = 0.0.0.0
# canal server提供服务的端口
canal.port = 11111
# canal server提供metrics数据的端口
canal.metrics.pull.port = 11112
# canal server提供admin服务的端口
canal.admin.port = 11110
# canal server提供web服务的端口
canal.admin.manager = 127.0.0.1:8089

#################################################
#########  destinations  #############
#################################################
# 可配置多个destination，用逗号分隔
canal.destinations = example
# 对应instance的配置文件路径
canal.conf.dir = ../conf
# 全局的spring配置方式的文件
canal.instance.global.spring.xml = classpath:spring/default-instance.xml

#################################################
#########  zookeeper  #############
#################################################
# 单机模式不需要配置 zookeeper
canal.zkServers =

#################################################
#########  memory store  #############
#################################################
# 内存存储模式
canal.instance.memory.batch.mode = MEMSIZE
# 内存存储大小，单位：MB
canal.instance.memory.batch.size = 1024
# 内存存储最大批次大小
canal.instance.memory.batch.maxSize = 1024

#################################################
#########  meta store  #############
#################################################
# 文件存储模式（单机模式推荐）
canal.instance.meta.mode = file
# 文件存储路径
canal.instance.meta.file.data.dir = ${canal.file.data.dir:../conf}
# 文件存储刷新间隔
canal.instance.meta.file.flush.period = 1000

#################################################
#########  HA  #############
#################################################
# 单机模式不需要 HA
canal.instance.global.ha.enabled = false
```

### 3. Instance 配置文件 `canal-server/conf/example/instance.properties`

```properties
#################################################
## mysql serverId , v1.0.26+ will autoGen
## 注意：每个 instance 的 serverId 必须唯一
#################################################
canal.instance.mysql.slaveId = 1234

#################################################
## mysql 数据源配置
#################################################
canal.instance.master.address = 192.168.1.100:3306
canal.instance.master.journal.name =
canal.instance.master.position =
canal.instance.master.timestamp =
canal.instance.master.gtid =

# 数据库用户名和密码
canal.instance.dbUsername = root
canal.instance.dbPassword = your_password

# 数据库连接编码
canal.instance.connectionCharset = UTF-8

# 是否启用数据库查询
canal.instance.enableDruid = false

# 数据库连接池配置
canal.instance.rds.accesskey =
canal.instance.rds.secretkey =
canal.instance.rds.instanceId =

#################################################
## table meta tsdb info
#################################################
canal.instance.tsdb.enable = true
canal.instance.tsdb.url = jdbc:mysql://127.0.0.1:3306/canal_tsdb
canal.instance.tsdb.dbUsername = root
canal.instance.tsdb.dbPassword = your_password

#################################################
## 过滤规则（可选）
#################################################
# 只同步指定数据库
canal.instance.filter.regex = test\\..*,test2\\..*
# 排除指定数据库
canal.instance.filter.black.regex = mysql\\..*,information_schema\\..*,performance_schema\\..*,sys\\..*

#################################################
## mq config（如果使用 RocketMQ/Kafka，可选）
#################################################
# canal.mq.servers = 127.0.0.1:9876
# canal.mq.retries = 3
# canal.mq.batchSize = 50
# canal.mq.maxRequestSize = 100
# canal.mq.flatMessage = true
# canal.mq.compressionType = none
# canal.mq.acks = all
# canal.mq.partitionsNum = 3
# canal.mq.partitionHash = test\\..*
```

**重要配置说明：**

1. **canal.instance.mysql.slaveId**: 每个 instance 必须唯一，建议使用 1000-65535 之间的值
2. **canal.instance.master.address**: MySQL 服务器地址和端口
3. **canal.instance.dbUsername/password**: MySQL 数据库用户名和密码
4. **canal.instance.filter.regex**: 过滤规则，支持正则表达式
   - `test\\..*` 表示同步 test 数据库下的所有表
   - `.*\\..*` 表示同步所有数据库的所有表

### 4. 配置文件权限

```bash
# 确保配置文件可读
chmod -R 644 canal-server/conf/*
```

## MySQL 配置

### 1. 开启 binlog

编辑 MySQL 配置文件 `my.cnf` 或 `my.ini`：

```ini
[mysqld]
# 开启 binlog
log-bin=mysql-bin
# binlog 格式，必须为 ROW
binlog-format=ROW
# server-id，必须唯一
server-id=1
# binlog 过期时间（天），0 表示不过期
expire_logs_days=7
# binlog 文件大小限制
max_binlog_size=100M
```

### 2. 创建 Canal 用户

```sql
-- 创建用户
CREATE USER 'canal'@'%' IDENTIFIED BY 'canal_password';

-- 授予权限
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'canal'@'%';

-- 刷新权限
FLUSH PRIVILEGES;
```

### 3. 验证 binlog 配置

```sql
-- 查看 binlog 是否开启
SHOW VARIABLES LIKE 'log_bin';

-- 查看 binlog 格式
SHOW VARIABLES LIKE 'binlog_format';

-- 查看当前 binlog 文件
SHOW MASTER STATUS;
```

## 验证部署

### 1. 检查容器状态

```bash
docker ps | grep canal-server
```

### 2. 查看日志

```bash
# 查看容器日志
docker logs -f canal-server

# 或查看挂载的日志文件
tail -f canal-server/logs/canal/canal.log
tail -f canal-server/logs/example/example.log
```

### 3. 测试连接

使用 Canal 客户端测试连接（需要 Canal Java 客户端）：

```java
// 简单测试代码
CanalConnector connector = CanalConnectors.newSingleConnector(
    new InetSocketAddress("127.0.0.1", 11111),
    "example",
    "",
    ""
);
connector.connect();
connector.subscribe(".*\\..*");
connector.rollback();
```

### 4. 使用管理界面（可选）

Canal 1.1.8 提供了管理界面，访问：
- 地址：http://localhost:8089
- 默认用户名/密码：admin/admin

## 常见问题

### 1. 容器启动失败

**问题**：容器启动后立即退出

**解决**：
```bash
# 查看详细日志
docker logs canal-server

# 检查配置文件是否正确
docker exec -it canal-server cat /home/admin/canal-server/conf/canal.properties
```

### 2. 连接 MySQL 失败

**问题**：日志显示 "Connection refused" 或 "Access denied"

**解决**：
- 检查 MySQL 地址和端口是否正确
- 检查 MySQL 用户权限是否足够
- 检查 MySQL 是否允许远程连接（bind-address 配置）
- 检查防火墙设置

### 3. 无法获取 binlog

**问题**：日志显示 "binlog not found" 或 "position not found"

**解决**：
- 确认 MySQL binlog 已开启
- 确认 binlog_format 为 ROW
- 检查 MySQL 用户是否有 REPLICATION SLAVE 权限
- 尝试重置 position（清空 meta.dat 文件）

### 4. 内存不足

**问题**：容器频繁重启或 OOM

**解决**：
```bash
# 增加 Docker 内存限制
docker run -d \
  --name canal-server \
  --memory="2g" \
  --memory-swap="2g" \
  ...
```

### 5. 配置文件不生效

**问题**：修改配置文件后不生效

**解决**：
```bash
# 重启容器
docker restart canal-server

# 或重新创建容器
docker-compose down
docker-compose up -d
```

### 6. 端口冲突

**问题**：端口 11111 或 8089 已被占用

**解决**：
```yaml
# 修改 docker-compose.yml 中的端口映射
ports:
  - "11112:11111"  # 将本地端口改为 11112
  - "8090:8089"    # 将本地端口改为 8090
```

## 完整部署示例

### 目录结构

```
canal-deployment/
├── docker-compose.yml
└── canal-server/
    ├── conf/
    │   ├── canal.properties
    │   └── example/
    │       └── instance.properties
    └── logs/
```

### 一键部署脚本

创建 `deploy.sh`：

```bash
#!/bin/bash

echo "开始部署 Canal Server..."

# 创建目录
mkdir -p canal-server/conf/example
mkdir -p canal-server/logs

# 检查配置文件是否存在
if [ ! -f "canal-server/conf/canal.properties" ]; then
    echo "错误: 配置文件不存在，请先创建配置文件"
    exit 1
fi

# 启动服务
docker-compose up -d

# 等待服务启动
sleep 5

# 检查服务状态
if docker ps | grep -q canal-server; then
    echo "Canal Server 启动成功！"
    echo "查看日志: docker-compose logs -f canal-server"
else
    echo "Canal Server 启动失败，请查看日志: docker logs canal-server"
    exit 1
fi
```

## 与同步服务集成

配置完成后，在同步服务的 `application.properties` 中配置：

```properties
# Canal 配置
canal.host=127.0.0.1
canal.port=11111
canal.destination=example
canal.username=
canal.password=
```

## 监控和维护

### 1. 查看运行状态

```bash
# 查看容器状态
docker stats canal-server

# 查看日志
docker logs --tail 100 -f canal-server
```

### 2. 备份配置

```bash
# 备份配置文件
tar -czf canal-config-backup-$(date +%Y%m%d).tar.gz canal-server/conf/
```

### 3. 清理日志

```bash
# 清理旧日志（保留最近7天）
find canal-server/logs -name "*.log" -mtime +7 -delete
```

## 参考资源

- [Canal 官方文档](https://github.com/alibaba/canal/wiki)
- [Canal Docker 镜像](https://hub.docker.com/r/canal/canal-server)
- [Canal 配置说明](https://github.com/alibaba/canal/wiki/AdminGuide)

