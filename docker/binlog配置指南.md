# MySQL Binlog 配置指南

## 配置步骤

### 1. 编辑 MySQL 配置文件

**Linux/Mac 系统：**
```bash
sudo vi /etc/mysql/my.cnf
# 或
sudo vi /etc/my.cnf
```

**Windows 系统：**
编辑 `my.ini` 文件（通常在 MySQL 安装目录下）

### 2. 添加配置项

在 `[mysqld]` 节点下添加以下配置：

```ini
[mysqld]
# 开启 binlog
log-bin=mysql-bin

# binlog 格式，必须为 ROW
binlog-format=ROW

# server-id，必须唯一（建议使用 1-4294967295 之间的值）
server-id=1

# binlog 过期时间（天），0 表示不过期
expire_logs_days=7

# binlog 文件大小限制（可选）
max_binlog_size=100M

# binlog 缓存大小（可选）
binlog_cache_size=1M

# 最大 binlog 缓存大小（可选）
max_binlog_cache_size=2M
```

### 3. 重启 MySQL 服务

**Linux 系统：**
```bash
# Ubuntu/Debian
sudo systemctl restart mysql
# 或
sudo service mysql restart

# CentOS/RHEL
sudo systemctl restart mysqld
# 或
sudo service mysqld restart
```

**Windows 系统：**
```bash
# 在服务管理器中重启 MySQL 服务
# 或使用命令行
net stop MySQL
net start MySQL
```

### 4. 验证配置

登录 MySQL 执行以下命令：

```sql
-- 查看 binlog 是否开启
SHOW VARIABLES LIKE 'log_bin';
-- 结果应该是 ON

-- 查看 binlog 格式
SHOW VARIABLES LIKE 'binlog_format';
-- 结果应该是 ROW

-- 查看 server-id
SHOW VARIABLES LIKE 'server_id';
-- 结果应该是你配置的值

-- 查看当前 binlog 文件
SHOW MASTER STATUS;
```

### 5. 创建 Canal 用户

```sql
-- 创建用户（如果不存在）
CREATE USER IF NOT EXISTS 'canal'@'%' IDENTIFIED BY 'canal_password';

-- 授予必要权限
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'canal'@'%';

-- 刷新权限
FLUSH PRIVILEGES;

-- 验证用户权限
SHOW GRANTS FOR 'canal'@'%';
```

**权限说明：**
- `SELECT`: 查询表结构
- `REPLICATION SLAVE`: 读取 binlog
- `REPLICATION CLIENT`: 查看 binlog 状态

### 6. 测试连接

```sql
-- 使用 Canal 用户登录测试
mysql -u canal -p -h 127.0.0.1

-- 测试查询权限
USE test;
SHOW TABLES;

-- 测试 binlog 读取权限
SHOW MASTER STATUS;
```

## 常见问题

### 问题 1: binlog 未开启

**现象：**
```sql
SHOW VARIABLES LIKE 'log_bin';
-- 结果为 OFF
```

**解决：**
1. 检查配置文件是否正确
2. 确认配置文件路径正确
3. 重启 MySQL 服务
4. 检查 MySQL 错误日志

### 问题 2: binlog_format 不是 ROW

**现象：**
```sql
SHOW VARIABLES LIKE 'binlog_format';
-- 结果为 STATEMENT 或 MIXED
```

**解决：**
1. 修改配置文件，设置 `binlog-format=ROW`
2. 重启 MySQL 服务
3. 注意：MySQL 8.0 默认就是 ROW 格式

### 问题 3: 用户权限不足

**现象：**
```
Access denied for user 'canal'@'%'
```

**解决：**
1. 检查用户是否存在
2. 重新授予权限
3. 刷新权限表

### 问题 4: 无法远程连接

**现象：**
```
Can't connect to MySQL server
```

**解决：**
1. 检查 MySQL 是否允许远程连接
2. 修改 `bind-address` 配置：
   ```ini
   bind-address = 0.0.0.0
   ```
3. 检查防火墙设置
4. 检查 MySQL 用户的主机限制（使用 `%` 允许所有主机）

## 性能优化建议

### 1. 调整 binlog 过期时间

根据数据保留需求调整：
```ini
# 保留 30 天
expire_logs_days=30
```

### 2. 设置 binlog 文件大小

根据数据量调整：
```ini
# 每个文件 500MB
max_binlog_size=500M
```

### 3. 定期清理 binlog

```sql
-- 手动清理指定日期之前的 binlog
PURGE BINARY LOGS BEFORE '2024-01-01 00:00:00';

-- 清理指定文件之前的 binlog
PURGE BINARY LOGS TO 'mysql-bin.000010';
```

## 安全建议

1. **使用强密码**：为 Canal 用户设置强密码
2. **限制访问**：如果可能，限制 Canal 用户的访问 IP
3. **最小权限**：只授予必要的权限
4. **定期审计**：定期检查用户权限

## 参考命令

```sql
-- 查看所有 binlog 文件
SHOW BINARY LOGS;

-- 查看 binlog 事件
SHOW BINLOG EVENTS;

-- 查看 binlog 事件（指定文件）
SHOW BINLOG EVENTS IN 'mysql-bin.000001';

-- 查看 binlog 事件（指定位置）
SHOW BINLOG EVENTS IN 'mysql-bin.000001' FROM 4 LIMIT 10;

-- 查看当前 binlog 位置
SHOW MASTER STATUS;

-- 查看从库状态（如果有）
SHOW SLAVE STATUS;
```

