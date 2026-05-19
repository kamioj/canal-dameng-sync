# Canal Server 配置参数分析报告

## 当前配置的环境变量

在 `docker-compose.yml` 中配置了以下环境变量：

```yaml
environment:
  canal.auto.scan: "false"
  canal.destinations: "example"
  canal.zkServers: ""
  canal.serverMode: "tcp"
```

## 参数有效性分析

### ✅ 确认有效的参数

#### 1. `canal.destinations`
- **状态**: ✅ **有效**
- **说明**: 这是 Canal Server 的标准配置参数，用于指定 destination 列表
- **默认值**: 如果未设置，Canal 会扫描 `canal.conf.dir` 目录下的所有子目录作为 destination
- **当前值**: `"example"` - 表示只启用名为 `example` 的 destination
- **验证方法**: 启动容器后，检查日志中是否只加载了 `example` destination

#### 2. `canal.zkServers`
- **状态**: ✅ **有效**
- **说明**: Zookeeper 服务器地址，用于集群模式
- **默认值**: 空字符串表示单机模式
- **当前值**: `""` - 单机模式，不使用 Zookeeper
- **验证方法**: 启动容器后，日志中应该显示单机模式启动

### ⚠️ 需要验证的参数

#### 3. `canal.auto.scan`
- **状态**: ⚠️ **可能无效或参数名不正确**
- **说明**: 
  - 在 Canal 1.1.8 中，可能不存在 `canal.auto.scan` 参数
  - 正确的参数可能是 `canal.auto.scan.interval`（自动扫描间隔，单位：秒）
  - 或者这个功能可能通过其他方式控制
- **建议**: 
  - 如果目的是禁用自动扫描，可能需要设置为 `canal.auto.scan.interval=0` 或不设置此参数
  - 如果目的是启用自动扫描，应该设置为 `canal.auto.scan.interval=5`（例如每5秒扫描一次）
- **验证方法**: 
  - 启动容器后，检查日志中是否有相关配置信息
  - 或者进入容器查看 `/home/admin/canal-server/conf/canal.properties` 文件

#### 4. `canal.serverMode`
- **状态**: ⚠️ **可能无效或参数名不正确**
- **说明**: 
  - 在 Canal 1.1.8 的官方文档中，没有明确提到 `canal.serverMode` 参数
  - Canal Server 默认就是 TCP 模式，不需要显式配置
  - 如果使用 RocketMQ/Kafka 等消息队列，配置方式不同（通过 `canal.mq.*` 系列参数）
- **建议**: 
  - 如果使用 TCP 模式（直接连接），可以删除此参数，因为这是默认模式
  - 如果使用消息队列模式，需要配置相应的 `canal.mq.*` 参数
- **验证方法**: 
  - 启动容器后，检查日志中是否有相关配置信息
  - 或者进入容器查看配置文件

## 配置建议

### 方案一：保守方案（只保留确认有效的参数）

```yaml
environment:
  canal.destinations: "example"
  canal.zkServers: ""
```

### 方案二：完整方案（包含所有可能的参数）

```yaml
environment:
  canal.destinations: "example"
  canal.zkServers: ""
  canal.auto.scan.interval: "0"  # 0 表示禁用自动扫描
  # canal.serverMode 可以删除，因为 TCP 是默认模式
```

## 验证方法

### 1. 启动容器并查看日志

```powershell
cd docker
docker compose up -d canal-server
docker compose logs -f canal-server
```

### 2. 进入容器检查配置文件

```powershell
docker exec -it canal-server bash
cat /home/admin/canal-server/conf/canal.properties | grep -E "(destinations|zkServers|auto.scan|serverMode)"
```

### 3. 检查环境变量是否生效

```powershell
docker exec canal-server env | grep canal
```

### 4. 查看 Canal 启动日志

在日志中查找以下信息：
- `canal.destinations` 的值
- `canal.zkServers` 的值
- 是否显示单机模式启动
- 是否有关于自动扫描的配置信息

## 注意事项

1. **配置文件优先级**: 
   - 如果挂载了 `canal.properties` 文件，文件中的配置会覆盖环境变量
   - 当前配置只挂载了 `instance.properties`，所以环境变量应该会生效

2. **参数格式**: 
   - 环境变量中的点号（`.`）会被 Canal 正确解析
   - 字符串值需要用引号包裹

3. **ARM64 镜像兼容性**: 
   - `canal/canal-server:v1.1.8-arm64` 镜像应该与 x86_64 版本的配置参数完全一致
   - 如果参数在 x86_64 版本中有效，在 ARM64 版本中也应该有效

## 推荐配置

基于以上分析，推荐使用以下配置：

```yaml
services:
  canal-server:
    image: canal/canal-server:v1.1.8-arm64
    container_name: canal-server
    restart: unless-stopped
    ports:
      - "11111:11111"
      - "11110:11110"
      - "11112:11112"
      - "8089:8089"
    environment:
      # 确认有效的参数
      canal.destinations: "example"
      canal.zkServers: ""  # 空字符串表示单机模式
      # 可选：如果需要禁用自动扫描
      # canal.auto.scan.interval: "0"
    volumes:
      - ./canal-server/conf/example/instance.properties:/home/admin/canal-server/conf/example/instance.properties:ro
      - ./canal-server/logs:/home/admin/canal-server/logs
```

## 总结

- ✅ `canal.destinations` 和 `canal.zkServers` 是确认有效的参数
- ⚠️ `canal.auto.scan` 和 `canal.serverMode` 需要验证是否有效
- 建议：先使用确认有效的参数，然后通过日志验证其他参数是否生效

