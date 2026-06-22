# Docker 环境（实时数仓底座）

把前端链路图里的组件用 Docker 一次拉起：**MySQL(binlog) / Faker → Kafka → Flink SQL → StarRocks → Superset**。
本目录只负责「环境底座」——能起来、组件互通、Flink 连接器就位。**不含**数据生成器与 FastAPI 后端（下一步再做）。

## 版本栈（已逐个调研 + 在 `.env` 钉死）

| 组件 | 版本 | 镜像 / 制品 | 选型理由 |
|---|---|---|---|
| MySQL | 8.4 LTS | `mysql:8.4` | 8.0 已于 2026-04 EOL；8.4 为 LTS（支持到约 2032）。Flink CDC 3.6 支持 8.4+ |
| Kafka | 4.3.0 | `apache/kafka:4.3.0` | 官方镜像，KRaft 单节点（4.x 已移除 ZooKeeper） |
| Flink | 1.20（java17） | `flink:1.20-java17` + 连接器 | **受 StarRocks 连接器约束封顶 1.20**；1.20 是 1.x 末代 LTS |
| Flink Kafka 连接器 | 3.3.0-1.20 | `flink-sql-connector-kafka` | 对应 Flink 1.20 |
| Flink MySQL CDC | 3.6.0-1.20 | `flink-sql-connector-mysql-cdc` + `mysql-connector-j:8.4.0` | 3.6 起 CDC SQL 连接器按 Flink 版本分发；jar 因 GPL 不含 JDBC，需单独补驱动 |
| StarRocks Flink 连接器 | 1.2.14_flink-1.20 | `flink-connector-starrocks` | 最新连接器，支持 Flink 1.16–1.20，**无 2.x** |
| StarRocks | 4.0.2 | `starrocks/allin1-ubuntu:4.0.2` | FE+BE 一体，适合本地；4.0 查询性能显著优于 3.x |
| Superset | 6.1.0 | `apache/superset:6.1.0` + `starrocks` 方言 | 精简单容器 + SQLite 元数据 |

> **关键约束**：StarRocks 的 Flink 连接器最新版只支持到 Flink 1.20，没有 Flink 2.x。StarRocks 是链路核心 sink，
> 所以整条 Flink 栈锁定 1.20。改版本只动 `.env`。

## 前置条件

- **Docker Desktop（WSL2 后端）**；给 Docker 分配 **≥ 12GB 内存**（StarRocks 4.0 BE 较吃内存，整栈约 10–13GB）。
- **StarRocks BE 需要 `vm.max_map_count ≥ 2000000`**，否则 BE 起不来。WSL2 下先执行一次：

  ```powershell
  wsl -d docker-desktop sysctl -w vm.max_map_count=2000000
  ```

  （重启 Docker 后会复位；要持久化可写进 `%UserProfile%\.wslconfig` 的 `[wsl2] kernelCommandLine = sysctl.vm.max_map_count=2000000`）

## 启动

```powershell
cd docker
docker compose up -d --build      # 首次会构建 flink / superset 镜像并拉取连接器 jar
docker compose ps                 # 期望全部 healthy / running，两个 *-init 显示 exited(0)
```

带上可选 Kafka UI：

```powershell
docker compose --profile tools up -d
```

停止 / 清空：

```powershell
docker compose down               # 停止（保留数据卷）
docker compose down -v            # 连数据卷一起删（彻底重置）
```

## 端口一览

| 服务 | 宿主端口 | 用途 |
|---|---|---|
| MySQL | **13306** | 业务库（root / `.env` 中密码；CDC 账号 `flinkcdc`/`flinkcdc123`）。宿主 3306 常被本机 MySQL 占用，故映射到 13306；容器内仍是 3306 |
| Kafka | **19092** | 宿主访问 bootstrap（容器内用 `kafka:29092`）。宿主 9092 落在 Windows 保留端口区间(9066-9165)，故映射到 19092 |
| Flink JobManager | 8081 | Flink Web UI |
| Flink SQL Gateway | 8083 | REST 提交 SQL（留给后端） |
| StarRocks | 9030 / 8030 / 8040 / 8080 | 查询(MySQL协议) / FE http / BE http / Stream Load（root 无密码） |
| Superset | 8088 | BI（admin / `.env` 中 `SUPERSET_ADMIN_PASSWORD`，默认 admin） |
| Kafka UI（可选） | 8085 | 浏览 topic / 消息 |

## 验证环境就绪

- **Flink**：浏览器开 <http://localhost:8081>（TaskManager 在线）；`curl http://localhost:8083/v1/info` 返回版本。
- **Kafka**：`docker compose logs kafka-init` 看到 4 个 topic（ods_user_event / ods_user_cdc / ods_order_cdc / dwd_order_enrich）。
- **MySQL**：`docker exec -it dwh-mysql mysql -uroot -p<密码> -e "SHOW VARIABLES LIKE 'log_bin'; SHOW DATABASES;"`（log_bin=ON，含 shop/ucenter）。
- **StarRocks**：`docker exec -it dwh-starrocks mysql -uroot -P9030 -h127.0.0.1 -e "SHOW BACKENDS\G SHOW DATABASES;"`（BE Alive=true，含 dwh 库）。
- **Superset**：<http://localhost:8088> 登录后，Settings → Database Connections → + DATABASE，连接串
  `starrocks://root@starrocks:9030/dwh`，测试连通。

## 容器内连接地址（写 Flink SQL 时用）

Flink 跑在 Docker 网络内，连接其它组件要用**服务名**而非 `127.0.0.1`：

| 目标 | 在 Flink SQL `WITH` 里用 |
|---|---|
| Kafka | `'properties.bootstrap.servers' = 'kafka:29092'` |
| MySQL CDC | `'hostname' = 'mysql'`, `'port' = '3306'`, `'username' = 'flinkcdc'`, `'password' = 'flinkcdc123'` |
| StarRocks sink | `'jdbc-url' = 'jdbc:mysql://starrocks:9030'`, `'load-url' = 'starrocks:8080'` |

> 前端 mock 里的 `127.0.0.1` 是给「宿主上的后端」示意用的；容器之间务必用服务名。

## 不在本环境范围

Faker 数据生成器、MySQL→Kafka 的 CDC 采集任务、FastAPI 后端、端到端跑数——均属下一步开发。
