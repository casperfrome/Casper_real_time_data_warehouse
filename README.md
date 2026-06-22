# Casper 实时数仓 2.0

Windows 本地的 **web 端实时数仓开发平台**。前端为零依赖 MPA UI；**模拟数据流**、**数据集成**、**MySQL 配置**已接 **FastAPI 后端**真实运行（Python Faker 真实造数 / 真连业务库增删改查 → 共享 topic 总线），**Flink SQL 数据开发**直连 docker 底座的**真实 Flink SQL Gateway**（建表 / 提交流作业 / SELECT 流式取结果 / EXPLAIN 校验），**BI 数据集 / BI 搭建**读 **StarRocks** 真实产出（数据集预览样例、搭建对 `dwh` 表跑 `GROUP BY` 聚合出图并持久化看板），**数据血缘**解析真实 Flink SQL 还原全链路表/作业级依赖图 —— 打通 **ODS → Flink → StarRocks → BI** 端到端链路，由共享总线 + 真实 Kafka/Flink/StarRocks 驱动跨页联动。后端不可达时前端自动回退 mock；唯 **Flink 板块的运行/校验/作业需 docker 底座就绪**（按设计直连真实 Gateway，不做模拟回退，底座未起时该页提示「请先 docker compose up」并禁用执行类操作）。

## 链路意图

```
模拟业务数据流(Faker JSON / MySQL Binlog)
        │
        ▼
     Kafka (ODS 接入层)
        │   （JSON 直写 / Binlog 经 Flink CDC）
        ▼
   Flink SQL  ──►  DWD / DWS / ADS  ──►  StarRocks
                                            │
                                            ▼
                                    Superset BI 看板
```

## 功能模块

- **链路总览**（首页）—— 全链路拓扑 + 各节点状态 + 最近作业 / 告警
- **基础配置**
  - 模拟数据流配置 ✅ **已接后端** —— **全局右侧停靠面板**（所有页面常驻、可折叠、随时启停、停止后改配置、折叠态跨页保持）：Faker 字段 schema 真实编辑/保存、按速率真实生成、**输出格式 JSON / Avro / Debezium(binlog)**、SSE 实时输出控制台、吞吐曲线、NDJSON 导出、配置持久化
  - MySQL 配置 ✅ **已接后端** —— 真实连接测试 / 新建 / 编辑 / 删除（持久化）；数据浏览器：选连接 → 库 → 表，浏览行数据并按主键做**增删改查**（默认内置一条指向 Docker MySQL 的连接 `127.0.0.1:13306`）
  - Kafka 配置 —— 集群连接、Topic 管理；Topic **消息量/消费延迟随总线实时刷新**
- **数据集成** ✅ **已接后端** —— 以**「流转方式」为中心的链路卡片**：每个任务渲染成一条 **源 → Kafka → Flink 的可视化链路**（各阶段带状态/吞吐，Flink 阶段显示下游作业状态并可一键跳转 Flink SQL）。**新建走「流转模板画廊 + 引导表单」**，内置可扩展的三种流转方式：`json → kafka → flink`、`binlog → flink-cdc → kafka → flink`、`binlog → debezium → kafka → flink`（模板 `pattern` 随任务持久化到 `state.json`）。任务详情抽屉：改配置/schema、真实启停、**SSE 实时预览**生成记录、吞吐 sparkline、**导出 NDJSON**；按任务吞吐实时刷新。Faker JSON 按任务 schema 真实造数；**MySQL CDC 直接生成 binlog 格式变更事件**——Flink-CDC 模板为精简信封、**Debezium 模板为完整 Debezium 信封**（库表 + binlog 位点 + op + before/after + source 元数据）。后端不可达时新建/启停/预览走本地模拟
- **Flink SQL 数据开发** ✅ **已接真实 Flink SQL Gateway** —— 高度还原 VS Code 的 IDE 外壳：活动栏、文件树（ODS/DWD/DWS/ADS，新建 / 重命名 / 复制路径 / 删除，**改动持久化到后端**）、可拖拽调节宽度的侧边栏 / 高度的底部面板、多标签、**实时语法高亮编辑器**（`Ctrl+/` 注释切换、自动闭合括号/引号、`Ctrl+F` 查找高亮、工具栏一键 **SQL 格式化**）、`Ctrl+P` 快速打开、内置只读 **「示例」文件夹**（按 ODS→DWD→DWS→ADS 串起的可运行/可提交端到端示例 SQL + `操作指引.md`，`.md` 支持 **Markdown 渲染预览**）。直连 docker 底座的 Flink SQL Gateway：
  - **数据目录**（活动栏）—— 解析文件 DDL，按层级列出已定义表与字段类型，点字段/表名插入编辑器
  - **运行 / 停止**（Ctrl+Enter）—— SELECT 经 Gateway 执行、**结果实时流式回显**（SSE）：运行结果面板含 **LIVE 状态 / 累计行数 / 速率 / 耗时 / 吞吐 sparkline**、新行高亮闪入、**暂停·自动滚动·清空**控制、**changelog 操作徽标（+I/-U/+U/-D）**、一键**复制 / 导出 CSV**；流式期间该按钮变红色「停止」可随时中断查询；INSERT **提交真实 Flink 流作业**并回 jobID（常驻作业在「运行作业」面板逐个停）；DDL 即时建表
  - **校验** —— 对语句跑 `EXPLAIN`（只解析+优化不执行），错误回显到「问题」面板
  - **运行作业**（活动栏）—— 列出真实 Flink 作业（状态/层级/吞吐取自 JobManager REST），可停止、跳转 Flink Web UI、「在 BI 查看」
  - **三状态**：后端不可达→本地 mock 只读；后端在·Gateway 不可达→文件树/目录可用、执行类禁用并提示启动 docker；Gateway 就绪→全功能真实
- **数据治理**
  - 数据血缘 ✅ **解析真实 Flink SQL** —— 解析所有 SQL 文件的 `CREATE TABLE` 与 `INSERT … FROM/JOIN`，还原 **源 → ODS → DWD → DWS → ADS → StarRocks → BI** 的表级 / 作业级依赖，手绘零依赖**分层 SVG DAG**：节点按数仓分层上色、含上游物理源（MySQL 业务库 / Kafka 接入 topic）与下游 BI 看板；点节点看字段 / 上下游 / 深链（「在 Flink SQL 打开」「在 BI 查看」「看 Kafka / MySQL」），hover 高亮上下游路径；Flink 底座就绪时**边上叠加真实作业运行状态 / 吞吐**（运行中走流动动画），每 3s 刷新。纯解析存量 SQL，**离线可用**；后端不可达→回退示例血缘只读，底座未就绪→图照常、作业状态显示未知
- **数据应用**
  - BI 数据集 ✅ **已接真实 StarRocks** —— 列出 Flink 写出的 `dwh` 库表（ADS/DWS/DWD），字段（维度/度量自动判定）与**真实样例数据**预览；StarRocks 不可达时回退 mock
  - BI 搭建 ✅ **已接真实 StarRocks** —— 类 Superset：选 `dwh` 表为数据集，拖拽维度/度量到画布、或在右侧选「维度 + 度量 + 聚合（SUM/COUNT/AVG/MAX/MIN）+ 图表类型」→ 对 StarRocks 跑 **`GROUP BY` 聚合**，手写 SVG 柱/线/饼图渲染**真实结果**；「刷新数据」重查、看板（图表配置）**持久化到后端**、重进自动恢复。StarRocks 不可达时回退 mock 看板

## 启动

开发态为**双服务**：前端静态站点 + FastAPI 后端。

### 1. 后端（FastAPI）

```powershell
cd backend
pip install -r requirements.txt
python -m uvicorn app.main:app --reload --port 8000
```

- 默认监听 `http://127.0.0.1:8000`，API 前缀 `/api`，健康检查 `GET /api/health`。
- 启动时探测 Kafka（默认 `127.0.0.1:19092`，可用环境变量 `DWH_KAFKA_BOOTSTRAP` 覆盖）：可达则把数据写入**真实 Kafka**，否则用**内存总线**兜底（功能照常）。
- **Flink SQL 板块直连 docker 底座**：Flink SQL Gateway `127.0.0.1:8083`、Flink JobManager REST `127.0.0.1:8081`、StarRocks `127.0.0.1:9030`（分别可由 `DWH_FLINK_GATEWAY` / `DWH_FLINK_REST` / `DWH_STARROCKS_HOST`、`DWH_STARROCKS_PORT` 覆盖）。**需先 `docker compose up` 起底座**，Flink 板块的运行/校验/作业才可用；Flink 作业归 Flink 集群所有，后端重启会按 jobID 自动对账其状态。
- 配置与任务持久化到 `backend/data/state.json`；`status=running` 的集成任务在重启后自动恢复。

### 2. 前端（静态站点）

```powershell
python -m http.server 8123 --directory frontend
```

浏览器访问入口页：<http://localhost:8123/templates/index.html>

> - 也已配置 `.claude/launch.json`（服务名 `frontend`），可由编辑器预览面板一键启动。
> - 前端默认请求 `http://127.0.0.1:8000/api`，可用 `localStorage.dwh_api_base` 覆盖。
> - 未启动后端也能打开页面：自动回退到内置 mock 只读展示，启停类操作会提示「后端未启动」。

## 使用说明

按上面「启动」跑起后端 + 前端，浏览器打开入口页 <http://localhost:8123/templates/index.html>，左侧导航在各模块间切换。常用流程：

1. **造数据（模拟数据流）** —— 点任意页面右侧停靠的「模拟数据流」标签展开面板：填目标 Topic / 速率、选输出格式（JSON / Avro / **Debezium binlog**）、编辑字段 schema（字段名 + 类型 + faker 规则）、点「开始生成」，控制台实时滚动记录（选 Debezium 即 binlog 变更事件）、看吞吐曲线；可「导出 NDJSON」。面板跨页常驻，停止后才能改配置。
2. **接入 ODS（数据集成）** —— 「**+ 新建流转**」：先在**流转模板画廊**选一种流转方式（`json→kafka→flink` / `binlog→flink-cdc→kafka→flink` / `binlog→debezium→kafka→flink`），再按模板**引导表单**填写（CDC 模板选 MySQL 连接 + `库.表` 如 `shop.orders`；填目标 Topic、速率、字段 schema）→ 创建并启动。每个任务以**链路卡片**呈现，点卡片的「配置」图标打开详情抽屉：改 schema、启停、**SSE 实时预览**生成记录（CDC 即 binlog envelope，Debezium 模板为完整信封）、看吞吐曲线、**导出 NDJSON**。运行中配置锁定，停止后可改。
3. **配业务库（MySQL 配置）** —— 新建/测试连接（默认内置一条指向 Docker MySQL 的 `127.0.0.1:13306`）；数据浏览器：选连接 → 库 → 表，按主键对真实业务库做增删改查。
4. **看 Topic（Kafka 配置）** —— 集群与 Topic 管理；Topic 的消息量 / 消费延迟随总线实时刷新。
5. **Flink SQL 数据开发**（需先起 docker 底座）—— 类 VS Code IDE：新手可先打开只读「**示例**」文件夹里的 `操作指引.md`（自动 Markdown 预览）照着走；在「数据目录」浏览源/汇表；打开 `dwd_order_enrich.sql` 点「运行」即向真实 Flink 提交流作业（CDC `shop.orders`+`ucenter.users` 关联 → 写 StarRocks `dwh.dwd_order_enrich`），「运行作业」看真实状态/吞吐；运行一条 `SELECT … FROM ods_order_cdc` 则结果实时流式回显；「校验」对语句跑 EXPLAIN。Kafka 配置 / 数据集成里点「用 Flink 开发 / 下游 Flink」可带 topic 直达本页生成建表模板。
6. **看血缘（数据血缘）** —— 进入 **数据血缘** 页：解析所有 Flink SQL 自动还原 源 → ODS → DWD → DWS → ADS → StarRocks → BI 的依赖图；点节点看字段 / 上下游、深链「在 Flink SQL 打开」「在 BI 查看」；底座就绪时运行中的作业边走流动动画并显示吞吐。
7. **看联动** —— 提交 Flink 作业后：「链路总览」的 Flink 作业 KPI / 拓扑节点 / 最近作业实时反映；「Kafka 配置」里 Flink 写出的 `dwd_order_enrich` topic 显示真实消息量；「BI 数据集」列出 StarRocks `dwh` 库真实表并预览样例、「BI 搭建」拖维度/度量对其跑聚合出图并保存看板；「数据血缘」实时反映各作业运行状态 —— ODS→Flink→StarRocks→BI 全链路打通。

> 模拟数据流、数据集成、MySQL 配置、Kafka Topic 计数已接真实后端并共享 topic 总线；**Flink SQL 直连真实 Flink Gateway、BI 数据集读真实 StarRocks**，跨页联动。**未启动后端**：页面回退本地 mock 只读；**未起 docker 底座**：Flink 板块文件树/数据目录仍可用，运行/校验/作业按设计禁用并提示启动 docker。

## Docker 环境（链路底座）

前端链路图里的组件已用 Docker 配好一套可一键拉起的底座：**MySQL(binlog) / Faker → Kafka → Flink SQL → StarRocks → Superset**。仅含环境本身（组件互通、Flink 连接器就位），暂不含数据生成器与 FastAPI 后端。

```powershell
cd docker
docker compose up -d --build
```

- 版本均在 `docker/.env` 钉死（受 StarRocks 连接器约束，Flink 锁定 1.20）。
- 宿主端口：MySQL `13306`、Kafka `19092`、Flink UI `8081`、Flink SQL Gateway `8083`、StarRocks `9030/8030/8080`、Superset `8088`（MySQL/Kafka 因本机端口占用与 Windows 保留区间做了改映射，容器内端口不变）。
- 前置条件、验证步骤、容器内连接地址详见 [`docker/README.docker.md`](docker/README.docker.md)。

> StarRocks BE 需要 WSL2 先设 `vm.max_map_count ≥ 2000000`，建议给 Docker 分配 ≥ 12GB 内存。

## 目录结构

```
frontend/
├── templates/                  # 每个功能模块一个 HTML（MPA 多页面）
│   ├── index.html              # 链路总览（首页）
│   ├── mysql-config.html       # MySQL 配置
│   ├── kafka-config.html       # Kafka 配置
│   ├── data-integration.html   # 数据集成
│   ├── flink-sql.html          # Flink SQL 数据开发（IDE）
│   ├── lineage.html            # 数据血缘（数据治理）
│   ├── bi-dataset.html         # BI 数据集
│   └── bi-builder.html         # BI 搭建
└── assets/
    ├── css/
    │   ├── theme.css           # design tokens（iOS 浅色）
    │   ├── base.css            # reset + 应用外壳布局
    │   ├── components.css      # 通用组件
    │   ├── pages.css           # 页面级组合样式（非 IDE 页）
    │   └── ide.css             # Flink SQL IDE 深色专属
    └── js/
        ├── layout.js           # 注入侧边栏/顶栏外壳，派发 shell:ready
        ├── nav.js              # 侧边栏导航数据与渲染
        ├── ui.js               # window.UI：toast/modal/drawer/segmented/tabs + 手写 SVG 图表
        ├── mock-data.js        # window.MOCK：全站共享假数据（后端不可达时的回退源）
        ├── flow-patterns.js    # window.FLOW_PATTERNS：数据集成「流转方式」模板（数据驱动，可扩展）
        ├── api.js              # window.API：后端 get/put/post/del + SSE + 可达探测
        ├── mock-stream-dock.js # 模拟数据流全局右侧停靠控件（所有页面常驻、自注入样式）
        └── page-*.js           # 各页面逻辑

backend/                        # FastAPI 后端（模拟数据流 + 数据集成 + MySQL + Flink）
├── requirements.txt           # fastapi / uvicorn / faker / kafka-python / pydantic / pymysql / requests
├── data/                      # 运行时持久化（state.json，首次运行自动生成）
└── app/
    ├── main.py                # FastAPI 入口：CORS + 路由 + 总线/引擎生命周期 + Flink 底座探测
    ├── config.py              # 数据目录、Kafka / Flink Gateway / Flink REST / StarRocks 地址与参数
    ├── store.py               # JSON 持久化：流配置 + 集成任务 + topic 元数据 + Flink 文件树/作业 + BI 看板（带种子版本迁移）
    ├── models.py              # pydantic 模型
    ├── faker_rules.py         # 把 faker 规则串编译为可调用（不用 eval）
    ├── bus.py                 # MessageBus：内存总线 / KafkaBus（自动探测切换）+ 真实 Kafka 端偏移
    ├── generator.py           # 异步速率生成引擎 + CDC / binlog 格式变更事件工厂
    ├── services.py            # 存储/引擎/总线粘合层（按任务 schema 选 Faker / binlog 工厂）
    ├── sse.py                 # 共享 SSE：订阅某 topic 实时推流（模拟数据流 + 数据集成预览复用）
    ├── db.py                  # MySQL 操作层（PyMySQL）：连接测试 / 浏览库表 / 行级增删改查
    ├── flink_gateway.py       # Flink SQL Gateway(:8083) REST 客户端：会话 / 建表 / 提交 / 取结果 / EXPLAIN 校验
    ├── flink_rest.py          # Flink JobManager(:8081) REST：作业状态 / 吞吐 / 取消
    ├── starrocks.py           # StarRocks(:9030) 只读查询（PyMySQL）：列表 / 列 / 样例行 / GROUP BY 聚合，供 BI 数据集与 BI 搭建
    └── routers/               # mock_stream / integration / topics / mysql / flink 五组 API
                               #   flink 还含 GET /api/flink/lineage：解析 SQL 出表/作业级血缘（供数据血缘页，离线可用）

docker/                         # 链路底座环境（docker compose）
├── .env                        # 组件版本与凭据（集中钉死）
├── docker-compose.yml          # MySQL / Kafka / Flink / StarRocks / Superset 编排
├── README.docker.md            # 启动、前置条件、端口、验证、容器内连接地址
├── flink/Dockerfile            # Flink 1.20 + 预置 Kafka / MySQL-CDC / StarRocks 连接器
├── mysql/                      # binlog 配置 + 建库建表建 CDC 账号
├── starrocks/init/             # 建 dwh 库与 ADS/DWS/DWD 表
└── superset/                   # 自定义镜像(装 starrocks 方言) + 单容器启动脚本
```

## 设计约定

- **MPA 多页面**：每个模块一个 HTML；HTML 仅写 `<main class="content">` 正文，靠 `body[data-page]` / `data-title` 驱动，外壳由 `layout.js` + `nav.js` 注入。
- **零第三方库**：无 CDN、无构建，编辑器 / 图表 / 拖拽全部纯手写 HTML+CSS+JS。
- **配色**：应用主体 iOS 浅色（tokens 在 `theme.css`），唯独 Flink SQL 编辑区用 VS Code 深色（`ide.css`）。
- **体感**：统一 iOS 缓动 `cubic-bezier(.32,.72,0,1)`，简约不花哨。
- **共享层**：所有页面从 `window.MOCK` 取数、用 `window.UI` 做反馈，避免重复造轮子。

## 后续规划

- ✅ 已完成：模拟数据流（完整，全局停靠面板）、数据集成（完整：流转方式链路卡片、模板画廊新建、每任务 schema 编辑、SSE 实时预览、吞吐曲线、NDJSON 导出、binlog 格式 CDC）、MySQL 配置（连接管理 + 数据增删改查）接入 FastAPI 后端，共享 topic 总线驱动跨页联动。
- ✅ 已完成：**Flink SQL 数据开发**直连真实 Flink SQL Gateway（建表 / 提交流作业 / SELECT 流式取结果 / EXPLAIN 校验 / 数据目录 / 作业视图），**真实 MySQL CDC → Flink → StarRocks** 跑通；**BI 数据集**读 StarRocks 真实产出、**BI 搭建**对 `dwh` 表跑 `GROUP BY` 聚合出图并持久化看板（链路最后一环闭合）；总览 / Kafka 配置实时反映 Flink 作业与产出 topic，跨页深链直达。
- ✅ 已完成：**数据治理 · 数据血缘**——解析真实 Flink SQL（DDL + `INSERT … FROM/JOIN`）还原 源 → ODS → DWD → DWS → ADS → StarRocks → BI 表/作业级依赖图，手绘分层 SVG DAG，叠加真实作业状态 / 吞吐，节点深链直达 Flink SQL / BI / Kafka / MySQL（离线回退示例血缘）。
- 数据治理深化：**数据质量监控**（StarRocks 表空值率 / 行数异常 / 新鲜度规则 + 真实告警）、字段级血缘、SQL 影响分析。
- 继续深化：Superset 集成、Flink 作业 checkpoint / 失败告警、StarRocks 物化视图。
- 数据集成强化：真实 consumer lag、断点续传、从 MySQL 表自动推断 schema、更多源类型。
