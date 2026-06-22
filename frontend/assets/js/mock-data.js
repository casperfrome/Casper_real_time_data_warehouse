/* ============================================================
   mock-data.js —— window.MOCK
   全站共享假数据（后端 FastAPI 接通前的桩数据来源）。
   各页面统一从这里取数，避免重复造数据。
   ============================================================ */
(function () {
  "use strict";

  var MOCK = {};

  /* ---------- 总览 KPI ---------- */
  MOCK.kpis = [
    { key: "sources", label: "数据源", value: 3, icon: "database", delta: "+1 本周", up: true },
    { key: "topics", label: "Kafka Topic", value: 12, icon: "server", delta: "稳定", up: true },
    { key: "jobs", label: "Flink 作业", value: 7, icon: "code", delta: "6 运行 / 1 停止", up: true },
    { key: "tables", label: "StarRocks 表", value: 24, icon: "table", delta: "+3 本周", up: true },
    { key: "dashboards", label: "BI 看板", value: 5, icon: "layout", delta: "+2 本周", up: true }
  ];

  /* ---------- 链路拓扑节点（总览 SVG 用） ---------- */
  MOCK.pipeline = [
    { id: "src", title: "业务数据流", sub: "Faker / MySQL Binlog", icon: "zap", status: "running" },
    { id: "kafka", title: "Kafka", sub: "ODS 接入层", icon: "server", status: "running" },
    { id: "flink", title: "Flink SQL", sub: "DWD · DWS · ADS", icon: "code", status: "running" },
    { id: "sr", title: "StarRocks", sub: "明细 / 汇总存储", icon: "database", status: "running" },
    { id: "superset", title: "Superset", sub: "BI 看板", icon: "chart", status: "idle" }
  ];

  /* ---------- 最近作业 / 告警 ---------- */
  MOCK.recentJobs = [
    { name: "dwd_order_enrich", layer: "DWD", status: "running", qps: "1.2k", ts: "12:31:08" },
    { name: "dws_user_trade_1d", layer: "DWS", status: "running", qps: "860", ts: "12:30:55" },
    { name: "ads_gmv_realtime", layer: "ADS", status: "running", qps: "412", ts: "12:30:40" },
    { name: "ods_user_cdc", layer: "ODS", status: "running", qps: "2.0k", ts: "12:29:11" },
    { name: "dws_item_pv_1h", layer: "DWS", status: "stopped", qps: "—", ts: "11:58:02" }
  ];
  MOCK.alerts = [
    { level: "warn", text: "Topic ods_user_log 消费延迟 8s", ts: "12:28" },
    { level: "info", text: "Checkpoint 完成 (dwd_order_enrich)", ts: "12:25" },
    { level: "error", text: "作业 dws_item_pv_1h 已停止", ts: "11:58" }
  ];

  /* ---------- 模拟数据流：默认 schema ---------- */
  MOCK.mockStream = {
    topic: "ods_user_event",
    rate: 50,
    format: "JSON",
    schema: [
      { field: "user_id", type: "int", faker: "pyint(1,100000)" },
      { field: "user_name", type: "string", faker: "name()" },
      { field: "event", type: "string", faker: "random_element([view,click,buy])" },
      { field: "amount", type: "double", faker: "pyfloat(2)" },
      { field: "city", type: "string", faker: "city()" },
      { field: "ts", type: "timestamp", faker: "unix_time()" }
    ],
    sample: {
      user_id: 80421, user_name: "Olivia Carter", event: "buy",
      amount: 268.5, city: "Shanghai", ts: "2026-06-14T12:31:08Z"
    }
  };

  /* ---------- MySQL 连接 ---------- */
  MOCK.mysql = [
    { name: "biz_master", host: "127.0.0.1", port: 3306, db: "shop", user: "root", cdc: true, status: "ok" },
    { name: "user_center", host: "127.0.0.1", port: 3307, db: "ucenter", user: "app", cdc: true, status: "ok" },
    { name: "legacy_erp", host: "192.168.1.20", port: 3306, db: "erp", user: "reader", cdc: false, status: "fail" }
  ];

  /* ---------- Kafka ---------- */
  MOCK.kafka = {
    bootstrap: "127.0.0.1:9092",
    protocol: "PLAINTEXT",
    topics: [
      { name: "ods_user_event", partitions: 3, replicas: 1, lag: 0, layer: "ODS" },
      { name: "ods_user_cdc", partitions: 3, replicas: 1, lag: 120, layer: "ODS" },
      { name: "ods_order_cdc", partitions: 6, replicas: 1, lag: 0, layer: "ODS" },
      { name: "dwd_order_enrich", partitions: 3, replicas: 1, lag: 5, layer: "DWD" }
    ]
  };

  /* ---------- 数据集成任务（schema 供离线回退合成记录） ---------- */
  MOCK.integrations = [
    { name: "user_event_faker", source: "Faker JSON", target: "ods_user_event", mode: "实时", status: "running",
      pattern: "json-kafka-flink",
      schema: [
        { field: "user_id", type: "int", faker: "pyint(1,100000)" },
        { field: "user_name", type: "string", faker: "name()" },
        { field: "event", type: "string", faker: "random_element([view,click,buy])" },
        { field: "amount", type: "double", faker: "pyfloat(2)" },
        { field: "city", type: "string", faker: "city()" },
        { field: "ts", type: "timestamp", faker: "unix_time()" }
      ] },
    { name: "order_cdc", source: "MySQL · shop.orders", target: "ods_order_cdc", mode: "CDC", status: "running",
      pattern: "binlog-cdc-kafka-flink",
      schema: [
        { field: "order_id", type: "int", faker: "pyint(1,1000000)" },
        { field: "user_id", type: "int", faker: "pyint(1,100000)" },
        { field: "amount", type: "double", faker: "pyfloat(2)" },
        { field: "pay_status", type: "string", faker: "random_element([CREATED,PAID,CANCELLED])" },
        { field: "city", type: "string", faker: "city()" }
      ] },
    { name: "user_cdc", source: "MySQL · ucenter.users", target: "ods_user_cdc", mode: "CDC", status: "running",
      pattern: "binlog-debezium-kafka-flink",
      schema: [
        { field: "user_id", type: "int", faker: "pyint(1,100000)" },
        { field: "user_name", type: "string", faker: "name()" },
        { field: "email", type: "string", faker: "email()" },
        { field: "city", type: "string", faker: "city()" }
      ] },
    { name: "erp_sync", source: "MySQL · erp.stock", target: "ods_erp_stock", mode: "CDC", status: "stopped",
      pattern: "binlog-cdc-kafka-flink",
      schema: [
        { field: "sku", type: "int", faker: "pyint(1,999999)" },
        { field: "qty", type: "int", faker: "pyint(0,5000)" },
        { field: "warehouse", type: "string", faker: "random_element([WH-A,WH-B,WH-C])" }
      ] }
  ];

  /* ---------- Flink SQL：文件树 + 内容 ---------- */
  MOCK.flinkTree = [
    { dir: "ods", layer: "ODS", files: ["ods_user_event.sql", "ods_order_cdc.sql"] },
    { dir: "dwd", layer: "DWD", files: ["dwd_order_enrich.sql"] },
    { dir: "dws", layer: "DWS", files: ["dws_user_trade_1d.sql", "dws_item_pv_1h.sql"] },
    { dir: "ads", layer: "ADS", files: ["ads_gmv_realtime.sql"] }
  ];
  MOCK.flinkFiles = {
    "dwd_order_enrich.sql":
      "-- DWD 订单明细加宽：关联用户维度\n" +
      "INSERT INTO dwd_order_enrich\n" +
      "SELECT\n" +
      "    o.order_id,\n" +
      "    o.user_id,\n" +
      "    u.user_name,\n" +
      "    u.city,\n" +
      "    o.amount,\n" +
      "    o.pay_status,\n" +
      "    o.event_time\n" +
      "FROM ods_order_cdc AS o\n" +
      "LEFT JOIN ods_user_event /*+ OPTIONS('lookup.cache'='LRU') */ AS u\n" +
      "    ON o.user_id = u.user_id\n" +
      "WHERE o.amount > 0;\n",
    "ods_user_event.sql":
      "-- ODS 用户行为事件，消费 Kafka\n" +
      "CREATE TABLE ods_user_event (\n" +
      "    user_id   INT,\n" +
      "    user_name STRING,\n" +
      "    event     STRING,\n" +
      "    amount    DOUBLE,\n" +
      "    city      STRING,\n" +
      "    ts        TIMESTAMP(3),\n" +
      "    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND\n" +
      ") WITH (\n" +
      "    'connector' = 'kafka',\n" +
      "    'topic' = 'ods_user_event',\n" +
      "    'properties.bootstrap.servers' = '127.0.0.1:9092',\n" +
      "    'format' = 'json',\n" +
      "    'scan.startup.mode' = 'latest-offset'\n" +
      ");\n",
    "ods_order_cdc.sql":
      "-- ODS 订单，MySQL CDC\n" +
      "CREATE TABLE ods_order_cdc (\n" +
      "    order_id   BIGINT,\n" +
      "    user_id    INT,\n" +
      "    amount     DECIMAL(10,2),\n" +
      "    pay_status STRING,\n" +
      "    event_time TIMESTAMP(3),\n" +
      "    PRIMARY KEY (order_id) NOT ENFORCED\n" +
      ") WITH (\n" +
      "    'connector' = 'mysql-cdc',\n" +
      "    'hostname' = '127.0.0.1',\n" +
      "    'port' = '3306',\n" +
      "    'database-name' = 'shop',\n" +
      "    'table-name' = 'orders'\n" +
      ");\n",
    "dws_user_trade_1d.sql":
      "-- DWS 用户当日交易汇总\n" +
      "INSERT INTO dws_user_trade_1d\n" +
      "SELECT\n" +
      "    user_id,\n" +
      "    COUNT(*)        AS order_cnt,\n" +
      "    SUM(amount)     AS gmv,\n" +
      "    MAX(event_time) AS last_time\n" +
      "FROM dwd_order_enrich\n" +
      "GROUP BY user_id;\n",
    "dws_item_pv_1h.sql":
      "-- DWS 商品小时级 PV（窗口聚合）\n" +
      "INSERT INTO dws_item_pv_1h\n" +
      "SELECT\n" +
      "    item_id,\n" +
      "    TUMBLE_START(ts, INTERVAL '1' HOUR) AS win_start,\n" +
      "    COUNT(*) AS pv\n" +
      "FROM ods_user_event\n" +
      "GROUP BY item_id, TUMBLE(ts, INTERVAL '1' HOUR);\n",
    "ads_gmv_realtime.sql":
      "-- ADS 实时 GMV 大盘\n" +
      "INSERT INTO ads_gmv_realtime\n" +
      "SELECT\n" +
      "    city,\n" +
      "    SUM(gmv)      AS total_gmv,\n" +
      "    SUM(order_cnt) AS total_orders\n" +
      "FROM dws_user_trade_1d t\n" +
      "JOIN dim_city d ON t.city = d.city\n" +
      "GROUP BY city;\n"
  };

  /* ---------- Flink SQL：内置「示例」文件夹（只读，前端注入，不落库） ----------
     一组可运行 / 可提交的端到端示例 + 操作指引.md。连接参数对齐 docker 底座与后端
     store 的规范定义，引用后端 catalog 已预注册的源/汇表（ods_order_cdc /
     ods_user_cdc / ods_user_event / dwd_order_enrich / dws_user_trade_1d /
     ads_gmv_realtime），故真实底座就绪时这些示例可直接「运行 / 提交」。 */
  var EX_GUIDE = [
    "# Flink SQL 示例 · 操作指引",
    "",
    "> 本「示例」文件夹为**只读**演示：一组可运行 / 可提交的 Flink SQL，按",
    "> `ODS → DWD → DWS → ADS` 串起实时数仓链路。想改写请把内容复制到 `ods/dwd/…` 目录。",
    "",
    "---",
    "",
    "## 0. 前置：起底座",
    "",
    "运行 / 提交 / 校验需要**真实 Flink 底座**。三步起环境：",
    "",
    "1. 起 docker 底座（MySQL / Kafka / Flink / StarRocks）：",
    "",
    "```powershell",
    "cd docker",
    "docker compose up -d --build",
    "```",
    "",
    "2. 起后端（FastAPI）：",
    "",
    "```powershell",
    "cd backend",
    "python -m uvicorn app.main:app --reload --port 8000",
    "```",
    "",
    "3. 起前端静态站点，并打开本页：",
    "",
    "```powershell",
    "python -m http.server 8123 --directory frontend",
    "```",
    "",
    "> 状态栏会显示底座连通性：**绿色** = Gateway 已连接、可运行；**红色** = 请先 `docker compose up`。",
    "> 端口与容器内连接地址详见 [docker/README.docker.md](../../docker/README.docker.md)。",
    "",
    "---",
    "",
    "## 1. 启动数据流（造数）",
    "",
    "任意页面**右侧**的「模拟数据流」停靠面板：",
    "",
    "- 填**目标 Topic**（如 `ods_user_event`）、**速率**（条/秒）、**输出格式**（JSON / Avro / Debezium）",
    "- 编辑**字段 Schema**（字段名 + 类型 + faker 规则）",
    "- 点 **开始生成** —— 控制台 SSE 实时滚动、吞吐曲线跳动；可**导出 NDJSON**",
    "",
    "> 面板跨页常驻；运行中配置锁定，**停止后**才能改。",
    "",
    "## 2. 配置数据集成（接入 ODS）",
    "",
    "进入 **数据集成** 页：",
    "",
    "1. 点 **+ 新建集成任务**",
    "2. 选**源类型**：",
    "",
    "| 源类型 | 源填写 | 产出 |",
    "| --- | --- | --- |",
    "| Faker JSON | 字段 schema | JSON 流 → 目标 Topic |",
    "| MySQL CDC | `库.表`（如 `shop.orders`） | binlog 变更事件 → 目标 Topic |",
    "",
    "3. 填**目标 Topic** 与**速率** → 创建并启动",
    "4. 点任务行的**配置**图标 → 抽屉里改 schema、启停、**SSE 实时预览**、导出 NDJSON",
    "",
    "## 3. 使用这些 Flink SQL",
    "",
    "先在活动栏 **数据目录** 浏览已定义的源 / 汇表，再按序操作：",
    "",
    "1. `01_ODS_CDC源表.sql` / `02_ODS_Kafka源表.sql` —— 点**运行**幂等建表（这些表后端已预注册）",
    "2. `03_DWD_订单加宽.sql` —— 点**运行**：双流 JOIN 写 StarRocks，**提交流作业**返回 jobID",
    "3. `04_DWS_用户交易汇总.sql`、`05_ADS_GMV大盘.sql` —— 同理提交聚合作业",
    "4. `06_运行SELECT预览.sql` —— 点**运行**：结果在下方「运行结果」面板**流式回显**",
    "",
    "到活动栏 **运行作业** 看真实状态 / 吞吐，点「在 BI 查看」跳到 **数据应用** 出图。",
    "",
    "> **快捷键**：`Ctrl+Enter` 运行 · `Ctrl+S` 保存 · `Ctrl+P` 快速打开 · `Ctrl+F` 查找 · `Ctrl+/` 注释。",
    "",
    "## 4. 三状态说明",
    "",
    "- **后端不可达** → 文件树为本地 mock 只读，运行 / 校验不可用",
    "- **后端在 · Gateway 未就绪** → 文件树 / 数据目录可用，运行 / 校验 / 作业禁用（先 `docker compose up`）",
    "- **Gateway 就绪** → 全功能真实：建表 / 提交作业 / SELECT 流式取数 / EXPLAIN 校验",
    "",
    "---",
    "",
    "## 附：一条最小可跑的 SELECT",
    "",
    "```sql",
    "-- 实时读订单 CDC 流（点「运行」看流式结果）",
    "SELECT order_id, user_id, amount, pay_status",
    "FROM ods_order_cdc",
    "LIMIT 50;",
    "```",
    "",
    "读完点工具栏 **预览 / 源码** 可切换查看本文件的 Markdown 源码。"
  ].join("\n") + "\n";

  var EX_01_ODS_CDC = `-- ============================================================
-- 【ODS · 接入层】MySQL CDC 源表
-- 作用：把业务库 shop.orders / ucenter.users 的 binlog 变更实时接入
--       Flink（增 / 删 / 改都会变成 changelog 流）。
-- 前置：docker 底座已起（mysql 容器，含 CDC 账号 flinkcdc）。
-- 运行：点「运行」=> 幂等建表（CREATE TABLE IF NOT EXISTS）。
--       这两张表后端 catalog 已预注册，下游 INSERT 可直接引用。
-- ============================================================

-- 订单表：shop.orders -> ods_order_cdc
CREATE TABLE IF NOT EXISTS ods_order_cdc (
    order_id    BIGINT,
    user_id     INT,
    amount      DECIMAL(10,2),
    pay_status  STRING,
    event_time  TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector'        = 'mysql-cdc',
    'hostname'         = 'mysql',          -- docker 网络内服务名
    'port'             = '3306',
    'username'         = 'flinkcdc',       -- CDC 专用账号
    'password'         = 'flinkcdc123',
    'database-name'    = 'shop',
    'table-name'       = 'orders',
    'server-time-zone' = 'Asia/Shanghai'
);

-- 用户表：ucenter.users -> ods_user_cdc（给下游做维度关联）
CREATE TABLE IF NOT EXISTS ods_user_cdc (
    user_id    INT,
    user_name  STRING,
    city       STRING,
    updated_at TIMESTAMP(3),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector'        = 'mysql-cdc',
    'hostname'         = 'mysql',
    'port'             = '3306',
    'username'         = 'flinkcdc',
    'password'         = 'flinkcdc123',
    'database-name'    = 'ucenter',
    'table-name'       = 'users',
    'server-time-zone' = 'Asia/Shanghai'
);
`;

  var EX_02_ODS_KAFKA = `-- ============================================================
-- 【ODS · 接入层】Kafka 源表
-- 作用：消费「模拟数据流 / 数据集成」写入的 Kafka topic ods_user_event。
-- 前置：先在右侧「模拟数据流」面板（或「数据集成」任务）持续向
--       topic ods_user_event 造数，否则此表读不到数据。
-- 说明：ts 用 BIGINT（秒级 unix）存，再算出 ets 作事件时间 + watermark。
-- 运行：点「运行」=> 幂等建表；流式查询见 06_运行SELECT预览.sql。
-- ============================================================
CREATE TABLE IF NOT EXISTS ods_user_event (
    user_id   INT,
    user_name STRING,
    event     STRING,
    amount    DOUBLE,
    city      STRING,
    ts        BIGINT,
    ets AS TO_TIMESTAMP_LTZ(ts, 0),                 -- 计算列：秒级 unix -> 时间戳
    WATERMARK FOR ets AS ets - INTERVAL '5' SECOND  -- 允许 5 秒乱序
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'ods_user_event',
    'properties.bootstrap.servers' = 'kafka:29092',  -- docker 网络内地址
    'properties.group.id'          = 'flink-ods-user-event',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true',
    'scan.startup.mode'            = 'latest-offset'
);
`;

  var EX_03_DWD = `-- ============================================================
-- 【DWD · 明细层】订单明细加宽（双流 JOIN）
-- 作用：ods_order_cdc 关联 ods_user_cdc 补全 user_name / city，
--       以主键 upsert 写入 StarRocks dwh.dwd_order_enrich。
-- 运行：点「运行」=> 提交真实 Flink 流作业并返回 jobID；
--       到活动栏「运行作业」看状态 / 吞吐，或点「在 BI 查看」。
-- 前置：01 的两张 CDC 源表（catalog 已内置）+ docker 底座就绪。
-- ============================================================

-- 汇表：StarRocks dwh.dwd_order_enrich（主键 upsert）
CREATE TABLE IF NOT EXISTS dwd_order_enrich (
    order_id    BIGINT,
    user_id     INT,
    user_name   STRING,
    city        STRING,
    amount      DECIMAL(10,2),
    pay_status  STRING,
    event_time  TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector'                         = 'starrocks',
    'jdbc-url'                          = 'jdbc:mysql://starrocks:9030',
    'load-url'                          = 'starrocks:8080',
    'database-name'                     = 'dwh',
    'table-name'                        = 'dwd_order_enrich',
    'username'                          = 'root',
    'password'                          = '',
    'sink.properties.format'            = 'json',
    'sink.properties.strip_outer_array' = 'true'
);

-- 提交流作业：左流订单 LEFT JOIN 右流用户维度
INSERT INTO dwd_order_enrich
SELECT
    o.order_id,
    o.user_id,
    u.user_name,
    u.city,
    o.amount,
    o.pay_status,
    o.event_time
FROM ods_order_cdc AS o
LEFT JOIN ods_user_cdc AS u ON o.user_id = u.user_id;
`;

  var EX_04_DWS = `-- ============================================================
-- 【DWS · 汇总层】用户维度交易汇总
-- 作用：按 user_id 聚合订单数 / GMV / 最近下单时间，写 StarRocks。
-- 运行：点「运行」=> 提交聚合流作业。
-- ============================================================
CREATE TABLE IF NOT EXISTS dws_user_trade_1d (
    user_id    INT,
    order_cnt  BIGINT,
    gmv        DECIMAL(20,2),
    last_time  TIMESTAMP(3),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector'                         = 'starrocks',
    'jdbc-url'                          = 'jdbc:mysql://starrocks:9030',
    'load-url'                          = 'starrocks:8080',
    'database-name'                     = 'dwh',
    'table-name'                        = 'dws_user_trade_1d',
    'username'                          = 'root',
    'password'                          = '',
    'sink.properties.format'            = 'json',
    'sink.properties.strip_outer_array' = 'true'
);

INSERT INTO dws_user_trade_1d
SELECT
    user_id,
    COUNT(*)        AS order_cnt,
    SUM(amount)     AS gmv,
    MAX(event_time) AS last_time
FROM ods_order_cdc
GROUP BY user_id;
`;

  var EX_05_ADS = `-- ============================================================
-- 【ADS · 应用层】实时 GMV 大盘（按城市）
-- 作用：订单关联用户城市，按 city 聚合 GMV / 订单数写 StarRocks，
--       供「数据应用」的 BI 数据集 / BI 搭建出图。
-- 运行：点「运行」=> 提交流作业；随后到「数据应用」看图。
-- ============================================================
CREATE TABLE IF NOT EXISTS ads_gmv_realtime (
    city          STRING,
    total_gmv     DECIMAL(20,2),
    total_orders  BIGINT,
    PRIMARY KEY (city) NOT ENFORCED
) WITH (
    'connector'                         = 'starrocks',
    'jdbc-url'                          = 'jdbc:mysql://starrocks:9030',
    'load-url'                          = 'starrocks:8080',
    'database-name'                     = 'dwh',
    'table-name'                        = 'ads_gmv_realtime',
    'username'                          = 'root',
    'password'                          = '',
    'sink.properties.format'            = 'json',
    'sink.properties.strip_outer_array' = 'true'
);

INSERT INTO ads_gmv_realtime
SELECT
    u.city,
    SUM(o.amount)  AS total_gmv,
    COUNT(*)       AS total_orders
FROM ods_order_cdc AS o
LEFT JOIN ods_user_cdc AS u ON o.user_id = u.user_id
GROUP BY u.city;
`;

  var EX_06_SELECT = `-- ============================================================
-- 【运行 SELECT 看实时结果】
-- 作用：演示「运行」一条 SELECT —— 结果会在下方「运行结果」面板
--       以 SSE 实时流式回显（不提交作业）。
-- 前置：ods_order_cdc 已注册（catalog 内置）+ docker 底座就绪；
--       业务库 shop.orders 有数据（可用「数据集成」CDC 任务造数）。
-- 提示：流式查询会持续返回，停止请关闭标签或运行其它语句。
-- ============================================================
SELECT
    order_id,
    user_id,
    amount,
    pay_status,
    event_time
FROM ods_order_cdc
LIMIT 50;
`;

  MOCK.flinkExamples = {
    folder: {
      dir: "示例", layer: "示例", readonly: true,
      files: [
        "操作指引.md",
        "01_ODS_CDC源表.sql",
        "02_ODS_Kafka源表.sql",
        "03_DWD_订单加宽.sql",
        "04_DWS_用户交易汇总.sql",
        "05_ADS_GMV大盘.sql",
        "06_运行SELECT预览.sql"
      ]
    },
    files: {
      "操作指引.md": EX_GUIDE,
      "01_ODS_CDC源表.sql": EX_01_ODS_CDC,
      "02_ODS_Kafka源表.sql": EX_02_ODS_KAFKA,
      "03_DWD_订单加宽.sql": EX_03_DWD,
      "04_DWS_用户交易汇总.sql": EX_04_DWS,
      "05_ADS_GMV大盘.sql": EX_05_ADS,
      "06_运行SELECT预览.sql": EX_06_SELECT
    }
  };

  // 运行结果 mock
  MOCK.flinkResult = {
    columns: ["order_id", "user_id", "user_name", "city", "amount", "pay_status"],
    rows: [
      [10293, 80421, "Olivia Carter", "Shanghai", "268.50", "PAID"],
      [10294, 12044, "Liam Walsh", "Beijing", "59.90", "PAID"],
      [10295, 77310, "Noah Kim", "Shenzhen", "1280.00", "CREATED"],
      [10296, 45102, "Emma Davis", "Chengdu", "34.00", "PAID"],
      [10297, 90233, "Mason Lee", "Hangzhou", "799.00", "PAID"]
    ]
  };
  MOCK.flinkLog = [
    "12:31:01 INFO  Job submitted: dwd_order_enrich (id=a1f3...)",
    "12:31:02 INFO  Source ods_order_cdc -> 6 splits assigned",
    "12:31:03 INFO  Lookup join cache enabled (LRU, size=10000)",
    "12:31:05 INFO  Checkpoint 1 completed in 412ms",
    "12:31:08 INFO  Sink dwd_order_enrich: 5 rows emitted"
  ];

  /* ---------- BI 数据集（来自 StarRocks） ---------- */
  MOCK.datasets = [
    {
      name: "ads_gmv_realtime", layer: "ADS", rows: "1.2k",
      fields: [
        { name: "city", type: "STRING", role: "维度" },
        { name: "total_gmv", type: "DECIMAL", role: "度量" },
        { name: "total_orders", type: "BIGINT", role: "度量" }
      ],
      sample: [
        ["Shanghai", "1,284,500", "8,210"],
        ["Beijing", "1,102,300", "7,640"],
        ["Shenzhen", "964,200", "6,980"],
        ["Hangzhou", "712,800", "5,120"]
      ]
    },
    {
      name: "dws_user_trade_1d", layer: "DWS", rows: "48k",
      fields: [
        { name: "user_id", type: "INT", role: "维度" },
        { name: "order_cnt", type: "BIGINT", role: "度量" },
        { name: "gmv", type: "DECIMAL", role: "度量" },
        { name: "last_time", type: "TIMESTAMP", role: "维度" }
      ],
      sample: [
        ["80421", "12", "3,210.50", "12:31:08"],
        ["12044", "3", "180.00", "12:29:44"],
        ["77310", "8", "9,640.00", "12:30:55"]
      ]
    },
    {
      name: "dwd_order_enrich", layer: "DWD", rows: "320k",
      fields: [
        { name: "order_id", type: "BIGINT", role: "维度" },
        { name: "city", type: "STRING", role: "维度" },
        { name: "amount", type: "DECIMAL", role: "度量" },
        { name: "pay_status", type: "STRING", role: "维度" }
      ],
      sample: [
        ["10293", "Shanghai", "268.50", "PAID"],
        ["10295", "Shenzhen", "1,280.00", "CREATED"]
      ]
    }
  ];

  /* ---------- BI 图表样例数据 ---------- */
  MOCK.charts = {
    gmvByCity: [
      { label: "上海", value: 128 }, { label: "北京", value: 110 },
      { label: "深圳", value: 96 }, { label: "杭州", value: 71 },
      { label: "成都", value: 58 }, { label: "广州", value: 64 }
    ],
    gmvTrend: [{ color: "#0a84ff", points: [22, 35, 30, 48, 44, 60, 58, 72, 80] }],
    orderTrend: [{ color: "#34c759", points: [12, 18, 16, 25, 30, 28, 36, 40, 46] }],
    payShare: [
      { label: "已支付", value: 68 }, { label: "待支付", value: 21 }, { label: "已取消", value: 11 }
    ]
  };

  /* ---------- 数据血缘（后端不可达时只读回退；与 seed 链路对齐的健康快照） ---------- */
  (function () {
    function col(n, t) { return { name: n, type: t }; }
    var ORDER = [col("order_id", "BIGINT"), col("user_id", "INT"), col("amount", "DECIMAL(10,2)"),
      col("pay_status", "STRING"), col("event_time", "TIMESTAMP(3)")];
    var USER = [col("user_id", "INT"), col("user_name", "STRING"), col("city", "STRING"), col("updated_at", "TIMESTAMP(3)")];
    var EVENT = [col("user_id", "INT"), col("user_name", "STRING"), col("event", "STRING"),
      col("amount", "DOUBLE"), col("city", "STRING"), col("ts", "BIGINT")];
    var ENRICH = [col("order_id", "BIGINT"), col("user_id", "INT"), col("user_name", "STRING"),
      col("city", "STRING"), col("amount", "DECIMAL(10,2)"), col("pay_status", "STRING"), col("event_time", "TIMESTAMP(3)")];
    function node(id, name, layer, kind, cols, extra) {
      var n = { id: id, name: name, layer: layer, kind: kind, columns: cols || [],
        file: "", connector: "", topic: "", table: "", db: "", charts: 0 };
      if (extra) for (var k in extra) n[k] = extra[k];
      return n;
    }
    function edge(s, t, kind, job, status, rate) {
      return { source: s, target: t, kind: kind || "flink", job: job || "", status: status || "", rate: rate || 0 };
    }
    MOCK.lineage = {
      degraded: false,
      nodes: [
        node("shop.orders", "shop.orders", "SRC", "mysql"),
        node("ucenter.users", "ucenter.users", "SRC", "mysql"),
        node("topic:ods_user_event", "ods_user_event", "SRC", "kafka-src", [], { topic: "ods_user_event" }),
        node("ods_order_cdc", "ods_order_cdc", "ODS", "cdc", ORDER, { file: "ods_order_cdc.sql", connector: "mysql-cdc", db: "shop", table: "orders" }),
        node("ods_user_cdc", "ods_user_cdc", "ODS", "cdc", USER, { file: "ods_user_cdc.sql", connector: "mysql-cdc", db: "ucenter", table: "users" }),
        node("ods_user_event", "ods_user_event", "ODS", "kafka", EVENT, { file: "ods_user_event.sql", connector: "kafka", topic: "ods_user_event" }),
        node("dwd_order_enrich", "dwd_order_enrich", "DWD", "starrocks", ENRICH, { file: "dwd_order_enrich.sql", connector: "starrocks", table: "dwd_order_enrich" }),
        node("dwd_order_kafka", "dwd_order_kafka", "DWD", "kafka-sink", ENRICH, { file: "dwd_order_kafka.sql", connector: "upsert-kafka", topic: "dwd_order_enrich" }),
        node("dws_user_trade_1d", "dws_user_trade_1d", "DWS", "starrocks",
          [col("user_id", "INT"), col("order_cnt", "BIGINT"), col("gmv", "DECIMAL(20,2)"), col("last_time", "TIMESTAMP(3)")],
          { file: "dws_user_trade_1d.sql", connector: "starrocks", table: "dws_user_trade_1d" }),
        node("ads_gmv_realtime", "ads_gmv_realtime", "ADS", "starrocks",
          [col("city", "STRING"), col("total_gmv", "DECIMAL(20,2)"), col("total_orders", "BIGINT")],
          { file: "ads_gmv_realtime.sql", connector: "starrocks", table: "ads_gmv_realtime" }),
        node("dash_default", "实时大盘", "BI", "bi", [], { charts: 2 })
      ],
      edges: [
        edge("shop.orders", "ods_order_cdc", "cdc"),
        edge("ucenter.users", "ods_user_cdc", "cdc"),
        edge("topic:ods_user_event", "ods_user_event", "ingest"),
        edge("ods_order_cdc", "dwd_order_enrich", "flink", "dwd_order_enrich.sql", "running", 1240),
        edge("ods_user_cdc", "dwd_order_enrich", "flink", "dwd_order_enrich.sql", "running", 1240),
        edge("ods_order_cdc", "dwd_order_kafka", "flink", "dwd_order_kafka.sql", "running", 1180),
        edge("ods_user_cdc", "dwd_order_kafka", "flink", "dwd_order_kafka.sql", "running", 1180),
        edge("ods_order_cdc", "dws_user_trade_1d", "flink", "dws_user_trade_1d.sql", "running", 860),
        edge("ods_order_cdc", "ads_gmv_realtime", "flink", "ads_gmv_realtime.sql", "running", 412),
        edge("ods_user_cdc", "ads_gmv_realtime", "flink", "ads_gmv_realtime.sql", "running", 412),
        edge("ads_gmv_realtime", "dash_default", "bi")
      ]
    };
  })();

  window.MOCK = MOCK;
})();
