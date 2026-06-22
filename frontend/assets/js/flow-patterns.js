/* ============================================================
   flow-patterns.js —— window.FLOW_PATTERNS / window.FLOW
   数据集成「流转方式」模板：数据驱动地描述每种数据流转链路。
   新增一种流转方式 = 往数组里 push 一个对象（无需改渲染逻辑）。

   每个模板字段：
   - id / pattern : 流转模板 id（持久化到后端 IntegrationTask.pattern）
   - name / desc  : 展示名 / 描述
   - source_type  : 映射后端 source_type（"Faker JSON" | "MySQL CDC"）
   - stages[]     : 链路阶段链，用于卡片 / 画廊可视化
       { key, layer, icon, title, sub, topicStage?, flinkStage? }
       layer 取 src/ods/dwd，映射配色方块 box-src/box-ods/box-dwd
   - config       : 新建引导表单需要的输入项
       { needsMysqlConn, needsSchema, defaultRate, srcLabel, srcPlaceholder }
   ============================================================ */
(function () {
  "use strict";

  var KAFKA = { key: "kafka", layer: "ods", icon: "server", title: "Kafka Topic", sub: "ODS", topicStage: true };
  var FLINK = { key: "flink", layer: "dwd", icon: "code", title: "Flink SQL", sub: "下游消费", flinkStage: true };

  var PATTERNS = [
    {
      id: "json-kafka-flink",
      pattern: "json-kafka-flink",
      name: "JSON → Kafka → Flink",
      desc: "Faker 模拟 JSON 流写入 Kafka ODS topic，下游 Flink SQL 消费。",
      source_type: "Faker JSON",
      stages: [
        { key: "src", layer: "src", icon: "zap", title: "模拟源", sub: "Faker JSON" },
        KAFKA, FLINK
      ],
      config: { needsMysqlConn: false, needsSchema: true, defaultRate: 30,
        srcLabel: "源 / 描述", srcPlaceholder: "schema 名 / 描述（可空）" }
    },
    {
      id: "binlog-cdc-kafka-flink",
      pattern: "binlog-cdc-kafka-flink",
      name: "Binlog → Flink CDC → Kafka → Flink",
      desc: "MySQL binlog 经 Flink CDC 采集，变更事件写入 Kafka ODS topic，下游 Flink 消费。",
      source_type: "MySQL CDC",
      stages: [
        { key: "mysql", layer: "src", icon: "database", title: "MySQL", sub: "binlog" },
        { key: "cdc", layer: "ods", icon: "refresh", title: "Flink CDC", sub: "采集" },
        KAFKA, FLINK
      ],
      config: { needsMysqlConn: true, needsSchema: true, defaultRate: 20,
        srcLabel: "库.表", srcPlaceholder: "shop.orders" }
    },
    {
      id: "binlog-debezium-kafka-flink",
      pattern: "binlog-debezium-kafka-flink",
      name: "Binlog → Debezium → Kafka → Flink",
      desc: "MySQL binlog 经 Debezium connector 采集，产出完整 Debezium 信封写入 Kafka，下游 Flink 消费。",
      source_type: "MySQL CDC",
      stages: [
        { key: "mysql", layer: "src", icon: "database", title: "MySQL", sub: "binlog" },
        { key: "debezium", layer: "ods", icon: "branch", title: "Debezium", sub: "connector" },
        KAFKA, FLINK
      ],
      config: { needsMysqlConn: true, needsSchema: true, defaultRate: 20,
        srcLabel: "库.表", srcPlaceholder: "shop.orders" }
    }
  ];

  function list() { return PATTERNS.slice(); }
  function byId(id) {
    for (var i = 0; i < PATTERNS.length; i++) {
      if (PATTERNS[i].id === id) return PATTERNS[i];
    }
    return null;
  }
  // 按 task.pattern 反查；历史任务无 pattern 时按 source_type 兜底
  function fromTask(task) {
    task = task || {};
    return byId(task.pattern) ||
      (task.source_type === "MySQL CDC" ? byId("binlog-cdc-kafka-flink") : byId("json-kafka-flink")) ||
      PATTERNS[0];
  }

  window.FLOW_PATTERNS = PATTERNS;
  window.FLOW = { list: list, byId: byId, fromTask: fromTask };
})();
