# [了解] 09-11 Spark综合面试-流批选型与Join规划

## 📌 一句话总览

> 本文档是 Spark 综合杂项题合集：前半段是 PySpark 用 RDD 实现 sum、Spark Streaming 应用的书写骨架与 checkpoint，中段是 Spark Streaming / Flink / Storm 的选型对比（设计理念、时间语义、延迟、吞吐、状态、容错），后半段切到引擎对比与执行计划——Doris 即席查询为什么比 Spark 快、SparkSQL 两表 join 到底产生几个 Stage。
>
> 面试里这些多是"了解档"的加试题，常见问法是"为什么从 Spark Streaming 迁到 Flink""延迟 10~20 分钟的数据怎么处理""两表 join 几个 Stage"，答出结论 + 关键原因即可，不必展开成长篇。
>
> 考察频率 ★★☆☆☆ ｜ 必背点数 0/10 ｜ 建议时长 10min

---

## 🗺️ 知识地图

```text
Spark 综合面试：流批选型与 Join 规划
├── 一、RDD 编程与流作业骨架
│   ├── pyspark 用 RDD 实现 sum（了解）
│   └── Spark Streaming 应用书写结构（了解）
├── 二、实时流框架选型：Spark Streaming 与 Flink
│   ├── Spark Streaming / Flink / Storm 三框架对比（了解）
│   ├── 迁移 Flink 的七个理由（了解）
│   ├── 两者资源消耗数据对比（了解）
│   ├── Spark Streaming 解决不了的场景（了解）
│   ├── 延迟 10~20 分钟数据的处理方式（了解）
│   └── Spark Streaming checkpoint 的好处（了解）
└── 三、引擎对比与执行计划
    ├── Doris 即席查询快于 Spark 的原理（了解）← 高频追问
    └── SparkSQL 两表 join 产生几个 Stage（了解）← 高频追问
```

---

## 📖 核心内容

### ⚪ 了解 1：pyspark 不用 sql 怎么实现 sum，用 RDD（原文第 1 节）

**【核心结论】**
两条路径：元素本身是数值时直接 `rdd.reduce(lambda a, b: a + b)`；结构化数据（元组/字典）先用 `rdd.map(lambda x: x[1])` 提取目标字段再 reduce，`sc.parallelize([("A", 10), ("B", 20), ("C", 30)])` 求和得 60。
关键点是 reduce 把元素两两递归合并，map 只是可选的预处理步骤。
两个坑：数据可能含 None，需在 map 阶段过滤（`rdd.filter(lambda x: x is not None)`）；元素类型必须一致，否则抛类型错误。

### ⚪ 了解 2：常见的实时流框架的比较（原文第 2 节）

**【核心结论】**
三者的根本分歧在设计理念：Spark Streaming"流是批的特例"、Flink"批是流的特例"、Storm 事件驱动，其余差异（时间语义、窗口、延迟、状态）都是这条理念的下游结论；面试只需讲清 Flink 在时间语义与窗口上更完整、Storm 已被淘汰（国外少量用其升级版 Trident）。

| 对比项 | **Spark Streaming** | **Flink** | **Storm** |
| --- | --- | --- | --- |
| 项目时间 | 2014 年左右开始流行 | 2016 年左右开始流行 | 2012 年左右开始流行 |
| 设计理念 | 流是批的特例 | 批是流的特例 | 事件驱动 |
| 时间语义 | 处理时间 | 事件时间，注入时间，处理时间 | 事件时间，处理时间 |
| 窗口 | 滑动窗口 | 滚动窗口、滑动窗口、会话窗口 | 新版本也开始支持滚动窗口和滑动窗口 |
| 一致性 | Exactly-Once | Exactly-Once | At-Least-Once，通过 Trident 可以实现 Exactly-Once |
| 反压 | 支持 | 支持 | 支持 |
| 延迟 | 秒级 | 毫秒级 | 毫秒级 |
| 吞吐量 | 高 | 高 | 低 |
| 容错性 | RDD checkpoint | checkpoint | Record ACKs |
| 状态 | 支持（DStream） | 支持（Operators） | 不支持 |
| 流批一体 | 支持 | 支持 | 不支持 |
| 开发难度 | 较容易，多语言 API | 容易，多语言 API 和 SQL | 较难 |
| 机器学习 | 支持（MLlib） | 支持（FlinkML） | 不支持 |
| 社区 | 活跃 | 最活跃 | 活跃较低 |

### ⚪ 了解 3：spark streaming 的一般书写结构是什么样子的（原文第 3 节）

**【核心结论】**
六步骨架：导入 `org.apache.spark._` / `org.apache.spark.streaming._` / `org.apache.spark.streaming.StreamingContext._` → 建 `SparkConf` 与 `StreamingContext(conf, Seconds(1))` → 定义输入源（如 `ssc.socketTextStream("localhost", 9999)`）→ 写转换逻辑（`flatMap` / `map` / `reduceByKey`）→ `ssc.start()` 后 `ssc.awaitTermination()` → 必要时 `ssc.stop()`。
关键点：`StreamingContext` 是流应用入口点，批处理间隔在构造时就以 `Seconds(1)` 定死，`setMaster("local[2]")` 至少要 2 个核（一个收数据、一个算）。

### ⚪ 了解 4：为什么要做 spark streaming 到 Flink 的迁移（原文第 4 节）

**【核心结论】**
七个理由可归三组：性能组——延迟从微批的秒级（如 1 秒）降到 Native Streaming 的毫秒级、吞吐更高、窗口类型更灵活（滚动/滑动/会话且可自定义）；时间与状态组——Flink 原生支持事件时间、Watermark 处理乱序，状态管理与 Checkpointing 更强；架构组——Flink 从设计上批流统一（同一套 API 与运行时），容错基于分布式快照、恢复快于 Spark Streaming 的 RDD 血统重算。
对应场景：实时欺诈检测、实时推荐、会话窗口/用户行为分析、日志与 IoT 乱序数据、广告点击流与大规模日志。

### ⚪ 了解 5：Spark Streaming 和 Flink 消耗资源具体数据对比如何（原文第 5 节）

**【核心结论】**
原文给的小米案例（原文未给出更细的集群与作业配置，待补充）：一个简单 ETL 作业从 Spark Streaming 的 210 个 CPU Core 降到 Flink 的 32 个 CPU Core，资源利用率提高 84.8%；无状态作业延迟从 16129ms 降到 926ms，提升 94.2%；写入存储系统延迟从约 80ms 降到 20ms 左右；Spark Streaming 在 64 个 CPU Core 时仍会拥堵，而 Flink 32 个 Core 高负载下未拥堵。
机理上差在调度模型：微批反复申请/初始化资源、批间波动导致资源浪费，事件驱动则持续处理、避免长尾。

| 指标 | Spark Streaming | Flink |
| --- | --- | --- |
| 资源利用率 | 较低，容易出现资源浪费 | 较高，资源利用更高效 |
| 延迟 | 秒级（如 1 秒） | 毫秒级（如 926ms） |
| CPU 消耗 | 较高，利用率较低 | 较低，利用率更高 |
| 内存消耗 | 较高，状态管理开销大 | 较低，内存管理更高效 |
| 容错机制 | 基于 RDD，资源消耗较高 | 基于检查点，资源消耗较低 |

### ⚪ 了解 6：有遇到过 SparkStreaming 不太能解决（的问题）吗？（原文第 6 节）

**【核心结论】**
五类盲区都能反推到微批这个根因：实时性差（实时欺诈检测、实时推荐等极低延迟场景不行）；状态管理简单（会话窗口、用户行为分析等复杂状态场景不行）；对事件时间支持较弱（乱序的日志分析、IoT 数据处理不行）；窗口基于批处理模式、灵活性有限（复杂窗口计算不行）；Structured Streaming 虽提供批流统一 API，但底层仍是微批（要求真正统一批流逻辑的场景不行）。

### ⚪ 了解 7：假设有些数据，延时了 10 分钟 20 分钟才过来，像这种数据在 Spark Streaming 和 Flink 分别怎么做处理的？（原文第 7 节）

**【核心结论】**
Spark Streaming 走"窗口 + 状态"：滑动窗口设窗口 30 分钟、滑动 10 分钟，让延时 10~20 分钟的数据仍能落进当前窗口被汇总；事件时间窗口按其事件时间划分，但要额外机制弥补支持有限；再用 `updateStateByKey` 按 key 更新/累加状态，迟到的数据照样能被计入。
Flink 走"水位线 + 允许延迟"：自定义 Watermark 生成逻辑、按最大可能延迟推迟 Watermark 推进以包容更多迟到数据；窗口关闭后由 allowedLateness 继续接收（如 10 分钟窗口设 5 分钟允许延迟，默认值原文未给出，待补充）；再不行就下沉到侧输出流单独处理，或在 Keyed Stream 上注册定时器触发告警/重算。
一句话差异：Flink 把事件时间与迟到容忍做成一等公民，Spark Streaming 只能靠窗口与状态近似兜住，精度和可维护性都差一档。

### ⚪ 了解 8：Doris 即席查询（Adhoc query）为什么比用 spark 出结果快，从原理答（原文第 8 节）

**【核心结论】**
存储与执行两头都省：Doris 列式存储 + 高效压缩只读所需列，省掉 Spark 从 HDFS/S3 读外部存储再反序列化成内部格式的开销；MPP 架构 + 存储计算紧耦合带来数据本地性，且省掉 Spark 基于 DAG 的 Stage 划分与 Stage 间 Shuffle 调度。
出结果快的另一半来自"提前算 + 精准定位"：物化视图与预聚合把中间结果先存好，倒排索引、Bloom Filter 等索引替代全表扫描，内置优化器直接挑执行计划。
结论落点：Spark 强在复杂批处理与 ETL，即席查询输在调度、Shuffle 与外部存储这三处额外开销。

### ⚪ 了解 9：Spark Streaming 的 checkpoint 有什么好处？（原文第 9 节）

**【核心结论】**
核心是容错：把流处理逻辑的元数据与处理过程中的 RDD 定期持久化到可靠存储（如 HDFS、S3），Driver 或计算节点失败时从最近的 checkpoint 恢复，不必从头重算。
对有状态转换（`updateStateByKey`、`reduceByKeyAndWindow`）还能保数据完整一致，并避免依赖链过长导致恢复时间过长；同时支持增量计算，只处理实际变化的数据，降低资源消耗。
工程价值在于 7×24 长跑应用能扛住 JVM 崩溃这类非逻辑错误自动恢复，简化恢复过程、降低故障期延迟。

### ⚪ 了解 10：SparkSQL 两张表进行 join，会产生多少个 Stage（原文第 10 节）

**【核心结论】**
划分依据是宽依赖：`org.apache.spark.Dependency` 抽象类只有 `ShuffleDependency` 与 `NarrowDependency` 两个子类，所以"有没有宽依赖"等价于"有没有 Shuffle"，而 Shuffle 只在数据重分布时产生；两表要分别读取，因此至少 2 个 Stage。
广播关联不产生 Shuffle，只有 2 个 Stage：`select /*+ BROADCAST(course_small) */ * from course_small cs join student s on cs.s_no = s.s_no limit 100`，小表广播到大表所在 Executor，join 时直接读广播变量、无需拉数据。
常规关联走 SortMergeJoin，两表分别 Exchange 后做 join，是 3 个 Stage：`select * from course c join student s on c.s_no = s.s_no limit 100`；若再加分组、子查询、窗口函数，Stage 会更复杂。

---

## ✅ 自测清单

> 进度：0/10（✅ 0 / 🟨 0 / ⬜ 10）｜ 最近复习：— ｜ 待攻克：0

下表按 必背 → 熟悉 → 了解 排好序，本篇 10 条全为"了解"档，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | pyspark 不用 sql 怎么实现 sum，用 RDD？ | 了解 | ⬜ | — | 未复习 |
| 2 | 常见的实时流框架怎么比较（Spark Streaming / Flink / Storm）？ | 了解 | ⬜ | — | 未复习 |
| 3 | spark streaming 的一般书写结构是什么样子的？ | 了解 | ⬜ | — | 未复习 |
| 4 | 为什么要做 spark streaming 到 Flink 的迁移？ | 了解 | ⬜ | — | 未复习 |
| 5 | Spark Streaming 和 Flink 消耗资源具体数据对比如何？ | 了解 | ⬜ | — | 未复习 |
| 6 | 有遇到过 SparkStreaming 不太能解决的问题吗？ | 了解 | ⬜ | — | 未复习 |
| 7 | 延时 10 分钟、20 分钟才过来的数据，Spark Streaming 和 Flink 分别怎么处理？ | 了解 | ⬜ | — | 未复习 |
| 8 | Doris 即席查询为什么比用 spark 出结果快，从原理答？ | 了解 | ⬜ | — | 未复习 |
| 9 | Spark Streaming 的 checkpoint 有什么好处？ | 了解 | ⬜ | — | 未复习 |
| 10 | SparkSQL 两张表进行 join，会产生多少个 Stage？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · 我们到底为什么没迁 Flink

我们线上流作业的批处理间隔是 ____ 秒，跑的是 ____ 业务（无状态 / 有状态），延迟要求 ____ 毫秒级；当时被问到"为什么不迁"时，我的回答落在 ____ 这条上——因为我们最痛的点是 ____，而不是延迟。真要说迁移的理由，我认可的是 ____ 那一项。

#### 2026-12-13 · 延迟数据的兜底手法

线上真出现过数据晚到 ____ 分钟的情况，来源是 ____（上游重跑 / 消息积压 / 时钟漂移）；我在 Spark Streaming 里的处理是设窗口 ____ 分钟、滑动 ____ 分钟，并用 ____ 维护状态；如果换成 Flink，我会配 allowedLateness = ____，超期的丢到 ____ 里单独落表。

#### 2026-12-13 · 两表 join 的 Stage 数怎么数

我实际看过的那条 SQL 在 Spark UI 上是 ____ 个 Stage，走的是 ____（SortMergeJoin / BroadcastHashJoin），因为 join 前有 / 没有 ____ 阶段的 Shuffle；大表是 ____，小表 ____ 行，我加没加 `/*+ BROADCAST(...) */` 提示是 ____，原因是 ____。

**面试回顾**

被问到 Doris 为什么比 Spark 快那题时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Spark 的综合杂项题和 ____ 放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- **上游基础**：09-03 Spark Core核心原理-RDD血缘容错与OOM
- **下游深入**：09-07 SparkSQL核心原理-Catalyst优化器与Join策略
- **下游深入**：09-05 Spark Shuffle机制-四类ShuffleManager与调优
- **被追问延伸**：09-08 Spark企业参数调优汇总
- **被追问延伸**：09-10 Spark生产常见报错参考案例
- **被追问延伸**：Doris 与 Spark 即席查询选型对比（待建）
