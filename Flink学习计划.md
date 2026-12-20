# Flink 每日学习计划（2026-12-21 至 2027-01-24）

> 2026-12-21 用户确认：此前不了解 Flink、没有使用经验（非正式等级判断）；优先集中学习 Flink，工作日回家约 2 小时、周末强化学习。1/24 目标为覆盖 **8 章 185 个课程视频**并推进原章节实操，课后综合项目和总复习单独安排，不把看完等同于掌握。元旦两门课程均全天休息。

## 一、排期与时间预算

- **范围**：2026-12-21（周一）～2027-01-24（周日），5 周、35 天，其中 24 个工作日、10 个周末日、2027 年 1 月 1 日休息。
- **计划投入 115h**：沿用原 12 周计划前 10 个课程模块的预算；按周为 21h、22h、24h、24h、24h。工作日 2h；首周周末每日至少安排 5.5h 核心内容，剩余约 1～1.5h 弹性缓冲（有余力再用，非刚性额外课时）；其他周末每日 7h，分段视频、编码和复盘。每 60～90 分钟休息，避免连续长时间学习。
- **课后项目**：原计划另有综合项目一约 12h、综合项目二与总复习约 10h，在 1/24 后按实际薄弱项和 Spark 计划协调，不设新硬截止。不缩减核心实操以换取日期完成。
- 课程编号范围保留原计划：ch4 的 42、43 编号各出现两次，必须两条均覆盖；每日分组及粗略主题由现有章节范围、原周预算和知识依赖推算。未在当前项目找到原始视频目录及单条时长，因此不是逐条精确计时，主题与实际标题有出入时，以真实课程目录为准，按顺序完成并调整次日范围。
- Java 基础不足为已知约束，Java/Maven 必要知识随示例伴随补强（计入当天预算，不单独加日程）；有环境才执行 YARN、Kafka、JDBC 等真实实验，不能用内部资料，可用公开与独立模拟环境。未运行或不符合版本的操作标待验证。一般不跳过新接口与重点原理。
- **学习方法**：概念类视频 1.25～1.5 倍速酌情；代码类 1x、主动暂停、独立复现。每天学习内容→代码/图表→闭卷解释；复盘记录实际完成与疑问。旧接口理解演进，新接口按实际版本核实实践。

## 二、五周联合进度与里程碑

| 周次 | 日期 | 内容与范围 | 条目 | 预计用时 | 核心验收 |
| --- | --- | --- | ---: | ---: | --- |
| 第 1 周 | 2026-12-21～2026-12-27 | ch1-1～11、ch2-1～9、ch3-1～22 | 42 | 21h | 本地 WordCount、部署/架构图、Slot 与 Chain |
| 第 2 周 | 2026-12-28～2027-01-03 | ch4-1～36（与下周衔接） | 36 | 22h | 多 Source、基础算子、按 key 统计、分区实验 |
| 第 3 周 | 2027-01-04～2027-01-10 | ch4-37～50（含两个 ch4-42 和两个 ch4-43）、ch5-1～16 | 32 | 24h | 完整输入输出管道；乱序、空闲流、水位线与迟到数据 |
| 第 4 周 | 2027-01-11～2027-01-17 | ch6-1～22、ch7-1～14 | 36 | 24h | 窗口选型与 TopN、订单超时告警、侧输出 |
| 第 5 周 | 2027-01-18～2027-01-24 | ch8-1～39 | 39 | 24h | 状态后端、Checkpoint/Savepoint、故障恢复、一致性 |


## 三、每日详细学习安排

> 每日用时为视频、实际操作及复盘的合并预算。视频编码编号以实际目录为准；有延期就记录剩余范围与未完成实践，不静默挪到工作或 Spark 的必修时段。打卡仅记录真实学习，能力等级另行独立评估。每周日在课程/实验后安排简短综合复盘。


### 第 1 周：入门与环境、架构部署（2026-12-21～2026-12-27）

| 日期 | 星期 | 视频范围（条目） | 预计用时 | 当日学习和实践 | 产出 / 验收 | 打卡 |
| --- | --- | --- | ---: | --- | --- | --- |
| 2026-12-21 | 周一 | `ch1-1~ch1-6`（6 条） | 2h | 课程规划、Flink定位、有/无状态、事件驱动、流批差异；结合自己工作解释批与流。检查独立 Java/JDK、Maven 准备情况，不假设已有环境。 | 能用自己的话说明 Flink 的问题领域；环境清单初稿 | ☐ |
| 2026-12-22 | 周二 | `ch1-7~ch1-11`（5 条） | 2h | 分层 API、四大基石、适用场景、框架对比和章复习；Java 必要语法（类、方法、泛型/Lambda 等随示例理解，不另排课）。 | 分层 API / 四大基石简图；3 问闭卷 | ☐ |
| 2026-12-23 | 周三 | `ch2-1~ch2-3`（3 条） | 2h | Standalone 启动、提交、Web UI、日志；在本地按实际版本部署，阅读 JM/TM 日志。 | 环境版本、启动命令与可用性记录 | ☐ |
| 2026-12-24 | 周四 | `ch2-4~ch2-6`（3 条） | 2h | 集群/HA、Flink on YARN、WordCount 相关主题；把项目依赖和 Java/Maven 编译流程跑通，自己写最小 WordCount。 | 本地 WordCount 输入/输出；没有 YARN 则标未实践 | ☐ |
| 2026-12-25 | 周五 | `ch2-7~ch2-9`（3 条） | 2h | 提交模式、Web UI 与章复习；尝试 CLI/Web UI 提交；区分 Standalone 与 YARN。 | 提交清单；可运行例子；未验证事项 | ☐ |
| 2026-12-26 | 周六 | `ch3-1~ch3-11`（11 条） | 5.5h | 组件栈、运行时角色、任务执行与调度、Slot/并行度/Task 与 SlotSharingGroup；以不同并行度运行 WordCount、观察 UI。分段看视频、编码并画流程。 | 作业提交至执行架构图；并行度/Slot 验证记录 | ☐ |
| 2026-12-27 | 周日 | `ch3-12~ch3-22`（11 条） | 5.5h | DataStream/Transformation、执行图、Operator Chain、调度状态和 YARN 三种部署模式；尝试改变 Chain/SlotSharingGroup（有条件），留足周复盘。 | 部署模式对比、图变化记录；闭卷解释架构/并行度；不足时使用周末 1～1.5h 弹性缓冲 | ☐ |

### 第 2 周：DataStream 类型、Source、算子和分区（2026-12-28～2027-01-03）

| 日期 | 星期 | 视频范围（条目） | 预计用时 | 当日学习和实践 | 产出 / 验收 | 打卡 |
| --- | --- | --- | ---: | --- | --- | --- |
| 2026-12-28 | 周一 | `ch4-1~ch4-6`（6 条） | 2h | 第 4 章开篇、类型系统、Java/Scala 类型、Tuple/POJO/Row 等；对照课程中的 Java 示例。 | 类型选择表；记录 Java 不懂之处 | ☐ |
| 2026-12-29 | 周二 | `ch4-7~ch4-11`（5 条） | 2h | 类型声明、returns、环境与 Source 新旧接口、基础 Source 开篇；跟敲可运行的最小示例。 | 类型推断/returns 对照；一个 Source Demo | ☐ |
| 2026-12-30 | 周三 | `ch4-12~ch4-16`（5 条） | 2h | 集合/文件/DataGen/Socket/Kafka 等 Source（以实际条目内容为准），优先掌握新接口。 | 至少两个可运行 Source，Kafka 环境不足标待验 | ☐ |
| 2026-12-31 | 周四 | `ch4-17~ch4-20`（4 条） | 2h | Source 容错、转换算子、map 等课堂示例；比较富函数/匿名类/Lambda 的必要写法。 | Source 选型表及转换例子 | ☐ |
| 2027-01-01 | 周五 | **休息** | — | 元旦全天休息：两门不看课、不实操、不补进度、不打卡。 | — | — |
| 2027-01-02 | 周六 | `ch4-21~ch4-28`（8 条） | 7h | 基础转换收尾、keyBy、聚合、富函数；独立写 map/flatMap/filter、按 key 统计、对比 max/maxBy/reduce；上午视频、下午编码、晚间验证。 | 可运行的聚合统计；算子语义与运行时上下文解释 | ☐ |
| 2027-01-03 | 周日 | `ch4-29~ch4-36`（8 条） | 7h | 分区器等数据分布相关内容；依课程实验观察 Subtask 分布，比较 rebalance、rescale、广播、keyBy、自定义分区等。复盘本周 Source/算子。 | 分区对比表和运行数据；未覆盖分区留 1/4 补齐 | ☐ |

### 第 3 周：Sink 完成、时间语义与 Watermark（2027-01-04～2027-01-10）

| 日期 | 星期 | 视频范围（条目） | 预计用时 | 当日学习和实践 | 产出 / 验收 | 打卡 |
| --- | --- | --- | ---: | --- | --- | --- |
| 2027-01-04 | 周一 | `ch4-37~ch4-40`（4 条） | 2h | 剩余分区/多流操作：分流、合流、迭代；收尾上周分区实操。 | 多流示例；能解释 union 类型要求 | ☐ |
| 2027-01-05 | 周二 | `ch4-41~ch4-42（两个 ch4-42 都学）`（3 条） | 2h | Sink 入门、FileSink 理论与实现；先理解再运行最小 Source→Transform→FileSink。 | 文件输出及滚动/编码要点 | ☐ |
| 2027-01-06 | 周三 | `ch4-43（两个条目）~ch4-44`（3 条） | 2h | 按课程实际标题补齐 FileSink、KafkaSink 等相关代码与投递语义；有 Kafka 环境才做真实 Kafka。 | 链路笔记；Kafka 事务语义待验证点 | ☐ |
| 2027-01-07 | 周四 | `ch4-45~ch4-47`（3 条） | 2h | JDBCSink、新旧 API/精准一次性等实际课程片段；学习连接、批处理、事务约束，环境允许时实操。 | Sink 选型与约束；JDBC 未运行则记录计划 | ☐ |
| 2027-01-08 | 周五 | `ch4-48~ch4-50`（3 条） | 2h | 自定义 Sink、容错、ch4 复习；说明生命周期及 Source/Flink/Sink 一致性关系。 | 至少一条 Source→Transform→Sink 管道已实际运行才标完成；端到端一致性图 | ☐ |
| 2027-01-09 | 周六 | `ch5-1~ch5-8`（8 条） | 7h | 时间语义、乱序延迟、Watermark 引入与传播、时间戳分配/生成器等（按视频实际目录）；构造带时间戳乱序流，比较 Event Time/Processing Time。 | 乱序实验、Watermark 时间线与结果记录 | ☐ |
| 2027-01-10 | 周日 | `ch5-9~ch5-16`（8 条） | 7h | 空闲流、序列化/代码实操、多流 Watermark、迟到与数据丢失问题；比较延迟参数、空闲分区和最小 Watermark。留周复盘。 | 乱序/空闲/迟到对比实验；独立解释触发与传播 | ☐ |

### 第 4 周：Window 与处理函数（2027-01-11～2027-01-17）

| 日期 | 星期 | 视频范围（条目） | 预计用时 | 当日学习和实践 | 产出 / 验收 | 打卡 |
| --- | --- | --- | ---: | --- | --- | --- |
| 2027-01-11 | 周一 | `ch6-1~ch6-4`（4 条） | 2h | 窗口入门、API、窗口分配器与常见类型；实现最小滚动窗口。 | 窗口选型起稿、滚动例子 | ☐ |
| 2027-01-12 | 周二 | `ch6-5~ch6-8`（4 条） | 2h | 滑动、会话、全局/计数等窗口与示例；按实际课序体验间隔和 gap。 | 比较输出频率、重叠和会话边界 | ☐ |
| 2027-01-13 | 周三 | `ch6-9~ch6-12`（4 条） | 2h | 完整窗口案例、增量聚合与全量窗口函数，比较 Reduce/Aggregate 与 ProcessWindowFunction。 | 窗口聚合示例及机制对比 | ☐ |
| 2027-01-14 | 周四 | `ch6-13~ch6-16`（4 条） | 2h | Trigger/Evictor、生命周期、窗口状态等；观察触发、窗口清理与状态大小。 | 窗口生命周期图和状态问题清单 | ☐ |
| 2027-01-15 | 周五 | `ch6-17~ch6-20`（4 条） | 2h | 窗口 Join/CoGroup/Interval Join 等按实际视频学习，测试窗口与 Watermark 的关系。 | Join/CoGroup/Interval Join 对比与一项运行记录 | ☐ |
| 2027-01-16 | 周六 | `ch6-21~ch6-22 + ch7-1~ch7-6`（8 条） | 7h | 窗口收尾/复习，完成模拟品类 GMV TopN；进入处理函数、定时器和 KeyedProcessFunction 等，开始订单超时告警。 | 窗口综合代码；超时告警骨架、定时器测试 | ☐ |
| 2027-01-17 | 周日 | `ch7-7~ch7-14`（8 条） | 7h | Co/Join/Broadcast/Window 处理函数及侧输出等按课程推进；完善订单创建/支付/取消定时器、状态清理、迟到侧输出；复盘窗口和处理函数。 | 告警与侧输出 Demo；能独立解释何时选 ProcessFunction | ☐ |

### 第 5 周：State、Checkpoint、Savepoint、一致性（2027-01-18～2027-01-24）

| 日期 | 星期 | 视频范围（条目） | 预计用时 | 当日学习和实践 | 产出 / 验收 | 打卡 |
| --- | --- | --- | ---: | --- | --- | --- |
| 2027-01-18 | 周一 | `ch8-1~ch8-5`（5 条） | 2h | 状态概念、Keyed/Operator State、key/subtask/maxParallelism；结合告警例子理解作用域。 | 状态作用域及 key group 图 | ☐ |
| 2027-01-19 | 周二 | `ch8-6~ch8-10`（5 条） | 2h | 各类 Keyed State API（Value/List/Reduce/Aggregating/Map 以课序为准），编写去重或累计示例。 | 可运行状态 Demo 与状态选择表 | ☐ |
| 2027-01-20 | 周三 | `ch8-11~ch8-15`（5 条） | 2h | Operator State、UnionListState、BroadcastState 等；尝试动态规则/黑名单。 | 状态作用域与重分布比较；广播状态示例 | ☐ |
| 2027-01-21 | 周四 | `ch8-16~ch8-20`（5 条） | 2h | 状态后端新旧版本与选型、State TTL、扩缩容相关课；观察 TTL 或记录实验步骤。 | 后端选择表、TTL/扩缩容验证记录 | ☐ |
| 2027-01-22 | 周五 | `ch8-21~ch8-25`（5 条） | 2h | 状态过期/扩缩容收尾、Checkpoint 引入、屏障与对齐/非对齐（以课程实际内容为准）；开启 Checkpoint。 | 状态恢复流程图、实际成功的 Checkpoint 记录（否则待验） | ☐ |
| 2027-01-23 | 周六 | `ch8-26~ch8-32`（7 条） | 7h | Checkpoint 参数、代码、配置不生效、Changelog、重启策略等；故障注入、对齐/非对齐对照、保存日志。分三段完成。 | Checkpoint 配置与重启实验记录；参数覆盖与局限 | ☐ |
| 2027-01-24 | 周日 | `ch8-33~ch8-39`（7 条） | 7h | Savepoint 操作/恢复、与 Checkpoint 对比、一致性、Kafka 等课序余项；尝试恢复与端到端一致性验证；综合回顾全课程及薄弱项。 | Savepoint/故障恢复与一致性实验记录；课程阶段验收，不自动评定能力 | ☐ |


## 四、课程详细要求与后续项目（原模块内容保留）

下列为原 12 周计划中的课程重点、实操作业和验收清单，按上面的五周每日表执行；模块编号不是当前周次。原综合项目一、二和总复习是 1/24 后储备（预计共 22h），视实际学习状况再确认具体日期。

### 课程模块 1：入门概念与环境搭建

**课程内容**
- `ch1-1 ~ ch1-11`：Flink 课程规划、简介、使用情况与版本、有状态/无状态、事件驱动、流与批、分层 API、四大基石、使用场景、实时框架比较、复习。
- `ch2-1 ~ ch2-9`：Standalone 单机部署、任务提交与 Web UI、日志、集群与高可用、Flink on YARN、WordCount、提交到 YARN 的两种方式、Web UI 小问题、复习。

**学习重点**
- 用自己的话说清楚：Flink 是什么、解决什么问题、和 Spark Streaming/Storm 的核心差异。
- 理解“有状态/无状态”“事件驱动”“流批一体”“分层 API”。
- 掌握 Standalone 启动、任务提交、Web UI、日志排查。
- 知道 Standalone、Standalone HA、Flink on YARN 的适用场景。

**实操作业**
1. 本地启动 Flink Standalone，打开 Web UI，找到 JobManager/TaskManager 日志并阅读。
2. 编写并运行 WordCount（Socket 或集合数据源均可），分别尝试 CLI 和 Web UI 提交。
3. 有 Hadoop 环境时完成 Flink on YARN；没有环境时整理部署步骤、端口和常见问题。
4. 画出 Flink 分层 API 和“四大基石”的思维导图。

**本模块产出与验收**
- 环境检查清单：Java、Maven、Flink、端口、Web UI、日志路径。
- 可运行的 WordCount 程序及运行截图/日志。
- 能在 3 分钟内讲清楚：流与批的区别、Flink 的核心优势、一个 Flink 作业如何提交运行。

---

### 课程模块 2：运行架构与部署模式

**课程内容**
- `ch3-1 ~ ch3-22`：组件栈、运行时组件、任务执行流程、任务调度原理、TaskManager 与 Slot、Slot 与 Parallelism、任务执行路径、SlotSharingGroup、DataStream 与 Transformation、DataFlow 四张图、Operator Chain、作业调度与状态转换、Flink on YARN、Yarn Session、Per-Job、Application 模式、复习。

**学习重点**
- 作业提交后的完整流程：Client → JobManager（Dispatcher/ResourceManager/JobMaster）→ TaskManager → Slot → Task。
- Slot、并行度、Task、Subtask、Operator Chain 之间的关系。
- Slot Sharing 的作用；如何观察和关闭 Operator Chain（按课程示例）。
- Yarn Session、Per-Job、Application 三种部署模式的区别与选型。
- 理解作业状态转换，为后面 Checkpoint/Savepoint 打基础。

**实操作业**
1. 手绘一张“作业提交到执行”的架构流程图，标出 JobManager、TaskManager、Slot、Task 的位置。
2. 以不同并行度运行 WordCount，在 Web UI 中观察 Slot、Subtask、Operator Chain 的变化。
3. 如环境允许，切换 SlotSharingGroup 或关闭 Chain，观察执行图变化。
4. 制作三种部署模式对比表：资源管理、隔离性、main() 执行位置、适用场景。

**本模块产出与验收**
- 架构流程图 1 张 + 部署模式对比表 1 份。
- 能解释：为什么并行度不等于 Slot 数、Slot Sharing 解决了什么问题、Operator Chain 带来什么收益、三种部署模式如何选择。

---

### 课程模块 3：类型系统、Source 与基础转换算子

**课程内容**
- `ch4-1 ~ ch4-24`：第 4 章介绍、Flink 类型系统、Java/Scala 类型、Tuple/Case Class、POJO/Row、Value 与特殊类型、returns 方法、流环境入口、新旧 Source 接口、集合/序列/文件读取、DataGen、Socket、Kafka、Source 容错、转换算子简介、map 三种写法、flatMap 两种方法、filter。

**学习重点**
- Flink 类型系统与类型声明，什么时候需要 `returns`。
- 老 Source 与新 Source 接口的差异，优先掌握新 Source API。
- 集合、文件、DataGen、Socket、Kafka 数据源的用法。
- `map`、`flatMap`、`filter` 的语义、函数接口和多种写法。

**实操作业**
1. 用集合、文件、DataGen、Socket 各写一个 Source 示例；有 Kafka 环境时完成 Kafka Source。
2. 用匿名类、Lambda、自定义函数类分别实现 `map`；用两种方式实现 `flatMap`。
3. 对同一批数据执行 `filter` 和 `flatMap`，比较输出差异。
4. 整理 Source 选型表：数据源、API、并行度、容错/重放能力、适用场景。

**本模块产出与验收**
- 可运行的多 Source + 基础算子 Demo 工程。
- 能解释：新旧 Source 的区别、什么类型会被 Flink 识别为 POJO、`map` 与 `flatMap` 的区别、为什么有时必须显式声明返回类型。

---

### 课程模块 4：keyBy、聚合、分区与多流操作

**课程内容**
- `ch4-25 ~ ch4-40`：keyBy、max/maxBy、reduce、富函数、8 种分区（global、forward、shuffle、rebalance、rescale、broadcast、keyBy、custom）、分流、合流、迭代流。

**学习重点**
- `keyBy` 如何把流转换为 KeyedStream，以及它对状态和窗口的意义。
- `max` 与 `maxBy` 的差异，`reduce` 的增量聚合思想。
- 富函数 `RichFunction` 的生命周期方法与运行时上下文。
- 各分区器的数据分布方式、并行度变化时的行为。
- `union` 对上游流类型的要求；分流、合流、迭代流的适用场景。

**实操作业**
1. 使用 `keyBy + reduce / maxBy` 实现按商品类目或用户统计累计金额/最大值。
2. 依次演示 8 种分区器，在 Web UI 中观察 SubTask 数据分布变化。
3. 编写自定义 Partitioner，并说明与 `keyBy` 的区别。
4. 按课程方式实现分流、合流，以及一个迭代流示例。

**本模块产出与验收**
- 分区器对比表：数据分布、是否保证同 key 同分区、适用场景。
- 按 key 聚合统计作业。
- 能解释：`max` 与 `maxBy` 的区别、`rebalance` 与 `rescale` 的区别、何时需要 `keyBy`、富函数能做什么。

---

### 课程模块 5：Sink 与流处理 API 综合练习

**课程内容**
- `ch4-41 ~ ch4-50`（含重复编号，共 12 条）：Sink 初识、FileSink 理论与上下代码实现、KafkaSink 代码、kafkaSink 理论、JDBCSink 上下实操、JDBCSink 精准一次性、自定义 Sink、Sink 容错机制、第 4 章复习。
- 建议先看 FileSink 理论部分，再补齐代码实现，最后再看 KafkaSink、JDBCSink。

**学习重点**
- FileSink 的文件滚动、分桶/编码等配置思想。
- KafkaSink 的投递语义、事务与两阶段提交相关配置。
- JDBCSink 如何做到至少一次/精准一次性，以及其前提和限制。
- 自定义 Sink 的生命周期与容错考虑。
- Sink 容错机制与 Checkpoint 的关系。

**实操作业**
1. 搭建最小链路：Socket/DataGen → Flink 基础转换 → FileSink。
2. 有 Kafka 环境时完成 Kafka Source → Flink → KafkaSink；有 MySQL 环境时完成 JDBCSink。
3. 自己实现一个简单的自定义 Sink（如控制台/内存/文件），并说明 `invoke`、`flush`、`close` 等方法的职责。
4. 画图说明“端到端精准一次性”需要 Source、Flink 内部、Sink 分别满足什么条件。

**本模块产出与验收**
- 至少一条可运行的“Source → Transform → Sink”完整管道。
- 至少一种 Sink 的容错/精准一次性实验记录。
- 能解释：为什么仅靠 Flink 内部 Exactly-Once 不能保证端到端 Exactly-Once、KafkaSink 两阶段提交的基本流程、JDBCSink 精准一次性的适用条件。

---

### 课程模块 6：时间语义与 Watermark

**课程内容**
- `ch5-1 ~ ch5-16`：三种时间、数据延迟问题、Watermark 引入与深度理解、Watermark 传递、WatermarkGenerator、TimestampAssigner、空闲流、其他操作、序列化、编程实操、算子处理 watermark 与多流 Watermark、数据丢失问题、复习。

**学习重点**
- Event Time、Processing Time、Ingestion Time 的区别与使用场景。
- 乱序、延迟、迟到数据的关系；Watermark 为什么存在。
- `WatermarkGenerator` 与 `TimestampAssigner` 的配合。
- `withIdleness` 空闲流处理；Watermark 在算子间的传递规律；多流场景取最小值。
- 数据为什么会“丢失”，窗口何时触发。

**实操作业**
1. 构造一条乱序事件流（带事件时间戳），设置 `WatermarkStrategy` 并观察窗口触发时机。
2. 自定义 `WatermarkGenerator` 和 `TimestampAssigner`，分别测试有界乱序与空闲分区。
3. 对比不同 Watermark 延迟参数下的窗口结果，记录数据延迟与结果完整性的权衡。
4. 画一条包含 Source、keyBy、Window、Sink 的 Watermark 传播时间线。

**本模块产出与验收**
- Watermark 时间线图 + 乱序/空闲/迟到数据实验记录。
- 能解释：Watermark 与窗口触发的关系、Watermark 传递规则、为什么多流取最小、空闲流会导致什么问题、迟到数据如何被处理。

---

### 课程模块 7：Window 窗口体系

**课程内容**
- `ch6-1 ~ ch6-22`：窗口初识与常见 API、窗口分配器、滚动/滑动/会话/全局/计数窗口、完整案例、增量聚合函数、全量聚合函数、触发器、驱逐器、生命周期、状态大小、窗口 join、cogroup、interval join、复习。

**学习重点**
- 五种窗口的语义与选型：滚动、滑动、会话、全局、计数。
- 增量聚合（Reduce/Aggregate）与全量聚合（WindowFunction/ProcessWindowFunction）的差异。
- Trigger、Evictor、窗口生命周期与窗口状态大小。
- 窗口 Join、CoGroup、Interval Join 的区别与适用场景。

**实操作业**
1. 实现“每 5 分钟每个商品类目 GMV Top3”：`keyBy + window + AggregateFunction/ProcessWindowFunction`。
2. 分别实现滚动窗口与滑动窗口，对比同一数据的窗口重叠与输出频率。
3. 实现会话窗口，观察不同 session gap 对结果的影响。
4. 按课程示例实现窗口 join、cogroup 或 interval join；测试 Watermark 推进前后的迟到数据。

**本模块产出与验收**
- 窗口选型决策表 + TopN 可运行作业 + 窗口生命周期笔记。
- 能解释：增量聚合与全量聚合如何选择、Trigger 和 Evictor 各做什么、窗口状态为什么会膨胀、窗口 join 和 interval join 的区别。

---

### 课程模块 8：处理函数与侧输出流

**课程内容**
- `ch7-1 ~ ch7-14`：处理函数概念与分类、定时器、ProcessFunction、KeyedProcessFunction、CoProcessFunction、ProcessJoinFunction、BroadcastProcessFunction/KeyedBroadcastProcessFunction、ProcessWindowFunction、ProcessAllWindowFunction、侧输出流概念、分流与处理迟到数据、复习。

**学习重点**
- `ProcessFunction` 相比普通转换算子的优势：访问时间、状态、定时器、侧输出。
- 事件时间定时器与处理时间定时器的注册、触发和取消。
- 各 Keyed/Co/Broadcast/Window 处理函数的适用场景。
- 侧输出流实现分流与迟到数据收集。

**实操作业**
1. 用 `KeyedProcessFunction + ValueState + 定时器` 实现“订单创建后 30 秒未支付则告警”。
2. 支付事件到达时取消定时器，验证状态清理。
3. 用侧输出流把迟到数据输出到单独流，并接入 Sink。
4. 选做：用 BroadcastProcessFunction 实现动态配置/规则下发，或用 CoProcessFunction 实现双流关联。

**本模块产出与验收**
- 订单超时告警 Demo + 侧输出流迟到数据 Demo。
- 能解释：`ProcessFunction` 与窗口聚合的区别、定时器何时触发、为什么需要取消定时器、侧输出流与 `filter` 分流的差异、BroadcastState 的使用约束。

---

### 课程模块 9：State 状态与状态后端

**课程内容**
- `ch8-1 ~ ch8-20`：状态概念与分类、keyed state 与 operator state 比较、key/subtask 关系、maxParallelism、Keyed State 各类型（ValueState、ListState、ReduceState、AggregatingState、MapState）、Operator State（ListState、UnionListState、BroadcastState）、状态后端新旧版本比较与选择、State TTL、扩缩容原理。

**学习重点**
- Keyed State 与 Operator State 的区别、作用域与重分布方式。
- 五种 Keyed State 的 API 和适用场景。
- Operator State 的 ListState、UnionListState、BroadcastState。
- key、key group、subtask、maxParallelism 的关系；State 扩缩容基本原理。
- State TTL；HashMapStateBackend 与 EmbeddedRocksDBStateBackend 的选型（并了解旧版 Memory/Fs StateBackend 的对应关系）。

**实操作业**
1. 在 KeyedProcessFunction 中依次使用 ValueState、ListState、MapState、AggregatingState，实现去重、列表缓存或累计统计。
2. 用 BroadcastState 实现动态规则/黑名单配置流。
3. 配置 State TTL，验证过期数据不会无限增长。
4. 整理新旧状态后端对照表与选型建议（状态大小、吞吐、存储位置、增量 Checkpoint 等）。

**本模块产出与验收**
- State API 速查表 + 状态后端对比表 + 一个带状态的可运行 Demo。
- 能解释：Keyed State 与 Operator State 如何选择、为什么 keyBy 后状态按 key 隔离、扩缩容时状态如何重分布、State TTL 解决什么问题。

---

### 课程模块 10：Checkpoint、Savepoint 与一致性

**课程内容**
- `ch8-21 ~ ch8-39`：State 过期时间、扩缩容、Checkpoint 概念、AC（对齐 Checkpoint）与 UC（非对齐 Checkpoint）原理、常见配置、代码演示、参数不生效排查、Changelog、重启策略、Savepoint 概念/操作/恢复模式、Savepoint 与 Checkpoint 比较、一致性级别、端到端一致性保障、以 Kafka 为例、复习。

**学习重点**
- Checkpoint 的触发、屏障对齐、状态快照、完成与恢复流程。
- 对齐 Checkpoint 与非对齐 Checkpoint 的差异与适用场景。
- Checkpoint 常见配置（间隔、超时、并发、容忍失败次数、存储路径、Exactly-Once 模式等）。
- Changelog 的作用；常见重启策略；Savepoint 的触发、停止、恢复与升级作业。
- 一致性级别：At-Most-Once、At-Least-Once、Exactly-Once；端到端 Exactly-Once 的条件。

**实操作业**
1. 开启 Checkpoint（文件系统或 RocksDB 状态后端），配置重启策略。
2. 触发 Savepoint，停止作业，再从 Savepoint 恢复，验证状态连续。
3. 做一次故障注入实验：运行中杀掉 TaskManager/JobManager，观察自动恢复、状态恢复与输出结果。
4. 完成 Kafka → Flink → Kafka（或 JDBC）链路的精准一次性配置实验，记录验证方法与局限。
5. 排查一次“配置不生效”的问题（按 `ch8-28` 的思路检查配置加载、代码覆盖、生效范围）。

**本模块产出与验收**
- Checkpoint/Savepoint 操作手册 + 故障恢复实验报告。
- 能解释：Checkpoint 与 Savepoint 的区别、AC 与 UC 的差异、Changelog 解决什么问题、重启策略如何选、端到端 Exactly-Once 的三个环节。

---

### 课后综合项目一：实时订单统计与超时告警

**项目目标**：把第 4～8 章的核心 API 串成一条完整链路。

**建议场景**
- 输入：订单事件流（orderId、userId、productId、amount、eventTime、status）。
- 数据源：Kafka（或 Socket/DataGen 模拟）。
- 处理需求：
  1. 清洗与类型转换（map/filter）。
  2. 设置事件时间与 Watermark，处理乱序数据。
  3. 每 5 分钟统计各品类 GMV TopN（Window + 聚合函数）。
  4. 订单创建后 30 秒未支付则输出超时告警（KeyedProcessFunction + ValueState + 定时器）。
  5. 迟到数据通过侧输出流单独收集。
  6. 结果写入 Kafka/MySQL/File，并验证 Checkpoint 与故障恢复。
- 进阶加分：用 BroadcastState 动态配置告警阈值或过滤规则。

**项目建议任务顺序（日期另定）**
- 第 1～2 个学习日：搭好项目骨架、数据模型、数据生成器/Kafka Topic。
- 第 3～4 个学习日：完成主流程的清洗、Watermark、窗口 TopN、超时告警。
- 第 5～6 个学习日：接入侧输出与 Sink，开启 Checkpoint，完成 Savepoint 恢复和故障注入实验。
- 收尾日：补 README、画架构图、录制或现场演示 5 分钟讲解。

**本模块产出与验收**
- 可一键运行的项目仓库及 README。
- 架构图、数据流图、核心配置说明。
- 至少 3 份实验记录：正常统计、迟到数据、故障恢复/从 Savepoint 恢复。
- 能解释项目中每个关键配置为什么这样设置，以及存在哪些一致性取舍。

---

### 课后综合项目二：项目增强与总复习

**项目增强**
- 加入 BroadcastState 动态规则、Interval Join 或窗口 Join 中至少一项。
- 升级/修改作业逻辑后，通过 Savepoint 停机、恢复，验证状态兼容。
- 调整并行度、Slot Sharing、Operator Chain、State Backend，观察对执行计划和资源使用的影响。
- 完善异常处理、日志、参数配置与指标观察（Web UI 的吞吐、反压、Checkpoint 信息）。

**总复习安排**
- 第 1～2 天：按 8 章目录做二轮快速复习，重点回看第 3、5、6、7、8 章中掌握不牢的视频。
- 第 3～4 天：重做薄弱实验；用思维导图串联“Source → Transform → Time/Watermark → Window/Process → State → Checkpoint/Savepoint → Sink”。
- 第 5 天：项目最终验收与演示。
- 第 6～7 天：模拟面试与自测，整理高频问题答案。

**课程及后续项目最终验收标准（分开勾选，按真实证据）**
- [ ] 能讲清 Flink 运行架构、作业提交流程、Slot/并行度/Chain/Slot Sharing。
- [ ] 能独立编写 DataStream 作业：Source、转换算子、分区、Sink。
- [ ] 能正确使用事件时间、Watermark、窗口、处理函数和侧输出流。
- [ ] 能根据场景选择 Keyed State / Operator State / BroadcastState 与状态后端。
- [ ] 能配置 Checkpoint、重启策略、Savepoint，并解释 AC/UC 与端到端 Exactly-Once。
- [ ] 能运行综合项目，完成迟到数据和故障恢复实验。
- [ ] 能不依赖视频复现至少 5 个核心示例，并能回答每章的课后自测题。

---

## 五、重点优先级与取舍建议（沿用原方案）

### 最优先深入（原建议约 70% 时间，不等于已掌握）
- 第 4 章：流处理 API（Source、转换、分区、Sink）
- 第 5 章：时间语义与 Watermark
- 第 6 章：Window
- 第 7 章：ProcessFunction 与侧输出流
- 第 8 章：State、Checkpoint、Savepoint、一致性

### 必须理解（投入约 25% 时间）
- 第 1 章：Flink 定位与核心概念
- 第 2 章：环境搭建、任务提交、日志与 Web UI
- 第 3 章：运行时组件、Slot、并行度、Chain、部署模式

### 可以先理解、后续再深入（约 5% 时间）
- SlotSharingGroup 的细节源码级原理
- 旧版 Source/Sink、旧版状态后端的历史实现
- 迭代流、部分冷门配置项
- JDBCSink 精准一次性的极端场景细节

### 新旧 API 的处理
- **新 API 必须能写**：新 Source、新 Sink、新状态后端、WatermarkStrategy、窗口与处理函数。
- **旧 API 了解即可**：知道课程为什么讲、和新 API 的差异、迁移时可能遇到什么。
- 如果时间紧张，旧 API 的代码示例可以只看不敲，但新 API 的对应案例必须自己完成。

---

## 六、1 月 24 日课程阶段验收与滚动调整

- 核对 185 个视频、各章节实操作业及实际运行证据。可独立解释架构、并行度、Source/Sink、Watermark、Window、处理函数、状态、Checkpoint/Savepoint、一致性；有遗漏明确待完成。
- 若延期：先用周末预留/当日范围调整保课程主线，其次将旧接口的重复示范和非必要源码细节改为理解；新接口、关键实验及技术边界不压缩。延期内容如实记录，课后安排补验收；不把未完成任务标已完成。
- 1/24 以后，根据课程验收与实际薄弱点进入项目整合、二轮复习及独立检验。知识沉淀不自动提升 L0～L4；评估按项目能力标准进行。
- Spark 前五周只用不影响工作的弹性时间，Flink 学习期不挤占回家后的课程时间。参见 [Spark 学习计划](Spark学习计划.md)。
