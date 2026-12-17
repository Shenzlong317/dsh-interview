# Spark 每日学习计划（2026-12-18 至 2027-03-07）

> 第三版：按“只有 ch1 不重要、其余章节都重要（ch2 也有部署与源码操作）”重排。ch2 从压缩恢复到 1x 精学（18h00m）；ch3 内存管理、ch4 算子、ch7 Web UI 仍为重点；每天约 2h、周日复盘、1/1 元旦休息。

## 一、计划前提

- **学习周期**：2026 年 12 月 18 日（周五）至 2027 年 3 月 7 日（周日），共 **80 天**。
- **休息安排**：
  - **2027 年 1 月 1 日（周五，元旦）不安排任何 Spark 内容**：不看视频、不实操、不补课、不打卡。
  - 每周日 **12/20、12/27、1/3、1/10、1/17、1/24、1/31、2/7、2/14、2/21、2/28** 共 11 个**复盘缓冲日**：不排新视频，约 1h 复盘或补进度，可休息；**3/7（周日）为收尾日**（全文总结 + 总复习自测）。
- **课程范围**：覆盖《Spark视频课程目录文字整理.md》全部 **11 章、340 个视频条目**（339 个章节视频 + `Spark新课程全文总结.vep`）。章节原始时长合计 **90h05m**，含全文总结（约 0h15m）共 **90h20m**。
- **基础与重点**：已有 Spark 使用基础 → **只有 ch1 快速过**；**ch2～ch11 全部按重要内容投入**：ch2 的部署、spark-submit、IDEA / 打 jar 和 SparkSubmit / AM / Container 源码 1x 精学（18h00m）；重点仍是 **ch3 内存管理、ch4 算子、ch7 Web UI**；ch5 调度与 ch10 Spark SQL 同样完整投入。涉及实操的视频按“边看边做”计入学习用时。
- **时间预算**：67 个内容学习日平均 1h58m（范围 1h44m～2h12m）；收尾日 3/7 约 0h15m；周日复盘每个约 1h。全课程学习用时 **132h11m**，加 11 个周日复盘合计约 **143h**。
- **最终目标**：2027-03-07 前完成全部 340 个条目、重点笔记与实操、两个小项目和最终自测。

---

## 二、怎么“按原始时长”排期的

1. **能拿到的真实数据**：20 张截图只有文件名和章节文件夹名里的总时长（如 `ch2 …-12h15min`），**没有单条视频时长**。所以：每章原始总时长是准确的；章内单条时长按内容权重估算（名称含源码 / 深度 / 剖析的更长，复习 / 小结 / 简介的较短），并保证**章内估算之和 = 该章真实总时长**。
2. **学习用时 = 估算原始时长 × 课型系数**。系数已经包含观看倍速（1x～1.5x）、记笔记、暂停画图，以及实操课的暂停、跟敲、调试时间。
3. 每天按**学习用时约 2h** 切分（用动态规划切分，使每天落在 1h44m～2h12m 且尽量贴近 2h），而不是按“条数”平均；每天的计划用时见每日计划表的“用时”列。
4. 章界尽量不硬切：当天跨章时，前章收尾 + 后章开篇放在同一天；`ch9` 美股小项目的 2 条正好 2h，单独占 2/18 一天。

> **本版相对上一版的调整**：上一版把 ch2 当“非重点”压到 0.72（8h49m）；本版按“**只有 ch1 不重要**”重排——ch2 恢复为 1.47（**18h00m**，36 条 1x 精学 + 本地跟着做）；其余章节维持完整投入（ch3 12h41m、ch4 44h16m、ch7 5h30m 等），ch8 略调到 1.40。总用时由 123h00m 增至 **132h11m**，结束日由 2/28 顺延到 **3/7**。

### 各章时间预算

| 章节 | 原始时长 | 条目 | 综合系数 | 计划用时 | 处理方式 |
| --- | ---: | ---: | ---: | ---: | --- |
| ch1 入门导学 | 3h30m | 19 | 0.70 | 2h27m | **全课唯一非重点**：1.5x 快速过，只记结论 + 对比表，不跟敲 |
| ch2 结构与部署 | 12h15m | 36 | 1.47 | 18h00m | **重要（部署 + 提交 + 源码）**：层次结构 / 角色 / RPC 1.40；部署与核心类、spark-submit 参数与圆周率、IDEA / 打 jar 1.50～1.60，边看边在本地做；SparkSubmit → AM → Container 源码 1.45～1.50 跟读画图；源码技巧 1.30；复习 1.20 |
| ch3 存储与内存管理 | 8h15m | 32 | 1.54 | 12h41m | **重点①**：1x 精看，边看边画图 + 自己算 5GB 内存划分（复习 / 引入类 1.20） |
| ch4 RDD 与算子 | 29h35m | 105 | 1.50 | 44h16m | **重点②**：常用算子边看边敲（系数 1.65）；Shuffle / DAG / 持久化源码跟画流程（1.42）；手搓 WordCount（1.75）、自定义分区器（1.60）、累加器实战（1.55）；复习类 1.20 |
| ch5 调度模块 | 9h45m | 33 | 1.41 | 13h46m | 重要：1x 跟画调用链与时序图；第五章复习 1.20 |
| ch6 DRA | 1h10m | 7 | 1.38 | 1h36m | 重要：1x，配本地配置演示 |
| ch7 Web UI | 3h35m | 13 | 1.54 | 5h30m | **重点③**：对照本地 Web UI 逐页实操 + 整理排错清单；第七章复习 1.25 |
| ch8 补充知识点 | 1h45m | 7 | 1.40 | 2h27m | 重要：概念 1.35；pySpark 开发入门 / 实操 1.65 边看边跑；小结 1.15 |
| ch9 美股分析项目 | 0h50m | 2 | 2.40 | 2h00m | 实操小项目：边看边做（单独占 2/18 一天） |
| ch10 Spark SQL | 19h00m | 83 | 1.49 | 28h14m | 重要：SQL / DSL 边看边敲（1.55）；Catalyst / AQE / DPP 跟画流程（1.40）；入门段 1.35；复习类 1.20 |
| ch11 新能源小数仓 | 0h25m | 2 | 2.35 | 0h59m | 实操小项目：概述 1.50、实操 3.20 |
| 全文总结 | 约 0h15m | 1 | 1.00 | 0h15m | 收尾日 3/7 观看 |
| **合计** | **90h20m** | **340** | **1.46** | **132h11m** | 章节 90h05m + 全文总结 0h15m；重点 ch3 + ch4 + ch7 合计 62h27m，约占总用时 47% |

### 课型怎么处理（系数与每日动作）

| 课型 | 计划系数 | 覆盖内容 | 当天怎么做 |
| --- | ---: | --- | --- |
| 快速过（仅 ch1） | 0.70 | ch1 全部 19 条 | 1.25～1.5x 看，不逐行暂停；只留结论卡和对比表，不跟敲 |
| 边看边做（部署与操作） | 1.40～1.60 | ch2 的基础部署、SparkConf / SparkContext / SparkEnv / SparkSession、spark-submit 参数与圆周率案例、IDEA 工程与打 jar、spark-shell / spark-submit 运行任务 | 1x 看，**边看边在自己的环境跟着做一遍**（命令、参数、打包、提交），不额外扩展新代码；做完在命令模板上补注释 |
| 概念 + 源码跟画 | 1.20～1.55 | ch2 的层次结构 / RPC / AM / cluster 提交 / SparkSubmit / Container、ch3 核心流程、ch4 Shuffle / DAG / 持久化 / 特殊变量、ch5、ch6、ch7 页面讲解、ch8 概念、ch10 Catalyst / AQE / DPP | 1x 看；只跟主调用链，暂停画流程 / 时序；每段留 1 张图或 3 条结论；各章“复习 / 引入”类视频 1.20 左右，配闭卷自测 |
| 边看边敲（算子 / SQL） | 1.55～1.75 | ch4 常用算子（1.65）、手搓 WordCount（1.75）、自定义分区器（1.60）、累加器实战（1.55）、ch8 pySpark（1.65）、ch10 SQL / DSL（1.55） | **先看一小段 → 暂停 → 自己敲 / 操作一遍并跑通 → 再看下一个**；系数已含暂停、敲代码、排错时间，所以当天条数明显少于纯概念日 |
| 小项目实操 | 2.35～3.20 | ch9 美股分析（2.40，2 条 = 2h 一天）、ch11 新能源小数仓（概述 1.50 + 实操 3.20） | 边看边做：数据准备 → 写代码 → 跑结果 → 记录指标口径与结论；环境不齐就用等价数据或整理完整步骤 |
| 复习 / 总结 | 1.00～1.20 | 各章复习 / 小结 / 总结视频、`Spark新课程全文总结` | 1.25～1.5x 看，配合闭卷自测；全文总结放在 3/7 收尾日 |

> 说明：系数是把“观看倍速 + 暂停记笔记 + 实操时暂停跟敲”合并后的折算值，用来排每天约 2h 的预算，不需要在打卡时精确计时；如果某天某段明显比预估快或慢，以当天的“当日重点 / 产出”是否完成为准。

---

## 三、阶段总览

| 阶段 | 日期 | 内容 | 条目 | 计划用时 | 里程碑 |
| --- | --- | --- | ---: | ---: | --- |
| 阶段一 | 12/18～12/30 | ch1（快速过）+ ch2 全部（**重要：部署 + 提交 + 源码**；12/30 后半进入 ch3） | 55 | 20h27m | 第 1 章结论卡；本地环境与 IDEA 打 jar 提交跑通；client / cluster 对比表与 SparkSubmit 提交链路图；Container / 资源本地化笔记；第 2 章一页纸总结 |
| 阶段二 | 12/30～1/7 | ch3 全部（**重点：内存管理**） | 32 | 12h41m | 静态 vs 统一内存管理对比表；5GB 内存划分自己算一遍；BlockManager / MemoryStore 读写与淘汰落盘流程图；StorageLevel 组合表；序列化 / 压缩对比表 |
| 阶段三 | 1/8～2/3 | ch4 全部（**重点：算子** + Shuffle / DAG / 持久化 / 特殊变量） | 105 | 44h16m | 常用算子逐个敲过；手搓 WordCount 两版；Shuffle 写入 / 读取与 Stage 划分流程图；cache / persist / checkpoint / 广播变量 / 累加器对比与实操 |
| 阶段四 | 2/3～2/11 | ch5 全部 + ch6 全部 | 40 | 15h23m | 作业执行全流程时序图（DAGScheduler → TaskScheduler → SchedulerBackend → Executor）；第 5 章面试题 10 题；DRA 配置实操记录 |
| 阶段五 | 2/12～2/18 | ch7 全部（**重点：Web UI**）+ ch8 + ch9 | 22 | 9h58m | Web UI 各页面速查 + 报错排查清单；pySpark 示例或步骤；美股分析小项目实操记录 |
| 阶段六 | 2/19～3/6 | ch10 全部 + ch11 | 85 | 29h13m | SQL / DSL 函数速查表、开窗与 Join 策略练习；一条 SQL 的旅行；AQE / DPP 要点；新能源小数仓实操 |
| 收尾 | 3/7 | `Spark新课程全文总结`（1 条） | 1 | 0h15m | 全文总结 + 总复习 + 最终自测与验收 |
| **合计** | **12/18～3/7** | **ch1～ch11 + 全文总结** | **340** | **132h11m** | |

> 注：阶段表用时按未舍入值四舍五入，分项相加可能与合计差 1～2 分钟；每日表用时已用最大余数法配平，相加严格等于 132h11m。

---

## 四、与 Flink 并行学习的节奏

Flink 计划为 2026-12-16 至 2027-01-24（工作日约 2h、周末 6.5～7h，共 40 天，1/1 休息）。**重叠期只有 12/18～1/24 五周多**，恰好覆盖本计划的 ch1、ch2、ch3 和 ch4 前 60 条（算子 + Shuffle 写入 / 读取）；1/25 起 Flink 已结束，Spark 独占每天 2h。

1. **优先级**：12/18～1/24 期间 Flink 有 1/24 硬截止，优先保 Flink 进度；Spark 当天至少看完视频并记下要点，编码练习可顺延到最近的周日复盘日（复盘日可延长到约 2h）。
2. **时段建议**：工作日把 Spark 2h 放在早上或午休（1h）+ Flink 结束后（1h），或先 Spark 2h 再 Flink 2h；周六 Spark 2h 与 Flink 6.5～7h 分开时段；周日的 Spark 复盘 1h 放在 Flink 复盘前后。
3. **重周提醒**：第 2 周（ch2 精学）到第 6 周（ch4 Shuffle 源码）是全程最吃“动手 + 跟源码”的阶段，又正叠在 Flink 重叠期；这期间若某天加班或状态差，宁可把当天部分算子练习挪到周日，也不要压缩 ch2 的部署 / 提交主线和 ch3 的内存划分、ch4 的手搓 WordCount。
4. **对照学习**：同一周两门课讲到相似主题时，用下表互相印证，不要混为一谈。

| 主题 | Spark（本计划） | Flink（Flink 计划） | 对照要点 |
| --- | --- | --- | --- |
| 执行模型 | RDD DAG，按宽依赖切分 Stage | DataStream 算子链、按 Shuffle 切分执行图 | 都会在数据重分布处切断；Spark 批式拉取，Flink 流式推送 |
| Shuffle | Hash / Bypass / Sort Shuffle，Write 溢写 + Read 拉取（`ch4-47 ~ ch4-69`） | 网络缓冲区的 Shuffle / Exchange、反压 | 关注分区规则、溢写与拉取 / 推送差异 |
| 调度 | DAGScheduler → TaskScheduler → SchedulerBackend → Executor（ch5） | JobManager（Dispatcher / JobMaster）→ TaskManager / Slot → Task | 谁划分阶段、谁分配资源、谁汇报状态 |
| 资源与部署 | Spark on YARN：client / cluster、AM、Container、Executor、DRA（ch2、ch6） | Flink on YARN：Session / Per-Job / Application、JM / TM、Slot | 角色映射与部署模式选型 |
| 容错 / 持久化 | cache / persist / checkpoint，血缘重算（`ch4-90 ~ ch4-96`） | State、Checkpoint / Savepoint、屏障对齐 | Spark checkpoint 截断血缘并落盘；Flink 周期性状态快照；别把两者概念混淆 |
| 内存 | 统一内存管理：Execution / Storage 动态占用，堆内 / 堆外（ch3） | TaskManager 内存模型、托管内存 | 都关注堆内 / 堆外与内存复用 |
| SQL | Spark SQL：Catalyst（Parser → Analyzer → Optimizer → Planner）、AQE、DPP（ch10） | Flink SQL：Calcite 解析优化、Table API | 对比逻辑计划 / 物理计划的优化时机 |

---

## 五、每日详细计划

> 打卡栏：完成后在 `☐` 中打勾或改为 `☑`。每行“学习内容”为该日要看的视频范围（按目录顺序连续推进），“用时”为按原始时长 × 课型系数估算的计划用时，供参考，不必精确计时。**1/1 元旦全天休息，不安排任何内容。**

### 第 1 周（12/18～12/20）：ch1 快速过 + ch2 开篇（层次结构 / RPC）

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 12/18 | 周五 | `ch1-0 ~ ch1-14`（15 条） | 1h55m | **`ch1` 快速过（全课唯一非重点）**：学习心得与建议；版本更新（Spark / Scala / Java 版本选择）及两道常见面试题；批计算 vs 流计算、流批一体；常见计算引擎；常见数据架构与 MPP 架构；集群与分布式、Master-Slaver / 主备 / 去中心化三种架构。产出：版本组合结论卡 + 架构对比表。 | ☐ |
| 12/19 | 周六 | `ch1-15 ~ ch1-18`（4 条） + `ch2-1 ~ ch2-3`（3 条） | 1h57m | `ch1` 收尾：Spark 到底是什么、发展历程及国内使用、社区发展、大数据生态圈；**进入 `ch2`（重要：部署 + 提交 + 源码）**：Spark 层次结构详解、集群常见角色剖析、组件通讯 RPC 框架剖析。**动手**：按课程核对本地 Spark 环境（已有则确认版本一致），跑通一个 `spark-shell` 示例。产出：Spark 层次结构图 + 角色职责表 + 环境可用记录。 | ☐ |
| 12/20 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch1-0 ~ ch1-18`、`ch2-1 ~ ch2-3`：闭卷画第 1 章导图；用 1 分钟说清 Spark 定位、三种 Master-Slaver 架构与版本组合结论；确认本地 Spark 环境可用；把本周疑问列成问题清单。有欠账今天补齐。 | ☐ |

> 本周里程碑：第 1 章思维导图完成；版本组合结论卡；能说清 Spark 定位与三种 Master-Slaver 架构；本地 Spark 环境可用、跑通 `spark-shell`；Spark 层次结构图与角色职责表。

### 第 2 周（12/21～12/27）：ch2 核心类、spark-submit 与 client / cluster 提交

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 12/21 | 周一 | `ch2-4 ~ ch2-7`（4 条） | 1h55m | Spark on YARN 中 ApplicationMaster 角色剖析；Spark 基础环境部署；核心类 `SparkConf`；上下文核心类 `SparkContext`。**动手**：按视频核对本地部署；在 `spark-shell` 里改 `SparkConf` 项并观察 `sc` 初始化日志。产出：SparkConf 常用配置速查 + SparkContext 初始化流程图。 | ☐ |
| 12/22 | 周二 | `ch2-8 ~ ch2-11`（4 条） | 1h59m | 核心类 `SparkEnv`；会话核心类 `SparkSession`；`spark-submit` 常见参数讲解；`spark-submit` 提交参数圆周率案例分析。**动手**：用 `spark-submit` 提交圆周率示例，分别改 `--master`、`--executor-memory`、`--executor-cores` 等参数观察日志差异。产出：spark-submit 参数速查表（默认值与优先级）+ 圆周率案例运行记录。 | ☐ |
| 12/23 | 周三 | `ch2-12 ~ ch2-15`（4 条） | 1h49m | 使用 IDEA 进行 Spark 程序开发基础环境搭建；开发初体验及打 jar 包；使用 `spark-submit` 运行任务及 `spark-shell` 基础使用；Spark on YARN 的 client 模式详解。**动手**：在 IDEA 写 WordCount / Pi，`mvn package` 打 jar，用 `spark-submit --master local[*]` 跑通（有 YARN 环境再跑 yarn client）。产出：IDEA 工程 + 打包提交命令模板 + client 模式流程图。 | ☐ |
| 12/24 | 周四 | `ch2-16 ~ ch2-19`（4 条） | 2h06m | Spark on YARN 的 cluster 模式详解；client 与 cluster 两种作业提交模式的区别（重点理解）；Linux shell 脚本里 `bash`、`source`、`exec` 的区别深度剖析；`spark-class` 脚本深度剖析。**动手**：对照源码读 `spark-submit` / `spark-class` 脚本，标出 `exec`、`source` 关键行。产出：client vs cluster 对比表 + `spark-class` 启动链路笔记。 | ☐ |
| 12/25 | 周五 | `ch2-20 ~ ch2-22`（3 条） | 1h47m | 从源码角度看 client 模式下 Driver 和 SparkSubmit 的关系；`SparkSubmit` 源码之 `runMain` 方法分析；`SparkSubmit` 源码之 client 模式下的 Driver 剖析。**动手**：在 IDEA 断点跟 `SparkSubmit.runMain` → `run` → `submit`，对照 `spark-submit` 脚本读参数解析。产出：SparkSubmit 启动主线图（脚本 → 参数解析 → 反射调用 main）。 | ☐ |
| 12/26 | 周六 | `ch2-23 ~ ch2-25`（3 条） | 1h48m | `SparkSubmit` 源码之 cluster 模式下 `submitApplication` 方法；`createContainerLaunchContext` 方法剖析；`SparkSubmit` 源码之 ApplicationMaster 剖析。**动手**：对照 `SparkSubmit`、`ApplicationMaster`、`ExecutorLauncher` / `YarnAllocator` 源码跟读 AM 启动命令与 classpath 拼接。产出：cluster 模式提交时序图（Driver → AM → Container → Executor）。 | ☐ |
| 12/27 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch2-4 ~ ch2-25`：闭卷画 Spark on YARN 的 client / cluster 两条提交链路，标出 SparkSubmit、Driver、AM、Container、Executor 的位置；复述两种模式的区别与适用场景。补看本周落下的内容。 | ☐ |

> 本周里程碑：SparkConf → SparkContext → SparkEnv → SparkSession 创建关系图；IDEA 工程 + 打 jar + `spark-submit` 跑通圆周率案例；spark-submit 参数速查表；client / cluster 对比表与 SparkSubmit client 链路图。

### 第 3 周（12/28～1/3）：ch2 收尾（SparkSubmit 源码）+ ch3 内存管理开篇

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 12/28 | 周一 | `ch2-26 ~ ch2-29`（4 条） | 2h02m | `SparkSubmit` 源码之 client 模式后续流程；Container 的本质是什么；补充知识点：源码分析技巧；Container 三个启动脚本分析及重要结论。**动手**：跟读 executor 启动脚本（`launch_container.sh` / `executor.sh`），记录 Container 如何拉起 `CoarseGrainedExecutorBackend`。产出：Container 一句话定义 + 三脚本笔记 + 源码阅读技巧清单。 | ☐ |
| 12/29 | 周二 | `ch2-30 ~ ch2-33`（4 条） | 1h52m | `SparkSubmit` 源码相关结论（面试题）；`LinuxContainerExecutor` 简单了解；Spark on YARN 中 Container 和 Executor 的内存关系详解；资源本地化及相关参数讲解。**动手**：提交一次 on YARN 作业（或对照课程日志）查看 `__spark_conf__`、`__spark_libs__`、`__spark_hadoop_conf__` 等本地化目录。产出：Container 与 Executor 内存关系图 + 资源本地化目录清单。 | ☐ |
| 12/30 | 周三 | `ch2-34 ~ ch2-36`（3 条） + `ch3-1 ~ ch3-2`（2 条） | 2h03m | `ch2` 收尾：资源本地化演示及源码分析、用资源本地化解释的两个日常问题、第二章复习；**进入 `ch3` 内存管理**：内存管理的概念引入、静态内存管理之堆内内存管理。**动手**：按课程公式算一遍静态堆内内存划分（预热明天的 5GB 划分）。产出：`ch2` 一页纸总结（部署 → 提交模式 → SparkSubmit / AM / Container 源码主线）+ 静态内存划分公式。 | ☐ |
| 12/31 | 周四 | `ch3-3 ~ ch3-7`（5 条） | 1h59m | 静态内存管理之堆外内存管理；统一内存管理之堆内内存的划分、堆外内存的划分、动态占用机制规则；**动手：计算 5GB 执行程序内存的各区域划分**（按课程口径写出保留内存、统一内存池、Execution / Storage 初值）。产出：5GB 内存划分计算表 + 动态占用规则图（谁借谁、什么时候还）。 | ☐ |
| 01/01 | 周五（元旦） | **元旦休息** | — | 不安排任何 Spark 学习内容：不看视频、不实操、不补课、不打卡。 | — |
| 01/02 | 周六 | `ch3-8 ~ ch3-12`（5 条） | 2h03m | Spark memory 包里其他核心类讲解；BlockManager 的定义与理解；存储体系架构组成剖析；数据块 Block 详解；MemoryStore 概述剖析。**动手**：在 IDEA 打开 Spark 源码定位 `MemoryManager`、`BlockManager`、`MemoryStore`、`BlockId`、`StorageLevel`，画类关系图。产出：存储模块类关系图。 | ☐ |
| 01/03 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch2-26 ~ ch2-36`、`ch3-1 ~ ch3-12`：闭卷默写堆内 / 堆外与统一内存管理划分、动态占用规则；画出 BlockManager 存储体系与 MemoryStore 的位置图。补看本周落下的内容。 | ☐ |

> 本周里程碑：`ch2` 一页纸总结（部署 + 提交 + SparkSubmit / AM / Container / 资源本地化主线）；静态 vs 统一内存管理对比表；5GB 内存划分自己算一遍；BlockManager 存储体系类关系图。

### 第 4 周（1/4～1/10）：ch3 内存管理收尾 + ch4 RDD 与创建 RDD

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 01/04 | 周一 | `ch3-13 ~ ch3-15-2`（4 条） | 1h48m | ValuesHolder 的深度解读；`MemoryStore.putBytes` 方法讲解；`putIterator` 源码深入解析（`ch3-15-1`）；补充：Either 和 Option 使用方法剖析（`ch3-15-2`）。**动手**：逐行跟 `putBytes` / `putIterator`，标出序列化、`MemoryEntry`、`memorySize` 的赋值点。产出：putIterator 流程图 + Either / Option 速查。 | ☐ |
| 01/05 | 周二 | `ch3-16 ~ ch3-20`（5 条） | 2h01m | 以 RDD 的缓存为例看 `putIterator` 的流程；`putIteratorAsValues` 方法；`putIteratorAsBytes` 方法；对 Block 读写时锁相关的问题剖析；MemoryStore 读取数据。**动手**：本地跑一个 `persist(MEMORY_ONLY)` 的 RDD 缓存案例，同时在源码里跟读 MemoryStore 写入与读取路径。产出：RDD 缓存落内存全链路笔记 + 锁机制要点（BlockInfo 锁 vs 全局锁）。 | ☐ |
| 01/06 | 周三 | `ch3-21 ~ ch3-25`（5 条） | 2h01m | MemoryStore 删除数据及复盘；DiskStore 基本阐述及常见操作；Block 淘汰和落盘；存储级别 StorageLevel 剖析；BlockManager 存储 Block 终极汇总。**动手**：跑一次 `MEMORY_AND_DISK` 缓存并查看 `diskStore` 目录；在 `StorageLevel` 源码逐一核对各字段。产出：StorageLevel 预设组合表（`_useDisk` / `_useMemory` / `_useOffHeap` / `_deserialized` / `_replication`）+ StorageLevel 选择建议。 | ☐ |
| 01/07 | 周四 | `ch3-26 ~ ch3-31`（6 条） | 2h02m | BlockManager 总结陈词；序列化概念讲解；Spark 中的序列化详解及 JavaSerializer；KryoSerializer 详解；Spark 中的压缩详解；第三章内容复习。**动手**：注册 Kryo 序列化器（`spark.serializer`），对比 Java 序列化的体积与耗时。产出：`ch3` 一页纸总结（内存划分 → BlockManager / MemoryStore / DiskStore → 序列化 / 压缩）+ Kryo 配置模板。 | ☐ |
| 01/08 | 周五 | `ch4-1 ~ ch4-5`（5 条） | 2h01m | **`ch4` 开篇（算子与源码，全课最长一章：105 条 / 44h16m）**：RDD 概念的深入剖析；RDD 的核心属性；使用 `parallelize` 或 `makeRDD` 创建 RDD；使用 `textFile` 读取本地或 HDFS 文件；IDEA 上使用 `textFile` 读取项目内文件的三种方式。**动手**：建一个算子练习工程，用 5 种方式创建 RDD 并打印 `getNumPartitions`。产出：创建 RDD 方式速查 + RDD 五大属性图。 | ☐ |
| 01/09 | 周六 | `ch4-6 ~ ch4-10`（5 条） | 2h03m | `textFile` 及 `HadoopRDD` 的源码分析；`textFile` 任务数实践演示；迭代器模型深入讲解；`defaultMinPartitions` 方法剖析；Spark 作业中的相关概念及分区数和并行度的区别。**动手**：对比本地模式与指定 `master` 时 `textFile` 分区数的变化，验证 `defaultParallelism` 规则。产出：分区数计算笔记 + 迭代器模型图 + 分区数与并行度区别。 | ☐ |
| 01/10 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch3-13 ~ ch3-31`、`ch4-1 ~ ch4-10`：闭卷复述 MemoryStore 读写 / 淘汰 / 落盘链路与 StorageLevel 各组合；口述 RDD 五大属性、创建方式、分区数怎么算、并行度与分区数区别。补看本周落下的内容。 | ☐ |

> 本周里程碑：MemoryStore put / read 源码链路图与锁机制要点；StorageLevel 预设组合表；`ch3` 一页纸总结（内存 → BlockManager / MemoryStore / DiskStore → 序列化 / Kryo）+ Kryo 配置模板；RDD 五大属性 + 5 种创建方式 + 分区数计算笔记。

### 第 5 周（1/11～1/17）：ch4 常用 Transformation 算子

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 01/11 | 周一 | `ch4-11 ~ ch4-14`（4 条） | 1h49m | 两种算子的区别（Transformation / Action）；`map` 算子深入剖析；`mapPartitions` 算子深入讲解；`mapPartitionsWithIndex` 算子讲解。**动手**：对同一数据分别写 `map`、`mapPartitions`、`mapPartitionsWithIndex`，对比执行次数、结果以及 mapPartitions 复用连接的写法。产出：三种 map 系算子对比表。 | ☐ |
| 01/12 | 周二 | `ch4-15 ~ ch4-18`（4 条） | 1h52m | `flatMap` 算子详解；`mapValues` 和 `flatMapValues` 算子详解；`glom` 算子详解；`filter` 算子详解。**动手**：各写一个最小示例并打印结果，体会 flatMap 的“一变多”、mapValues 只作用于 value。产出：常用转换算子“输入 → 输出”速查卡。 | ☐ |
| 01/13 | 周三 | `ch4-19 ~ ch4-22`（4 条） | 1h57m | `sample` 算子详解；`distinct` 算子详解；`coalesce` 算子深度拆解；`repartition` 算子深入剖析。**动手**：用 `glom` 打印各分区内容，对比 coalesce（默认不 shuffle）与 repartition（shuffle）对分区数的影响。产出：重分区算子对比表（是否 shuffle、能否增大分区）。 | ☐ |
| 01/14 | 周四 | `ch4-23 ~ ch4-26`（4 条） | 1h52m | `sortByKey` 和 `sortBy` 算子详解；`intersection` 算子剖析；`join` 算子剖析；`cogroup` 算子剖析。**动手**：写一个小表 join 与 cogroup 示例，打印结果并用 `toDebugString` 看是否产生 Shuffle。产出：join 系算子与 Shuffle 关系表。 | ☐ |
| 01/15 | 周五 | `ch4-27 ~ ch4-30`（4 条） | 1h52m | `union` 算子剖析；`subtract` 算子剖析；`cartesian` 算子剖析；`zip` 算子剖析。**动手**：各跑通一个示例；注意 `zip` 要求分区数一致、`cartesian` 是笛卡尔积。产出：集合类算子对比表（是否 shuffle、分区数变化）。 | ☐ |
| 01/16 | 周六 | `ch4-31 ~ ch4-34`（4 条） | 1h52m | `zipPartitions` 算子剖析；`partitionBy` 算子剖析；`groupByKey` 和 `groupBy` 算子剖析；`reduceByKey` 算子剖析。**动手**：对比 `groupByKey` 与 `reduceByKey` 的 Shuffle 写入差异（看 `toDebugString` 与 Spark UI 的 Stage）。产出：groupByKey vs reduceByKey 对比（map 端聚合、性能）+ 分区器作用笔记。 | ☐ |
| 01/17 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch4-11 ~ ch4-34`：闭卷写 10 个高频算子示例，逐个标注“是否产生 Shuffle”；口述 coalesce / repartition 差异与 groupByKey / reduceByKey 的性能差别。补看本周落下的内容。 | ☐ |

> 本周里程碑：常用 Transformation 算子逐个敲过并标注是否 Shuffle；map 系三算子对比表；coalesce / repartition 对比表；groupByKey vs reduceByKey 差异（看 DAG / UI）。

### 第 6 周（1/18～1/24）：ch4 Action、手搓 WordCount 与 Shuffle 写入 / 读取

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 01/18 | 周一 | `ch4-35 ~ ch4-38`（4 条） | 1h51m | `aggregateByKey` 算子剖析；`combineByKey` 算子详解；自定义 Transformation 算子；`collect` 和 `collectAsMap` 算子剖析。**动手**：手写一个自定义变换算子（`new MapPartitionsRDD`）并运行；用 `collectAsMap` 取回小表。产出：aggregateByKey 与 combineByKey 的对应关系图 + 自定义 Transformation 代码。 | ☐ |
| 01/19 | 周二 | `ch4-39 ~ ch4-42`（4 条） | 1h51m | `foreach` 和 `foreachPartition` 讲解；`count`、`take`、`takeSample`、`takeOrdered`、`top` 算子剖析；`countByKey` 和 `countByValue` 算子剖析；`first`、`reduce`、`aggregate`、`fold` 算子剖析。**动手**：写 `foreachPartition`（批量写 / 连接复用）示例，对比 `reduce`、`aggregate`、`fold` 的初值差异。产出：Action 算子分类速查（取数、计数、聚合、输出）。 | ☐ |
| 01/20 | 周三 | `ch4-43 ~ ch4-46`（4 条） | 1h49m | `save` 相关算子剖析；自定义 Action 算子；Transformation 和 Action 算子的判别；**手搓 WordCount**（重点实操）。**动手**：手搓 WordCount 至少两版（`groupByKey` 版与 `reduceByKey` 版），并写一个自定义 Action。产出：WordCount 两版代码 + `toDebugString` 对比（Stage 数与 Shuffle）。 | ☐ |
| 01/21 | 周四 | `ch4-47 ~ ch4-51`（5 条） | 1h58m | （进入 Shuffle 与 DAG）Shuffle 的通识及发展历史；Spark 两种 Hash Shuffle 详细剖析；Spark Sort Shuffle 深度讲解；SortShuffle 优化之 bypass 运行机制；Spark 为什么要放弃 HashShuffle。**动手**：画 HashShuffle（1.0 与 1.1 合并机制）与 SortShuffle 的写盘文件对比图，对照 `spark.shuffle.manager` 参数。产出：Shuffle 演变时间线图 + bypass 触发条件。 | ☐ |
| 01/22 | 周五 | `ch4-52 ~ ch4-55`（4 条） | 1h52m | Spark Shuffle 流程讲解；Spark 注册 Shuffle 源码分析；bypass write 源码深度剖析；SortShuffle 源码分析之外排算法理论分析。**动手**：在 IDEA 跟读 Shuffle 注册流程与 `bypassMergeThreshold` 判定分支。产出：Shuffle 注册流程图 + 外排算法理论笔记。 | ☐ |
| 01/23 | 周六 | `ch4-56 ~ ch4-60`（5 条） | 1h50m | SortShuffle 外排中两种数据结构分析（PartitionedPairBuffer / PartitionedAppendOnlyMap）；SortShuffle Write 源码分析；UnsafeShuffleWriter 和 SortShuffleWriter 简单比较；Spark Shuffle `getReader` 详细剖析；Shuffle Read（fetch）的几个问题。**动手**：画出 SortShuffle Write“排序缓冲 → 溢写 → 合并 → data / index 文件”流程；定位 `ExternalSorter`、`ShuffleExternalSorter` 源码。产出：Shuffle Write 流程图 + getReader 读取流程要点。 | ☐ |
| 01/24 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch4-35 ~ ch4-60`：合上笔记手画 SortShuffle Write 与 Shuffle Read 流程；口述 `reduceByKey` 为什么能在 map 端预聚合、外排两种数据结构的分工。补看本周落下的内容。 | ☐ |

> 本周里程碑：Action 算子分类速查；手搓 WordCount 两版 + 自定义 Transformation / Action；Shuffle 演变时间线图；SortShuffle Write / Read 流程图；getReader 读取流程要点。

### 第 7 周（1/25～1/31）：ch4 Shuffle 收尾、分区器、DAG 与宽窄依赖

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 01/25 | 周一 | `ch4-61 ~ ch4-66`（6 条） | 1h59m | Shuffle 数据的清理原理讲解；Shuffle 数据的复用及容错；MapOutputTracker 概念解析、代码执行流程剖析、架构总结；tungsten-sort Shuffle 简介。**动手**：画 MapOutputTrackerMaster / Worker / WorkerEndpoint 三者取数据流程。产出：MapOutputTracker 架构图 + Shuffle 清理与容错要点。 | ☐ |
| 01/26 | 周二 | `ch4-67 ~ ch4-71`（5 条） | 2h02m | External Shuffle Service（ESS）讲解分析；push-based shuffle 分析解释；Spark Shuffle 和 MapReduce Shuffle 的区别剖析；Spark 中分区器概念的深入理解；HashPartitioner 深度剖析。**动手**：在 Spark UI 的 Stages 页看 Shuffle Read / Write 指标，对应到源码字段。产出：Spark vs MR Shuffle 对比表 + HashPartitioner 源码笔记。 | ☐ |
| 01/27 | 周三 | `ch4-72 ~ ch4-76`（5 条） | 2h06m | RangePartitioner 深度剖析；`defaultPartitioner` 方法深度讲解；**自定义分区器开发**（实操）；DAG 概念详细剖析；宽窄依赖概念剖析。**动手**：实现一个自定义 Partitioner（按 key 哈希取模或按范围）并验证分区结果。产出：自定义分区器代码 + DAG / 宽窄依赖概念图。 | ☐ |
| 01/28 | 周四 | `ch4-77 ~ ch4-80`（4 条） | 1h49m | 依赖的源码深度剖析拆解；宽窄依赖算子判断标准；纯窄依赖算子深度剖析；纯宽依赖算子深度剖析。**动手**：整理“算子 → 依赖类型”判定表，并用 `toDebugString` 验证。产出：宽窄依赖判定表 + Dependency 源码类图（NarrowDependency / ShuffleDependency）。 | ☐ |
| 01/29 | 周五 | `ch4-81 ~ ch4-85`（5 条） | 2h04m | “墙头草”算子深度剖析；“似马非马”算子深度剖析；并行度推断规则汇总；Stage 划分算法讲解及演示；Stage 内流水线执行模式详细剖析。**动手**：用 `toDebugString` 打印 3 个不同算子的 DAG，对照并行度推断规则解释 Stage 数量。产出：Stage 划分演示笔记（含 1 个反例）。 | ☐ |
| 01/30 | 周六 | `ch4-86 ~ ch4-90`（5 条） | 2h01m | Spark 中宽依赖的深度剖析；Spark DAG 是如何解决 MapReduce 的局限性的；RDD 的 `toDebugString` 工具详细剖析；宽窄依赖的分区容错；RDD 缓存概念详细剖析。**动手**：在本地跑一个多 Stage 作业，逐行读 `toDebugString` 输出。产出：DAG vs MapReduce 对比 + `toDebugString` 读法笔记。 | ☐ |
| 01/31 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch4-61 ~ ch4-90`：口述 Shuffle 清理 / 容错、MapOutputTracker、ESS 与 push-based shuffle；默写宽窄依赖判定与 Stage 划分规则，并用一道题的 `toDebugString` 自证。补看本周落下的内容。 | ☐ |

> 本周里程碑：MapOutputTracker 架构图；Spark vs MR Shuffle 对比表；自定义分区器代码；宽窄依赖判定表 + Dependency 类图；Stage 划分演示 + `toDebugString` 读法；DAG vs MapReduce 对比。

### 第 8 周（2/1～2/7）：ch4 持久化 / 特殊变量收尾 + ch5 DAGScheduler / TaskScheduler

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 02/01 | 周一 | `ch4-91 ~ ch4-95`（5 条） | 2h07m | `cache` 和 `persist` 剖析及缓存的回收和替换；缓存的写与读核心流程；`checkpoint` 概念；`checkpoint` 写与读源码深度分析；缓存和检查点区别分析。**动手**：同一份数据分别 `cache()` 与 `checkpoint()`，对比作业前后 Stage、`storageLevel` 与血缘变化。产出：cache / persist / checkpoint 三者对比表。 | ☐ |
| 02/02 | 周二 | `ch4-96 ~ ch4-100`（5 条） | 1h57m | RDD 的持久化总结及再次回顾 unroll 概念；广播变量概念及特点；广播变量案例分析；广播变量写与读源码；累加器概念及功能。**动手**：跑一个广播变量 map 端 join 小案例，并写一个累加器计数。产出：广播变量 vs 普通变量对比 + 累加器使用注意（transformation 中重复累加的坑）。 | ☐ |
| 02/03 | 周三 | `ch4-101 ~ ch4-105`（5 条） + `ch5-01`（1 条） | 1h55m | 累加器的实验分析、累加器核心源码分析；自定义累加器开发实战；两种特殊变量总结；第四章复习；**进入 `ch5` 调度模块**：Spark 调度模块简述。**动手**：实现一个自定义 `AccumulatorV2`（如收集异常信息）。产出：`ch4` 一页纸总结（算子 → 依赖 / Stage → Shuffle → 持久化 → 特殊变量）+ 自定义累加器代码。 | ☐ |
| 02/04 | 周四 | `ch5-02 ~ ch5-06`（5 条） | 1h59m | DAGScheduler 的作用；Stage 的分类详细剖析；DAGScheduler 的初始化；从 `runJob` 到 `handleJobSubmitted` 处理流程分析；Stage 划分的理论分析。**动手**：在 IDEA 跟 `DAGScheduler.runJob` → `handleJobSubmitted` → `createResultStage` 主线。产出：DAGScheduler 处理流程图（前半段）。 | ☐ |
| 02/05 | 周五 | `ch5-07 ~ ch5-10`（4 条） | 1h53m | Stage 的划分和创建的源码分析；监听器模型；`submitStage` 提交 Stage 源码分析 1、2。**动手**：继续跟读 `getMissingParentStages` → `submitStage` → `submitMissingTasks`，画 Stage 递归提交图。产出：Stage 划分与提交源码笔记。 | ☐ |
| 02/06 | 周六 | `ch5-11 ~ ch5-15`（5 条） | 2h01m | DAGScheduler 流程汇总及重要结论；TaskScheduler 核心功能剖析；Task 类型详细剖析；TaskSet 和 TaskSetManager 类型分析；`ExecutorAllocationClient` 和 `HealthTracker` 类型简要分析。**动手**：画一张 DAGScheduler 与 TaskScheduler 交互时序图（`taskScheduler.submitTasks(TaskSet)`）。产出：调度模块总时序图（DAGScheduler ↔ TaskScheduler）。 | ☐ |
| 02/07 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch4-91 ~ ch4-105`、`ch5-01 ~ ch5-15`：口述 cache / checkpoint / 广播变量 / 累加器的区别与坑点；闭卷画 DAGScheduler 划分 Stage 与提交 TaskSet 的主线。补看本周落下的内容。 | ☐ |

> 本周里程碑：cache / persist / checkpoint 对比表；广播变量 map 端 join + 自定义累加器代码；`ch4` 一页纸总结；DAGScheduler 处理流程与 Stage 提交源码图；调度模块总时序图（DAGScheduler ↔ TaskScheduler）。

### 第 9 周（2/8～2/14）：ch5 调度收尾、ch6 DRA 与 ch7 Web UI 开篇

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 02/08 | 周一 | `ch5-16 ~ ch5-19`（4 条） | 1h45m | ResourceProfile 及 ResourceProfileManager 深度讲解；TaskScheduler 的初始化和启动源码剖析；`submitTasks` 方法讲解；FIFO 和 FAIR 两种模式剖析。**动手**：用 `fairscheduler.xml` 配置 FAIR 模式并在 UI 观察两个池的任务分配。产出：FIFO vs FAIR 对比表 + submitTasks 源码笔记。 | ☐ |
| 02/09 | 周二 | `ch5-20 ~ ch5-23`（4 条） | 1h48m | 推测执行深度剖析；SchedulerBackend 的作用及工作流程详解；SchedulerBackend 源码分析剖析；Spark 中的重试机制。**动手**：开启 `spark.speculation=true` 并人为让 task 变慢（sleep），观察推测任务日志。产出：推测执行触发条件清单 + 重试参数表（`maxFailures` / task 重试 / stage 重试）。 | ☐ |
| 02/10 | 周三 | `ch5-24 ~ ch5-28`（5 条） | 2h11m | Spark 中黑名单机制的详细剖析；本地化机制级别深度剖析；Spark 源码中的 Barrier 机制浅谈；粗粒度和细粒度剖析（粗粒度 / 细粒度资源申请）；关于 Executor 核心概念的理解。**动手**：调大 `spark.locality.wait` 并在日志里观察位置级别变化（或对照课程日志）。产出：黑名单与本地化参数笔记。 | ☐ |
| 02/11 | 周四 | `ch5-29 ~ ch5-33`（5 条） | 1h57m | Executor 初始化流程及 SparkContext 对 Executor 个数的要求；Executor 如何去执行任务（`launchTask` → `TaskRunner.run`）；Executor 心跳机制深度剖析；Spark 作业执行全流程分析；第五章复习。**动手**：画“Spark 作业执行全流程”总图（提交 → DAGScheduler → TaskScheduler → SchedulerBackend → Executor → 结果回传）。产出：`ch5` 一页纸总结 + 作业执行全流程总图（面试复述版）。 | ☐ |
| 02/12 | 周五 | `ch6-1 ~ ch6-7`（7 条） + `ch7-01`（1 条） | 2h01m | **进入 `ch6` DRA**：动态资源申请概念；DRA 相关配置；DRA 原理分析及实践操作；DRA 的初始化及 `start` 方法；两个回调方法；两个监听器；第六章复习。**进入 `ch7` Web UI（重点）**：Spark Web UI 简单介绍。**动手**：本地开启 `spark.dynamicAllocation.enabled`（配好 ESS），观察 Executor 增减；打开 4040 端口 Web UI 找到 Jobs 与 SQL 入口。产出：DRA 配置实操记录 + Web UI 入口确认。 | ☐ |
| 02/13 | 周六 | `ch7-02 ~ ch7-05`（4 条） | 1h47m | Spark Web UI 的 Jobs 页面剖析；Stages 页面剖析；Skipped Stage 出现的原因深度剖析；Storage 页面讲解。**动手**：跑一个带 cache 的 WordCount，在 Web UI 逐页看 Jobs / Stages / Storage，对照视频理解 skipped stage 的原因。产出：Jobs / Stages / Storage 三页字段笔记 + skipped stage 判定笔记。 | ☐ |
| 02/14 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch5-16 ~ ch5-33`、`ch6-1 ~ ch6-7`、`ch7-01 ~ ch7-05`：闭卷画 Spark 作业执行全流程 + DRA 申请 / 回收流程；对照本地 4040 UI 复述 Jobs / Stages / Storage 三页关键字段。补看本周落下的内容。 | ☐ |

> 本周里程碑：FIFO vs FAIR 对比表；推测执行与重试参数表；黑名单 / 本地化笔记；Spark 作业执行全流程总图 + `ch5` 一页纸；DRA 配置实操记录；Web UI 的 Jobs / Stages / Storage 三页字段笔记与 skipped stage 判定。

### 第 10 周（2/15～2/21）：ch7 Web UI 收尾、ch8、美股分析与 ch10 Spark SQL 开篇

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 02/15 | 周一 | `ch7-06 ~ ch7-09`（5 条，含原目录重复编号的两个 `ch7-07`：SQL 页面讲解与第七章复习） | 2h00m | Executor 页面讲解；SQL 页面讲解（第一个 `ch7-07`）；第七章复习（第二个 `ch7-07`，原目录重复编号）；SQL 详情页深度剖析 1、2。**动手**：在 Web UI 定位 Executor 日志页与 SQL 页，跑一条 SQL 对照详情页指标。产出：SQL 页面与详情页能回答的问题清单 + Executor 页排查要点。 | ☐ |
| 02/16 | 周二 | `ch7-10 ~ ch7-12`（3 条） + `ch8-01`（1 条） | 1h44m | Job 详情页解析；Stage 详情页深度解析；通过 Spark Web UI 剖析任务报错的原因；**进入 `ch8` 补充知识点**：如何深入理解 Spark 是基于内存计算的。**动手**：用课程案例（或人为制造一个失败作业）从 Stage / Executor 页定位报错。产出：Web UI 排错清单（先看哪页 → 看什么字段 → 得什么结论）。 | ☐ |
| 02/17 | 周三 | `ch8-02 ~ ch8-07`（6 条） | 2h02m | `SparkContext`（Driver）常见的功能汇总；Spark 为什么比 MapReduce 快总结；pySpark 的理论分析；pySpark 开发入门两种方式；pySpark 开发实操浅析；第八章小结。**动手**：有 Python 环境就用 `bin/pyspark` 或 `spark-submit` 跑一个 Python 版 WordCount；没有则记录环境搭建步骤。产出：Spark 比 MR 快的 5 点总结 + pySpark 启动方式笔记。 | ☐ |
| 02/18 | 周四 | `ch9-01 ~ ch9-02`（2 条） | 2h00m | **阶段小项目 1：美股分析（2 条，2h）**：边看边做，用 Spark 读取美股数据，完成清洗、聚合统计（按行业 / 公司 / 时间维度）与结果输出。产出：可运行的美股分析工程 + 分析结论（涨跌 / 成交量 Top N）+ Web UI 运行记录或截图。 | ☐ |
| 02/19 | 周五 | `ch10-01 ~ ch10-07`（7 条） | 1h59m | **进入 `ch10` Spark SQL（83 条，28h14m）**：入门学习策略；Spark SQL 历史；Spark SQL 特点；SparkSQL Cli 工具；DataFrame 和 Dataset 剖析；Row 的理解；StructType 及 StructField 的理解。**动手**：用 `spark-shell` / `spark-sql` 创建 DataFrame，打印 `schema`、`show` 数据。产出：SparkSQL 入门地图 + Row / StructType 笔记。 | ☐ |
| 02/20 | 周六 | `ch10-08 ~ ch10-14`（7 条） | 1h57m | SparkSQL Encoders 深入理解；Spark SQL 的数据类型；RDD、DataFrame、Dataset 异同比较；Spark SQL 企业应用；不同方言的参数解决；SparkSQL 和 HiveSQL 常见语法差异；SparkSession 详解及创建。**动手**：在 IDEA 写 `SparkSession.builder()` 程序，对比 `enableHiveSupport()` 开 / 关差异。产出：RDD / DF / DS 对比表 + SparkSession 配置清单。 | ☐ |
| 02/21 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch7-06 ~ ch7-12`、`ch8-01 ~ ch8-07`、`ch9-01 ~ ch9-02`、`ch10-01 ~ ch10-14`：打开本地 UI 按“排错清单”走一遍（SQL 页 → 详情页 → Executor 日志）；复述 pySpark 两种启动方式与 RDD / DF / DS 差异。补看本周落下的内容。 | ☐ |

> 本周里程碑：Web UI 排错清单（SQL / Job / Stage 详情 → Executor 日志）；Spark 比 MR 快的 5 点总结 + pySpark 启动方式笔记；**美股分析小项目实操记录**；SparkSQL 入门地图 + RDD / DF / DS 对比表。

### 第 11 周（2/22～2/28）：ch10 Spark SQL 函数、开窗、Join 与数据源起步

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 02/22 | 周一 | `ch10-15 ~ ch10-20`（6 条） | 2h11m | DataFrame 与 Dataset 的创建；SparkSQL vs SparkSQL DSL 深度剖析；与 RDD 类似的 Transformation 算子；持久化相关的操作；`select` 相关函数；`where` 相关函数。**动手**：同一查询分别用 SQL 字符串和 DSL 写，对比 `explain` 输出。产出：SQL vs DSL 对照笔记 + explain 执行计划解读。 | ☐ |
| 02/23 | 周二 | `ch10-21 ~ ch10-26`（6 条） | 2h11m | `groupBy` 相关函数；`orderBy` 相关函数；集合相关操作；缺失值处理；`when` 相关函数；SparkSQL 中 NULL 使用全解。**动手**：构造含 null、重复、数组 / Map 列的样例数据，练 groupBy / orderBy / 集合函数 / `when` / `na.fill`。产出：空值处理与条件表达式速查表。 | ☐ |
| 02/24 | 周三 | `ch10-27 ~ ch10-31`（5 条） | 1h52m | SparkSQL 中 Action 操作；内置基础函数案例实战；开窗函数使用讲解；排序函数深度剖析；分析函数深度剖析。**动手**：用 `Window.partitionBy(...).orderBy(...)` 跑 row_number / rank / dense_rank / lag / lead / sum over。产出：开窗函数三类（排序、分析、聚合）速查 + 1 个实战 SQL。 | ☐ |
| 02/25 | 周四 | `ch10-32 ~ ch10-37`（6 条） | 2h11m | 聚合函数深度剖析；开窗函数中对空值的处理；开窗函数中的排序问题；`from` 中指定 TVF 详解；`SELECT` 爆炸函数中指定 TVF；`LATERAL VIEW` 子句中指定的 TVF。**动手**：练 `explode` / `posexplode` / `inline` / `LATERAL VIEW`，以及 `sum over` 在 null 和 `rows` vs `range` 下的差异。产出：TVF / 爆炸函数用法表 + 开窗空值坑点笔记。 | ☐ |
| 02/26 | 周五 | `ch10-38 ~ ch10-43`（6 条） | 2h12m | UDF 自定义函数实战；UDAF 自定义聚合函数实战；SparkSQL 中 join 的类型深度剖析；Broadcast Hash Join；Shuffle Hash Join；Sort Merge Join。**动手**：注册一个 UDF 与一个 UDAF（或 `Aggregator`）并跑通。产出：自定义函数代码 + 三种 join 实现对比表（触发条件、Shuffle、内存）。 | ☐ |
| 02/27 | 周六 | `ch10-44 ~ ch10-49`（6 条） | 2h11m | Cartesian Product Join 和 Broadcast Nested Loop Join；SparkSQL 是如何选择 JOIN 策略的；`sql` 算子和 `table` 算子；有管理表和无管理表；视图的概念及创建；SparkSQL 中的缓存。**动手**：用 `broadcast` hint 对比 `explain(true)` 物理计划变化；建 managed 表与 external 表，删除后对比数据是否保留。产出：Join 策略选择流程图 + 表 / 视图概念对比表。 | ☐ |
| 02/28 | 周日 | 复盘 / 缓冲（约 1h） | 约 1h | 复盘 `ch10-15 ~ ch10-49`：闭卷写 RDD / DF / DS 互转方式、开窗函数三类模板、三种 Join 触发条件；在 `spark-shell` 重跑一个综合 SQL（window + join + 空值处理）。补看本周落下的内容。 | ☐ |

> 本周里程碑：SQL vs DSL 对照 + explain 解读；空值处理与条件表达式速查；开窗函数三类模板；UDF / UDAF 代码 + 三种 Join 实现对比表与策略选择流程图；`ch10` 前半综合 SQL 自测。

### 第 12 周（3/1～3/7）：ch10 数据源 / Catalyst / AQE / DPP、ch11 小数仓与最终验收

| 日期 | 星期 | 学习内容 | 用时 | 当日重点 / 产出 | 打卡 |
| --- | --- | --- | ---: | --- | --- |
| 03/01 | 周一 | `ch10-50 ~ ch10-55`（6 条） | 2h09m | SparkSQL 元数据管理及 database / table API；函数和列相关的 catalog API；数据源之通用 `load` 和 `save` 操作；txt 格式详解；csv 格式详解；json 格式处理详解。**动手**：用 `spark.read` / `df.write` 读写 csv（header / inferSchema / mode）与 json（含嵌套结构）。产出：数据源读写参数表（txt / csv / json）。 | ☐ |
| 03/02 | 周二 | `ch10-56 ~ ch10-61`（6 条） | 2h07m | json 格式处理坑位补充；parquet 格式详细剖析；ORC 格式详解；Hive 诞生的原因；Hive on Spark 的从生到死；Hive 数据源读取和写入。**动手**：写 parquet 并读回，对比压缩编码；有 Hive 环境则配置 `hive-site.xml` 读写 Hive 表，没有则记录步骤。产出：文件格式对比表（parquet vs ORC vs csv / json）+ Hive on Spark 配置笔记。 | ☐ |
| 03/03 | 周三 | `ch10-62 ~ ch10-67`（6 条） | 2h03m | `saveAsTable` 和 `insertInto` 的区别；Hive 动态分区；Spark 和 Hive 关于 parquet 格式的一个小问题；JDBC 的读取与写入及常见配置选项；Spark JDBC 案例之同步 MySQL 数据到 Hive；Catalyst 概念引入。**动手**：用 JDBC 读写一个数据库（MySQL / SQLite 均可），再做一次 MySQL → Hive / parquet 同步。产出：同步脚本 + saveAsTable vs insertInto 差异表 + Catalyst 为什么需要。 | ☐ |
| 03/04 | 周四 | `ch10-68 ~ ch10-73`（6 条） | 1h55m | Catalyst 解析过程深度剖析；一条 SQL 的旅行：入门介绍、SQL 字符串解析、Analysis 关联元数据、逻辑执行计划优化、物理执行计划生成。**动手**：在 `spark-shell` 用 `df.queryExecution.analyzed / optimizedPlan / executedPlan` 打印一条 SQL 各阶段计划。产出：一条 SQL 的旅行流程图（Parser → Analyzer → Optimizer → Planner）+ 实跑计划文本。 | ☐ |
| 03/05 | 周五 | `ch10-74 ~ ch10-79`（6 条） | 2h03m | 一条 SQL 的旅行之变成了 RDD；AQE 概念深度剖析；Non-AQE 过程详细剖析；AQE 执行演示；AQE 相关源码剖析；动态合并 shuffle 分区（CoalesceShufflePartitions 规则）。**动手**：对比 `spark.sql.adaptive.enabled=true / false` 下同一 SQL 的物理计划与 Stage 数。产出：AQE 流程图（合并分区、倾斜优化、Join 转换的位置）+ 开关对比记录。 | ☐ |
| 03/06 | 周六 | `ch10-80 ~ ch10-83`（4 条） + `ch11-01 ~ ch11-02`（2 条） | 2h11m | 动态优化倾斜（OptimizeSkewedJoin 规则）；动态 Join 类型转换；SparkSQL 新特性之 DPP 原理及源码全解；第十章复习；**`ch11` 阶段小项目 2：新能源小数仓**：概述与实操。**动手**：边看边做新能源小数仓（建表 → 清洗 → 聚合 → 指标输出），并跑一个 DPP 案例看 `explain` 变化。产出：新能源小数仓项目代码与指标结果 + 可复现运行说明。 | ☐ |
| 03/07 | 周日 | `Spark新课程全文总结`（1 条） | 0h15m | `Spark新课程全文总结`（全文总结视频）；总复习与最终自测：闭卷讲一遍 Spark 主线（RDD → DAG / Stage → Shuffle → 调度 → 内存管理 → SQL / Catalyst / AQE），完成第七节验收清单，模拟面试 10 问。产出：全课程思维导图 + 验收清单全部打勾。 | ☐ |

> 本周里程碑：数据源读写参数表（txt / csv / json / parquet / ORC / Hive / JDBC）；一条 SQL 的旅行流程图 + 实跑计划；AQE 开关对比 + DPP 要点卡；**新能源小数仓实操记录**；全文总结 + 最终验收清单全部通过。

> **合计核对**：68 个学习日（67 个内容学习日计划 131h56m + 收尾日 3/7 约 0h15m）计划用时 **132h11m**；11 个周日复盘各约 1h；1/1 元旦休息；总投入约 **143h**，覆盖全部 340 个条目。

---

## 六、进度红线与补课规则

1. **每周日检查**本周范围是否完成。落后不超过 1 天：用周日复盘日补齐；落后 2 天以上：先按下面的优先级压缩，再决定是否顺延。
2. **可以压缩**（从高到低）：
   - 源码细节只跟画主流程，不逐行暂停研究（ch2 的 `LinuxContainerExecutor` / 启动脚本细节、ch3 部分方法、ch5、ch10 的 AQE 源码）；
   - 选做 / 环境依赖强的实操：pySpark 实跑、Hive / JDBC 实跑（没有环境就整理步骤和原理）；
   - 各章的“复习 / 小结”类视频可只做闭卷自测、不看视频；
   - ch1 全部可倍速过（唯一非重点）；旧 API 或非核心算子的重复演示。
3. **不能压缩**：本地环境与 IDEA 工程跑通、`spark-submit` 的 client / cluster 两种模式与 SparkSubmit → AM → Container 提交主线；ch3 内存划分与 MemoryStore / BlockManager 读写主线；ch4 常用算子练习与手搓 WordCount；Shuffle 写入 / 读取主线；DAG / 宽窄依赖 / Stage 划分；Spark 作业执行全流程与 DRA；ch7 Web UI 逐页对照与排错清单；Spark SQL 基础用法、开窗函数与 Join 策略；Catalyst / AQE / DPP 主线；两个小项目至少各做一次实操或等价练习。
4. **与 Flink 重叠期**（12/18～1/24）：工作日两门课合计约 4h、周六约 8.5～9h。如果某天明显吃力，先保 Flink（1/24 硬截止），Spark 当天只完成视频 + 3 条要点，实操放到最近周日；**连续欠账不要超过 2 天**。
5. **长期吃紧时的弹性方案**：1/25 起 Flink 已结束，Spark 恢复每天 2h 全部投入；若仍完不成，可把结束日期顺延到 **3/14**，把每周日的复盘日改为“半日学习”（约 3～4h），优先保住 ch2 提交主线与 ch4 算子 / Shuffle / DAG、ch5 作业全流程、ch7 Web UI、ch10 SQL 与两个小项目，ch10 的内置函数重复演示和部分 AQE 源码段可改为只看结论。
6. **元旦 1/1**：全天休息，不安排观看、编码、补课，也不打卡；1/2 按计划恢复。
7. **打卡与复习**：当天看完视频 + 完成产出即打勾；连续 3 天未打勾必须启动补课。新知识当天、第 3 天、第 7 天各回顾一次；ch2、ch3、ch4、ch5、ch7、ch10 结束时各做一次集中复盘。
8. **缓冲**：本版不设轻量日，每日计划在 1h44m～2h12m 之间（见“用时”列）；若某天状态差，当天只保证“视频 + 3 条要点”，动手练习挪到最近的周日复盘日补齐。不要把周日复盘当成赶进度的常规时间。

---

## 七、最终验收清单（2027-03-07）

- [ ] 全部 340 个视频条目（ch1～ch11 + `Spark新课程全文总结.vep`）看完并打卡。
- [ ] **部署与提交（ch2）**：能说清 Spark 层次结构与集群角色、RPC；能在本地部署并跑通 `spark-shell`；能独立用 IDEA 写程序、打 jar、`spark-submit` 提交（圆周率 / WordCount）；能对比 client 与 cluster 两种模式，并画出 SparkSubmit → ApplicationMaster → Container → Executor 的提交链路；能解释 Container 与 Executor 的内存关系、资源本地化目录。
- [ ] **内存管理（重点①）**：能画出静态 / 统一内存管理划分，解释 Execution / Storage 动态占用规则；能独立算出 5GB 内存划分；能讲清 BlockManager、MemoryStore、DiskStore、Block 读写 / 淘汰落盘流程；能说出 JavaSerializer / KryoSerializer 与压缩的选择依据。
- [ ] **算子（重点②）**：熟练使用常用算子（map / mapPartitions / flatMap / filter / coalesce / repartition / join / cogroup / reduceByKey / aggregateByKey / combineByKey 等），能不依赖视频手写 WordCount；能区分 Transformation / Action 与宽窄依赖，手推 Stage 划分并用 `toDebugString` 验证。
- [ ] 能画 Hash / Bypass / Sort Shuffle 的写入与读取流程，解释 MapOutputTracker、ESS、push-based shuffle；能比较 HashPartitioner / RangePartitioner / 自定义分区器。
- [ ] 能说清 cache / persist / checkpoint 区别、广播变量与累加器原理，并写过广播变量 map-side join 和自定义累加器。
- [ ] 能复述 Spark 作业执行全流程（DAGScheduler → TaskScheduler → SchedulerBackend → Executor）与 DRA 动态资源申请。
- [ ] **Web UI（重点③）**：能用 Jobs / Stages / Storage / Executor / SQL / Job 详情 / Stage 详情页面定位问题，能背出“哪类报错看哪一页”的排查流程。
- [ ] 能写 Spark SQL / DSL：DataFrame / Dataset 创建、内置函数、开窗函数、UDF / UDAF、TVF、Join 策略、各数据源与 Hive 表读写。
- [ ] 能讲清一条 SQL 的旅行：Catalyst 解析优化、逻辑计划到物理计划、AQE 与 DPP。
- [ ] 完成美股分析、新能源小数仓两个小项目的实操（或等价练习并留下记录）。
- [ ] 整理出 Spark × Flink 对照表，并完成一次模拟面试自测（10 问）。
