# Spark 每日学习计划（2026-12-21 至 2027-04-04，分阶段推进）

> 第四版（2026-12-21 用户确认）：Spark 已有工作使用经验，前五周 Flink 优先，Spark 在公司制度允许且不影响工作时按每日约 1 小时学习；1/25 起恢复每日约 2 小时主线。保留原第三版 340 个视频条目、全部重要章节、原课型预算、详细实操与最终验收要求。未发现实际学习记录和已打卡项目，按从第一章重新排期；如与真实进度不符，以实际记录为准。本计划日期为目标而非个人能力或实际完成记录。

## 一、双阶段时间分配

| 阶段 | 日期 | 频率及预算 | 目标 |
| --- | --- | --- | --- |
| 一：Flink 优先、Spark 伴随深化 | 2026-12-21～2027-01-24 | 24 个工作日，每日约 1h；1/1 休息，周末不安排 Spark 必修内容；内容预算 23h12m | ch1 快速复习，ch2 完整学习，ch3 内存管理开篇至 `ch3-7` |
| 二：Spark 主线 | 2027-01-25～2027-03-29 | 55 个内容日（周一到周六约 2h）；内容预算 108h44m，周日 1h 复盘 | 完成剩余内容、练习、两个小项目 |
| 收尾 | 2027-03-30～2027-04-04 | 3/30～4/3 按需缓冲；4/4 全文总结 15m + 约 1h 独立自测 | 核查实际完成、薄弱点与下一步 |

- 预计课程实操总用时 **132h11m**（原第三版已经计入视频观看、记笔记、源码跟读与课程内实操），阶段二 9 次周日复盘约 9h，收尾独立自测另约 1h；按需缓冲不计入刚性预算。
- 工作有空才看 Spark；工作忙、公司环境不允许实践或当天 Flink 疲劳时，Spark 每日任务顺延至下一个可用 Spark 学习日，绝不从 1/24 前的 Flink 晚间/周末必修时间补偿。优先记录观看/理解，未做实践明确待补，下一阶段优先补关键实操。不能带出内部配置、源码、数据或其他受限内容，请使用独立环境与允许的公开资料。
- 1/25 起 Spark 为主线；Flink 课后综合实践按实际余力确定，不把两个强化课表再次硬叠加。4/4 为基于前五周正常推进的目标，若工作空闲时间不足，以实测完成进度重新滚动安排，不硬压重点。元旦两门课全天休息。
- 单条视频实际时长和课程独立目录文件本项目中未找到；沿用原第三版截图章节总时长与估计课型系数，前 24 天将原前 12 个学习单元按视频范围拆成约 1h，并保持这些单元总预算不变；不是逐条实测的精确时长。

## 二、课程重要性与时间预算

| 优先级 | 章节 | 执行规则 |
| --- | --- | --- |
| ★ 快速过 | ch1 入门导学（19 条） | 唯一非重点，1.25～1.5 倍速，保留结论卡与对比表 |
| ★★★ 重点 | ch3 内存管理、ch4 RDD/算子/Shuffle、ch7 Web UI | 原预算不压缩；独立计算、编码、源码流程、Web UI 排障实践 |
| ★★ 重要 | ch2 结构与部署、ch5 调度、ch6 DRA、ch8、ch9 项目、ch10 SQL、ch11 项目 | 均按原重要章节投入；部署/提交、源码、SQL/Catalyst/AQE/DPP、项目均需完整学习 |

### 各章时间预算（沿用原第三版）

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
| ch9 美股分析项目 | 0h50m | 2 | 2.40 | 2h00m | 实操小项目：边看边做（独立安排一个完整学习日） |
| ch10 Spark SQL | 19h00m | 83 | 1.49 | 28h14m | 重要：SQL / DSL 边看边敲（1.55）；Catalyst / AQE / DPP 跟画流程（1.40）；入门段 1.35；复习类 1.20 |
| ch11 新能源小数仓 | 0h25m | 2 | 2.35 | 0h59m | 实操小项目：概述 1.50、实操 3.20 |
| 全文总结 | 约 0h15m | 1 | 1.00 | 0h15m | 收尾日 4/4 观看 |
| **合计** | **90h20m** | **340** | **1.46** | **132h11m** | 章节 90h05m + 全文总结 0h15m；重点 ch3 + ch4 + ch7 合计 62h27m，约占总用时 47% |

### 课型怎么处理（系数与每日动作）

| 课型 | 计划系数 | 覆盖内容 | 当天怎么做 |
| --- | ---: | --- | --- |
| 快速过（仅 ch1） | 0.70 | ch1 全部 19 条 | 1.25～1.5x 看，不逐行暂停；只留结论卡和对比表，不跟敲 |
| 边看边做（部署与操作） | 1.40～1.60 | ch2 的基础部署、SparkConf / SparkContext / SparkEnv / SparkSession、spark-submit 参数与圆周率案例、IDEA 工程与打 jar、spark-shell / spark-submit 运行任务 | 1x 看，**边看边在自己的环境跟着做一遍**（命令、参数、打包、提交），不额外扩展新代码；做完在命令模板上补注释 |
| 概念 + 源码跟画 | 1.20～1.55 | ch2 的层次结构 / RPC / AM / cluster 提交 / SparkSubmit / Container、ch3 核心流程、ch4 Shuffle / DAG / 持久化 / 特殊变量、ch5、ch6、ch7 页面讲解、ch8 概念、ch10 Catalyst / AQE / DPP | 1x 看；只跟主调用链，暂停画流程 / 时序；每段留 1 张图或 3 条结论；各章“复习 / 引入”类视频 1.20 左右，配闭卷自测 |
| 边看边敲（算子 / SQL） | 1.55～1.75 | ch4 常用算子（1.65）、手搓 WordCount（1.75）、自定义分区器（1.60）、累加器实战（1.55）、ch8 pySpark（1.65）、ch10 SQL / DSL（1.55） | **先看一小段 → 暂停 → 自己敲 / 操作一遍并跑通 → 再看下一个**；系数已含暂停、敲代码、排错时间，所以当天条数明显少于纯概念日 |
| 小项目实操 | 2.35～3.20 | ch9 美股分析（2.40，2 条 = 2h 一天）、ch11 新能源小数仓（概述 1.50 + 实操 3.20） | 边看边做：数据准备 → 写代码 → 跑结果 → 记录指标口径与结论；环境不齐就用等价数据或整理完整步骤 |
| 复习 / 总结 | 1.00～1.20 | 各章复习 / 小结 / 总结视频、`Spark新课程全文总结` | 1.25～1.5x 看，配合闭卷自测；全文总结放在 4/4 收尾日 |

> 说明：系数是把“观看倍速 + 暂停记笔记 + 实操时暂停跟敲”合并后的折算值，用来排每天约 2h 的预算，不需要在打卡时精确计时；如果某天某段明显比预估快或慢，以当天的“当日重点 / 产出”是否完成为准。


## 三、按周目标与学习内容（每日任务见下一节）

| 周次 | 日期 | 主要范围 | 课程预算（不含可选补漏） |
| --- | --- | --- | ---: |
| 第 1 周 | 2026-12-21～2026-12-27 | `ch1-0 ~ ch1-7`（8 条） → `ch2-4 ~ ch2-5`（2 条） | 4h49m |
| 第 2 周 | 2026-12-28～2027-01-03 | `ch2-6 ~ ch2-7`（2 条） → `ch2-12 ~ ch2-13`（2 条） | 3h51m |
| 第 3 周 | 2027-01-04～2027-01-10 | `ch2-14 ~ ch2-15`（2 条） → `ch2-21 ~ ch2-22`（2 条） | 4h48m |
| 第 4 周 | 2027-01-11～2027-01-17 | `ch2-23 ~ ch2-24`（2 条） → `ch2-30 ~ ch2-31`（2 条） | 4h46m |
| 第 5 周 | 2027-01-18～2027-01-24 | `ch2-32 ~ ch2-33`（2 条） → `ch3-6 ~ ch3-7`（2 条） | 4h58m |
| 第 6 周 | 2027-01-25～2027-01-31 | `ch3-8 ~ ch3-12`（5 条） → `ch4-1 ~ ch4-5`（5 条） | 11h56m |
| 第 7 周 | 2027-02-01～2027-02-07 | `ch4-6 ~ ch4-10`（5 条） → `ch4-27 ~ ch4-30`（4 条） | 11h25m |
| 第 8 周 | 2027-02-08～2027-02-14 | `ch4-31 ~ ch4-34`（4 条） → `ch4-52 ~ ch4-55`（4 条） | 11h13m |
| 第 9 周 | 2027-02-15～2027-02-21 | `ch4-56 ~ ch4-60`（5 条） → `ch4-81 ~ ch4-85`（5 条） | 11h50m |
| 第 10 周 | 2027-02-22～2027-02-28 | `ch4-86 ~ ch4-90`（5 条） → `ch5-07 ~ ch5-10`（4 条） | 11h52m |
| 第 11 周 | 2027-03-01～2027-03-07 | `ch5-11 ~ ch5-15`（5 条） → `ch6-1 ~ ch6-7`（7 条） + `ch7-01`（1 条） | 11h43m |
| 第 12 周 | 2027-03-08～2027-03-14 | `ch7-02 ~ ch7-05`（4 条） → `ch10-01 ~ ch10-07`（7 条） | 11h32m |
| 第 13 周 | 2027-03-15～2027-03-21 | `ch10-08 ~ ch10-14`（7 条） → `ch10-38 ~ ch10-43`（6 条） | 12h34m |
| 第 14 周 | 2027-03-22～2027-03-28 | `ch10-44 ~ ch10-49`（6 条） → `ch10-74 ~ ch10-79`（6 条） | 12h28m |
| 第 15 周 | 2027-03-29～2027-04-04 | `ch10-80 ~ ch10-83`（4 条） + `ch11-01 ~ ch11-02`（2 条） → `Spark新课程全文总结`（1 条）+ 总复习 | 2h26m |


## 四、每日详细计划

> 打卡栏仅按实际完成填写。复盘日不排必须新课；视频和关键实操未完成按证据记录，不将预定日期当成完成。早期用时为拆分估算；原课程动作按需使用个人独立环境，未做的实践在阶段二缓冲日补足。


### 第 1 周（2026-12-21～2026-12-27）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2026-12-21 | 周一 | 快速过 ★ | `ch1-0 ~ ch1-7`（8 条） | 57m | 快速过：学习心得、版本选择、相关面试题及流批概念；输出版本组合结论卡。 | ☐ |
| 2026-12-22 | 周二 | 快速过 ★ | `ch1-8 ~ ch1-14`（7 条） | 58m | 快速过：计算引擎、MPP/数据架构、集群与分布式及三种架构；输出架构对比表。 | ☐ |
| 2026-12-23 | 周三 | 重要 ★★ | `ch1-15 ~ ch1-18`（4 条）+ `ch2-1`（1 条） | 58m | ch1 收尾：Spark 定位、发展与生态；进入 ch2 层次结构，画层次结构图。 | ☐ |
| 2026-12-24 | 周四 | 重要 ★★ | `ch2-2 ~ ch2-3`（2 条） | 59m | 集群角色、RPC。核对本地版本，跑通 spark-shell（环境允许时）；记录角色职责表与环境验证。 | ☐ |
| 2026-12-25 | 周五 | 重要 ★★ | `ch2-4 ~ ch2-5`（2 条） | 57m | ApplicationMaster 角色与 Spark 基础部署；核对本地部署步骤和配置。 | ☐ |
| 2026-12-26 | 周六 | — | 不安排 Spark 必修课 | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |
| 2026-12-27 | 周日 | — | 可选复盘（不排必修） | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |

### 第 2 周（2026-12-28～2027-01-03）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2026-12-28 | 周一 | 重要 ★★ | `ch2-6 ~ ch2-7`（2 条） | 58m | SparkConf、SparkContext；改配置观察初始化日志，输出常用配置速查与初始化流程。 | ☐ |
| 2026-12-29 | 周二 | 重要 ★★ | `ch2-8 ~ ch2-9`（2 条） | 59m | SparkEnv、SparkSession；整理核心类职责和关系。 | ☐ |
| 2026-12-30 | 周三 | 重要 ★★ | `ch2-10 ~ ch2-11`（2 条） | 1h00m | spark-submit 常见参数与 Pi 案例；本地提交并改变 master、executor-memory、executor-cores 观察实际日志，记录参数及运行结果。 | ☐ |
| 2026-12-31 | 周四 | 重要 ★★ | `ch2-12 ~ ch2-13`（2 条） | 54m | IDEA开发环境、初次开发与打 jar；搭建 WordCount/Pi 工程，记录 mvn package 步骤。 | ☐ |
| 2027-01-01 | 周五 | — | **元旦全天休息** | — | 两门都不看课程、不实操、不补课、不打卡。 | — |
| 2027-01-02 | 周六 | — | 不安排 Spark 必修课 | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |
| 2027-01-03 | 周日 | — | 可选复盘（不排必修） | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |

### 第 3 周（2027-01-04～2027-01-10）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-01-04 | 周一 | 重要 ★★ | `ch2-14 ~ ch2-15`（2 条） | 55m | spark-submit/spark-shell、YARN client 模式；独立打包提交 local[*]，有 YARN 再跑 client；输出命令模板和 client 流程图。 | ☐ |
| 2027-01-05 | 周二 | 重要 ★★ | `ch2-16 ~ ch2-17`（2 条） | 1h03m | YARN cluster 与 client/cluster 区别；画模式对比及 Driver/AM 位置。 | ☐ |
| 2027-01-06 | 周三 | 重要 ★★ | `ch2-18 ~ ch2-19`（2 条） | 1h03m | bash/source/exec、spark-class 脚本；对照 spark-submit/spark-class 源码标出关键行，输出启动链路笔记。 | ☐ |
| 2027-01-07 | 周四 | 重要 ★★ | `ch2-20`（1 条） | 53m | client 模式 Driver 与 SparkSubmit 的关系；按源码理清进程与调用入口。 | ☐ |
| 2027-01-08 | 周五 | 重要 ★★ | `ch2-21 ~ ch2-22`（2 条） | 54m | runMain、client Driver：IDEA 断点或源码跟读 runMain→run→submit 与参数解析；形成脚本→解析→反射调用 main 主线图。 | ☐ |
| 2027-01-09 | 周六 | — | 不安排 Spark 必修课 | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |
| 2027-01-10 | 周日 | — | 可选复盘（不排必修） | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |

### 第 4 周（2027-01-11～2027-01-17）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-01-11 | 周一 | 重要 ★★ | `ch2-23 ~ ch2-24`（2 条） | 54m | cluster submitApplication、createContainerLaunchContext；跟读 AM 启动命令与 classpath 拼接。 | ☐ |
| 2027-01-12 | 周二 | 重要 ★★ | `ch2-25`（1 条） | 54m | ApplicationMaster 剖析；对照 ApplicationMaster、ExecutorLauncher/YarnAllocator，画 Driver→AM→Container→Executor 提交时序图。 | ☐ |
| 2027-01-13 | 周三 | 重要 ★★ | `ch2-26 ~ ch2-27`（2 条） | 1h01m | client 后续流程、Container 本质；用自己的话解释 Container 与启动流程。 | ☐ |
| 2027-01-14 | 周四 | 重要 ★★ | `ch2-28 ~ ch2-29`（2 条） | 1h01m | 源码分析技巧、Container 三个启动脚本；跟读 launch_container.sh/executor.sh 如何启动 CoarseGrainedExecutorBackend，整理三脚本笔记。 | ☐ |
| 2027-01-15 | 周五 | 重要 ★★ | `ch2-30 ~ ch2-31`（2 条） | 56m | SparkSubmit 源码结论与 LinuxContainerExecutor；闭卷自测提交链路，区分核心流程与细节。 | ☐ |
| 2027-01-16 | 周六 | — | 不安排 Spark 必修课 | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |
| 2027-01-17 | 周日 | — | 可选复盘（不排必修） | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |

### 第 5 周（2027-01-18～2027-01-24）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-01-18 | 周一 | 重要 ★★ | `ch2-32 ~ ch2-33`（2 条） | 56m | Container/Executor 内存关系、资源本地化；有环境提交或对照课程日志核查 __spark_conf__、__spark_libs__、__spark_hadoop_conf__，记录关系图和目录清单。 | ☐ |
| 2027-01-19 | 周二 | 重要 ★★ | `ch2-34 ~ ch2-36`（3 条） | 1h01m | 资源本地化演示、源码与日常问题、章复习；独立整理部署→提交→AM/Container 总结。 | ☐ |
| 2027-01-20 | 周三 | 重点 ★★★ | `ch3-1 ~ ch3-2`（2 条） | 1h02m | 重点 ch3 开篇：内存管理概念、静态堆内划分；用课程口径计算一次静态内存，保留公式。 | ☐ |
| 2027-01-21 | 周四 | 重点 ★★★ | `ch3-3 ~ ch3-5`（3 条） | 59m | 静态堆外、统一堆内/堆外内存划分；画 Execution/Storage 初始区域。 | ☐ |
| 2027-01-22 | 周五 | 重点 ★★★ | `ch3-6 ~ ch3-7`（2 条） | 1h00m | 动态占用规则；独立按课程公式算 5GB 内存划分，记录保留内存、统一池、借还规则与计算表。 | ☐ |
| 2027-01-23 | 周六 | — | 不安排 Spark 必修课 | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |
| 2027-01-24 | 周日 | — | 可选复盘（不排必修） | — | 以 Flink 为主，只有实际有余力才补漏或复盘，绝不占用 Flink 计划。 | — |

### 第 6 周（2027-01-25～2027-01-31）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-01-25 | 周一 | 重点 ★★★ | `ch3-8 ~ ch3-12`（5 条） | 2h03m | Spark memory 包里其他核心类讲解；BlockManager 的定义与理解；存储体系架构组成剖析；数据块 Block 详解；MemoryStore 概述剖析。**动手**：在 IDEA 打开 Spark 源码定位 `MemoryManager`、`BlockManager`、`MemoryStore`、`BlockId`、`StorageLevel`，画类关系图。产出：存储模块类关系图。 | ☐ |
| 2027-01-26 | 周二 | 重点 ★★★ | `ch3-13 ~ ch3-15-2`（4 条） | 1h48m | ValuesHolder 的深度解读；`MemoryStore.putBytes` 方法讲解；`putIterator` 源码深入解析（`ch3-15-1`）；补充：Either 和 Option 使用方法剖析（`ch3-15-2`）。**动手**：逐行跟 `putBytes` / `putIterator`，标出序列化、`MemoryEntry`、`memorySize` 的赋值点。产出：putIterator 流程图 + Either / Option 速查。 | ☐ |
| 2027-01-27 | 周三 | 重点 ★★★ | `ch3-16 ~ ch3-20`（5 条） | 2h01m | 以 RDD 的缓存为例看 `putIterator` 的流程；`putIteratorAsValues` 方法；`putIteratorAsBytes` 方法；对 Block 读写时锁相关的问题剖析；MemoryStore 读取数据。**动手**：本地跑一个 `persist(MEMORY_ONLY)` 的 RDD 缓存案例，同时在源码里跟读 MemoryStore 写入与读取路径。产出：RDD 缓存落内存全链路笔记 + 锁机制要点（BlockInfo 锁 vs 全局锁）。 | ☐ |
| 2027-01-28 | 周四 | 重点 ★★★ | `ch3-21 ~ ch3-25`（5 条） | 2h01m | MemoryStore 删除数据及复盘；DiskStore 基本阐述及常见操作；Block 淘汰和落盘；存储级别 StorageLevel 剖析；BlockManager 存储 Block 终极汇总。**动手**：跑一次 `MEMORY_AND_DISK` 缓存并查看 `diskStore` 目录；在 `StorageLevel` 源码逐一核对各字段。产出：StorageLevel 预设组合表（`_useDisk` / `_useMemory` / `_useOffHeap` / `_deserialized` / `_replication`）+ StorageLevel 选择建议。 | ☐ |
| 2027-01-29 | 周五 | 重点 ★★★ | `ch3-26 ~ ch3-31`（6 条） | 2h02m | BlockManager 总结陈词；序列化概念讲解；Spark 中的序列化详解及 JavaSerializer；KryoSerializer 详解；Spark 中的压缩详解；第三章内容复习。**动手**：注册 Kryo 序列化器（`spark.serializer`），对比 Java 序列化的体积与耗时。产出：`ch3` 一页纸总结（内存划分 → BlockManager / MemoryStore / DiskStore → 序列化 / 压缩）+ Kryo 配置模板。 | ☐ |
| 2027-01-30 | 周六 | 重点 ★★★ | `ch4-1 ~ ch4-5`（5 条） | 2h01m | **`ch4` 开篇（算子与源码，全课最长一章：105 条 / 44h16m）**：RDD 概念的深入剖析；RDD 的核心属性；使用 `parallelize` 或 `makeRDD` 创建 RDD；使用 `textFile` 读取本地或 HDFS 文件；IDEA 上使用 `textFile` 读取项目内文件的三种方式。**动手**：建一个算子练习工程，用 5 种方式创建 RDD 并打印 `getNumPartitions`。产出：创建 RDD 方式速查 + RDD 五大属性图。 | ☐ |
| 2027-01-31 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 7 周（2027-02-01～2027-02-07）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-02-01 | 周一 | 重点 ★★★ | `ch4-6 ~ ch4-10`（5 条） | 2h03m | `textFile` 及 `HadoopRDD` 的源码分析；`textFile` 任务数实践演示；迭代器模型深入讲解；`defaultMinPartitions` 方法剖析；Spark 作业中的相关概念及分区数和并行度的区别。**动手**：对比本地模式与指定 `master` 时 `textFile` 分区数的变化，验证 `defaultParallelism` 规则。产出：分区数计算笔记 + 迭代器模型图 + 分区数与并行度区别。 | ☐ |
| 2027-02-02 | 周二 | 重点 ★★★ | `ch4-11 ~ ch4-14`（4 条） | 1h49m | 两种算子的区别（Transformation / Action）；`map` 算子深入剖析；`mapPartitions` 算子深入讲解；`mapPartitionsWithIndex` 算子讲解。**动手**：对同一数据分别写 `map`、`mapPartitions`、`mapPartitionsWithIndex`，对比执行次数、结果以及 mapPartitions 复用连接的写法。产出：三种 map 系算子对比表。 | ☐ |
| 2027-02-03 | 周三 | 重点 ★★★ | `ch4-15 ~ ch4-18`（4 条） | 1h52m | `flatMap` 算子详解；`mapValues` 和 `flatMapValues` 算子详解；`glom` 算子详解；`filter` 算子详解。**动手**：各写一个最小示例并打印结果，体会 flatMap 的“一变多”、mapValues 只作用于 value。产出：常用转换算子“输入 → 输出”速查卡。 | ☐ |
| 2027-02-04 | 周四 | 重点 ★★★ | `ch4-19 ~ ch4-22`（4 条） | 1h57m | `sample` 算子详解；`distinct` 算子详解；`coalesce` 算子深度拆解；`repartition` 算子深入剖析。**动手**：用 `glom` 打印各分区内容，对比 coalesce（默认不 shuffle）与 repartition（shuffle）对分区数的影响。产出：重分区算子对比表（是否 shuffle、能否增大分区）。 | ☐ |
| 2027-02-05 | 周五 | 重点 ★★★ | `ch4-23 ~ ch4-26`（4 条） | 1h52m | `sortByKey` 和 `sortBy` 算子详解；`intersection` 算子剖析；`join` 算子剖析；`cogroup` 算子剖析。**动手**：写一个小表 join 与 cogroup 示例，打印结果并用 `toDebugString` 看是否产生 Shuffle。产出：join 系算子与 Shuffle 关系表。 | ☐ |
| 2027-02-06 | 周六 | 重点 ★★★ | `ch4-27 ~ ch4-30`（4 条） | 1h52m | `union` 算子剖析；`subtract` 算子剖析；`cartesian` 算子剖析；`zip` 算子剖析。**动手**：各跑通一个示例；注意 `zip` 要求分区数一致、`cartesian` 是笛卡尔积。产出：集合类算子对比表（是否 shuffle、分区数变化）。 | ☐ |
| 2027-02-07 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 8 周（2027-02-08～2027-02-14）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-02-08 | 周一 | 重点 ★★★ | `ch4-31 ~ ch4-34`（4 条） | 1h52m | `zipPartitions` 算子剖析；`partitionBy` 算子剖析；`groupByKey` 和 `groupBy` 算子剖析；`reduceByKey` 算子剖析。**动手**：对比 `groupByKey` 与 `reduceByKey` 的 Shuffle 写入差异（看 `toDebugString` 与 Spark UI 的 Stage）。产出：groupByKey vs reduceByKey 对比（map 端聚合、性能）+ 分区器作用笔记。 | ☐ |
| 2027-02-09 | 周二 | 重点 ★★★ | `ch4-35 ~ ch4-38`（4 条） | 1h51m | `aggregateByKey` 算子剖析；`combineByKey` 算子详解；自定义 Transformation 算子；`collect` 和 `collectAsMap` 算子剖析。**动手**：手写一个自定义变换算子（`new MapPartitionsRDD`）并运行；用 `collectAsMap` 取回小表。产出：aggregateByKey 与 combineByKey 的对应关系图 + 自定义 Transformation 代码。 | ☐ |
| 2027-02-10 | 周三 | 重点 ★★★ | `ch4-39 ~ ch4-42`（4 条） | 1h51m | `foreach` 和 `foreachPartition` 讲解；`count`、`take`、`takeSample`、`takeOrdered`、`top` 算子剖析；`countByKey` 和 `countByValue` 算子剖析；`first`、`reduce`、`aggregate`、`fold` 算子剖析。**动手**：写 `foreachPartition`（批量写 / 连接复用）示例，对比 `reduce`、`aggregate`、`fold` 的初值差异。产出：Action 算子分类速查（取数、计数、聚合、输出）。 | ☐ |
| 2027-02-11 | 周四 | 重点 ★★★ | `ch4-43 ~ ch4-46`（4 条） | 1h49m | `save` 相关算子剖析；自定义 Action 算子；Transformation 和 Action 算子的判别；**手搓 WordCount**（重点实操）。**动手**：手搓 WordCount 至少两版（`groupByKey` 版与 `reduceByKey` 版），并写一个自定义 Action。产出：WordCount 两版代码 + `toDebugString` 对比（Stage 数与 Shuffle）。 | ☐ |
| 2027-02-12 | 周五 | 重点 ★★★ | `ch4-47 ~ ch4-51`（5 条） | 1h58m | （进入 Shuffle 与 DAG）Shuffle 的通识及发展历史；Spark 两种 Hash Shuffle 详细剖析；Spark Sort Shuffle 深度讲解；SortShuffle 优化之 bypass 运行机制；Spark 为什么要放弃 HashShuffle。**动手**：画 HashShuffle（1.0 与 1.1 合并机制）与 SortShuffle 的写盘文件对比图，对照 `spark.shuffle.manager` 参数。产出：Shuffle 演变时间线图 + bypass 触发条件。 | ☐ |
| 2027-02-13 | 周六 | 重点 ★★★ | `ch4-52 ~ ch4-55`（4 条） | 1h52m | Spark Shuffle 流程讲解；Spark 注册 Shuffle 源码分析；bypass write 源码深度剖析；SortShuffle 源码分析之外排算法理论分析。**动手**：在 IDEA 跟读 Shuffle 注册流程与 `bypassMergeThreshold` 判定分支。产出：Shuffle 注册流程图 + 外排算法理论笔记。 | ☐ |
| 2027-02-14 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 9 周（2027-02-15～2027-02-21）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-02-15 | 周一 | 重点 ★★★ | `ch4-56 ~ ch4-60`（5 条） | 1h50m | SortShuffle 外排中两种数据结构分析（PartitionedPairBuffer / PartitionedAppendOnlyMap）；SortShuffle Write 源码分析；UnsafeShuffleWriter 和 SortShuffleWriter 简单比较；Spark Shuffle `getReader` 详细剖析；Shuffle Read（fetch）的几个问题。**动手**：画出 SortShuffle Write“排序缓冲 → 溢写 → 合并 → data / index 文件”流程；定位 `ExternalSorter`、`ShuffleExternalSorter` 源码。产出：Shuffle Write 流程图 + getReader 读取流程要点。 | ☐ |
| 2027-02-16 | 周二 | 重点 ★★★ | `ch4-61 ~ ch4-66`（6 条） | 1h59m | Shuffle 数据的清理原理讲解；Shuffle 数据的复用及容错；MapOutputTracker 概念解析、代码执行流程剖析、架构总结；tungsten-sort Shuffle 简介。**动手**：画 MapOutputTrackerMaster / Worker / WorkerEndpoint 三者取数据流程。产出：MapOutputTracker 架构图 + Shuffle 清理与容错要点。 | ☐ |
| 2027-02-17 | 周三 | 重点 ★★★ | `ch4-67 ~ ch4-71`（5 条） | 2h02m | External Shuffle Service（ESS）讲解分析；push-based shuffle 分析解释；Spark Shuffle 和 MapReduce Shuffle 的区别剖析；Spark 中分区器概念的深入理解；HashPartitioner 深度剖析。**动手**：在 Spark UI 的 Stages 页看 Shuffle Read / Write 指标，对应到源码字段。产出：Spark vs MR Shuffle 对比表 + HashPartitioner 源码笔记。 | ☐ |
| 2027-02-18 | 周四 | 重点 ★★★ | `ch4-72 ~ ch4-76`（5 条） | 2h06m | RangePartitioner 深度剖析；`defaultPartitioner` 方法深度讲解；**自定义分区器开发**（实操）；DAG 概念详细剖析；宽窄依赖概念剖析。**动手**：实现一个自定义 Partitioner（按 key 哈希取模或按范围）并验证分区结果。产出：自定义分区器代码 + DAG / 宽窄依赖概念图。 | ☐ |
| 2027-02-19 | 周五 | 重点 ★★★ | `ch4-77 ~ ch4-80`（4 条） | 1h49m | 依赖的源码深度剖析拆解；宽窄依赖算子判断标准；纯窄依赖算子深度剖析；纯宽依赖算子深度剖析。**动手**：整理“算子 → 依赖类型”判定表，并用 `toDebugString` 验证。产出：宽窄依赖判定表 + Dependency 源码类图（NarrowDependency / ShuffleDependency）。 | ☐ |
| 2027-02-20 | 周六 | 重点 ★★★ | `ch4-81 ~ ch4-85`（5 条） | 2h04m | “墙头草”算子深度剖析；“似马非马”算子深度剖析；并行度推断规则汇总；Stage 划分算法讲解及演示；Stage 内流水线执行模式详细剖析。**动手**：用 `toDebugString` 打印 3 个不同算子的 DAG，对照并行度推断规则解释 Stage 数量。产出：Stage 划分演示笔记（含 1 个反例）。 | ☐ |
| 2027-02-21 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 10 周（2027-02-22～2027-02-28）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-02-22 | 周一 | 重点 ★★★ | `ch4-86 ~ ch4-90`（5 条） | 2h01m | Spark 中宽依赖的深度剖析；Spark DAG 是如何解决 MapReduce 的局限性的；RDD 的 `toDebugString` 工具详细剖析；宽窄依赖的分区容错；RDD 缓存概念详细剖析。**动手**：在本地跑一个多 Stage 作业，逐行读 `toDebugString` 输出。产出：DAG vs MapReduce 对比 + `toDebugString` 读法笔记。 | ☐ |
| 2027-02-23 | 周二 | 重点 ★★★ | `ch4-91 ~ ch4-95`（5 条） | 2h07m | `cache` 和 `persist` 剖析及缓存的回收和替换；缓存的写与读核心流程；`checkpoint` 概念；`checkpoint` 写与读源码深度分析；缓存和检查点区别分析。**动手**：同一份数据分别 `cache()` 与 `checkpoint()`，对比作业前后 Stage、`storageLevel` 与血缘变化。产出：cache / persist / checkpoint 三者对比表。 | ☐ |
| 2027-02-24 | 周三 | 重点 ★★★ | `ch4-96 ~ ch4-100`（5 条） | 1h57m | RDD 的持久化总结及再次回顾 unroll 概念；广播变量概念及特点；广播变量案例分析；广播变量写与读源码；累加器概念及功能。**动手**：跑一个广播变量 map 端 join 小案例，并写一个累加器计数。产出：广播变量 vs 普通变量对比 + 累加器使用注意（transformation 中重复累加的坑）。 | ☐ |
| 2027-02-25 | 周四 | 重点 ★★★ | `ch4-101 ~ ch4-105`（5 条） + `ch5-01`（1 条） | 1h55m | 累加器的实验分析、累加器核心源码分析；自定义累加器开发实战；两种特殊变量总结；第四章复习；**进入 `ch5` 调度模块**：Spark 调度模块简述。**动手**：实现一个自定义 `AccumulatorV2`（如收集异常信息）。产出：`ch4` 一页纸总结（算子 → 依赖 / Stage → Shuffle → 持久化 → 特殊变量）+ 自定义累加器代码。 | ☐ |
| 2027-02-26 | 周五 | 重要 ★★ | `ch5-02 ~ ch5-06`（5 条） | 1h59m | DAGScheduler 的作用；Stage 的分类详细剖析；DAGScheduler 的初始化；从 `runJob` 到 `handleJobSubmitted` 处理流程分析；Stage 划分的理论分析。**动手**：在 IDEA 跟 `DAGScheduler.runJob` → `handleJobSubmitted` → `createResultStage` 主线。产出：DAGScheduler 处理流程图（前半段）。 | ☐ |
| 2027-02-27 | 周六 | 重要 ★★ | `ch5-07 ~ ch5-10`（4 条） | 1h53m | Stage 的划分和创建的源码分析；监听器模型；`submitStage` 提交 Stage 源码分析 1、2。**动手**：继续跟读 `getMissingParentStages` → `submitStage` → `submitMissingTasks`，画 Stage 递归提交图。产出：Stage 划分与提交源码笔记。 | ☐ |
| 2027-02-28 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 11 周（2027-03-01～2027-03-07）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-03-01 | 周一 | 重要 ★★ | `ch5-11 ~ ch5-15`（5 条） | 2h01m | DAGScheduler 流程汇总及重要结论；TaskScheduler 核心功能剖析；Task 类型详细剖析；TaskSet 和 TaskSetManager 类型分析；`ExecutorAllocationClient` 和 `HealthTracker` 类型简要分析。**动手**：画一张 DAGScheduler 与 TaskScheduler 交互时序图（`taskScheduler.submitTasks(TaskSet)`）。产出：调度模块总时序图（DAGScheduler ↔ TaskScheduler）。 | ☐ |
| 2027-03-02 | 周二 | 重要 ★★ | `ch5-16 ~ ch5-19`（4 条） | 1h45m | ResourceProfile 及 ResourceProfileManager 深度讲解；TaskScheduler 的初始化和启动源码剖析；`submitTasks` 方法讲解；FIFO 和 FAIR 两种模式剖析。**动手**：用 `fairscheduler.xml` 配置 FAIR 模式并在 UI 观察两个池的任务分配。产出：FIFO vs FAIR 对比表 + submitTasks 源码笔记。 | ☐ |
| 2027-03-03 | 周三 | 重要 ★★ | `ch5-20 ~ ch5-23`（4 条） | 1h48m | 推测执行深度剖析；SchedulerBackend 的作用及工作流程详解；SchedulerBackend 源码分析剖析；Spark 中的重试机制。**动手**：开启 `spark.speculation=true` 并人为让 task 变慢（sleep），观察推测任务日志。产出：推测执行触发条件清单 + 重试参数表（`maxFailures` / task 重试 / stage 重试）。 | ☐ |
| 2027-03-04 | 周四 | 重要 ★★ | `ch5-24 ~ ch5-28`（5 条） | 2h11m | Spark 中黑名单机制的详细剖析；本地化机制级别深度剖析；Spark 源码中的 Barrier 机制浅谈；粗粒度和细粒度剖析（粗粒度 / 细粒度资源申请）；关于 Executor 核心概念的理解。**动手**：调大 `spark.locality.wait` 并在日志里观察位置级别变化（或对照课程日志）。产出：黑名单与本地化参数笔记。 | ☐ |
| 2027-03-05 | 周五 | 重要 ★★ | `ch5-29 ~ ch5-33`（5 条） | 1h57m | Executor 初始化流程及 SparkContext 对 Executor 个数的要求；Executor 如何去执行任务（`launchTask` → `TaskRunner.run`）；Executor 心跳机制深度剖析；Spark 作业执行全流程分析；第五章复习。**动手**：画“Spark 作业执行全流程”总图（提交 → DAGScheduler → TaskScheduler → SchedulerBackend → Executor → 结果回传）。产出：`ch5` 一页纸总结 + 作业执行全流程总图（面试复述版）。 | ☐ |
| 2027-03-06 | 周六 | 重点 ★★★ | `ch6-1 ~ ch6-7`（7 条） + `ch7-01`（1 条） | 2h01m | **进入 `ch6` DRA**：动态资源申请概念；DRA 相关配置；DRA 原理分析及实践操作；DRA 的初始化及 `start` 方法；两个回调方法；两个监听器；第六章复习。**进入 `ch7` Web UI（重点）**：Spark Web UI 简单介绍。**动手**：本地开启 `spark.dynamicAllocation.enabled`（配好 ESS），观察 Executor 增减；打开 4040 端口 Web UI 找到 Jobs 与 SQL 入口。产出：DRA 配置实操记录 + Web UI 入口确认。 | ☐ |
| 2027-03-07 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 12 周（2027-03-08～2027-03-14）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-03-08 | 周一 | 重点 ★★★ | `ch7-02 ~ ch7-05`（4 条） | 1h47m | Spark Web UI 的 Jobs 页面剖析；Stages 页面剖析；Skipped Stage 出现的原因深度剖析；Storage 页面讲解。**动手**：跑一个带 cache 的 WordCount，在 Web UI 逐页看 Jobs / Stages / Storage，对照视频理解 skipped stage 的原因。产出：Jobs / Stages / Storage 三页字段笔记 + skipped stage 判定笔记。 | ☐ |
| 2027-03-09 | 周二 | 重点 ★★★ | `ch7-06 ~ ch7-09`（5 条，含原目录重复编号的两个 `ch7-07`：SQL 页面讲解与第七章复习） | 2h00m | Executor 页面讲解；SQL 页面讲解（第一个 `ch7-07`）；第七章复习（第二个 `ch7-07`，原目录重复编号）；SQL 详情页深度剖析 1、2。**动手**：在 Web UI 定位 Executor 日志页与 SQL 页，跑一条 SQL 对照详情页指标。产出：SQL 页面与详情页能回答的问题清单 + Executor 页排查要点。 | ☐ |
| 2027-03-10 | 周三 | 重点 ★★★ | `ch7-10 ~ ch7-12`（3 条） + `ch8-01`（1 条） | 1h44m | Job 详情页解析；Stage 详情页深度解析；通过 Spark Web UI 剖析任务报错的原因；**进入 `ch8` 补充知识点**：如何深入理解 Spark 是基于内存计算的。**动手**：用课程案例（或人为制造一个失败作业）从 Stage / Executor 页定位报错。产出：Web UI 排错清单（先看哪页 → 看什么字段 → 得什么结论）。 | ☐ |
| 2027-03-11 | 周四 | 重要 ★★ | `ch8-02 ~ ch8-07`（6 条） | 2h02m | `SparkContext`（Driver）常见的功能汇总；Spark 为什么比 MapReduce 快总结；pySpark 的理论分析；pySpark 开发入门两种方式；pySpark 开发实操浅析；第八章小结。**动手**：有 Python 环境就用 `bin/pyspark` 或 `spark-submit` 跑一个 Python 版 WordCount；没有则记录环境搭建步骤。产出：Spark 比 MR 快的 5 点总结 + pySpark 启动方式笔记。 | ☐ |
| 2027-03-12 | 周五 | 重要 ★★ | `ch9-01 ~ ch9-02`（2 条） | 2h00m | **阶段小项目 1：美股分析（2 条，2h）**：边看边做，用 Spark 读取美股数据，完成清洗、聚合统计（按行业 / 公司 / 时间维度）与结果输出。产出：可运行的美股分析工程 + 分析结论（涨跌 / 成交量 Top N）+ Web UI 运行记录或截图。 | ☐ |
| 2027-03-13 | 周六 | 重要 ★★ | `ch10-01 ~ ch10-07`（7 条） | 1h59m | **进入 `ch10` Spark SQL（83 条，28h14m）**：入门学习策略；Spark SQL 历史；Spark SQL 特点；SparkSQL Cli 工具；DataFrame 和 Dataset 剖析；Row 的理解；StructType 及 StructField 的理解。**动手**：用 `spark-shell` / `spark-sql` 创建 DataFrame，打印 `schema`、`show` 数据。产出：SparkSQL 入门地图 + Row / StructType 笔记。 | ☐ |
| 2027-03-14 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 13 周（2027-03-15～2027-03-21）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-03-15 | 周一 | 重要 ★★ | `ch10-08 ~ ch10-14`（7 条） | 1h57m | SparkSQL Encoders 深入理解；Spark SQL 的数据类型；RDD、DataFrame、Dataset 异同比较；Spark SQL 企业应用；不同方言的参数解决；SparkSQL 和 HiveSQL 常见语法差异；SparkSession 详解及创建。**动手**：在 IDEA 写 `SparkSession.builder()` 程序，对比 `enableHiveSupport()` 开 / 关差异。产出：RDD / DF / DS 对比表 + SparkSession 配置清单。 | ☐ |
| 2027-03-16 | 周二 | 重要 ★★ | `ch10-15 ~ ch10-20`（6 条） | 2h11m | DataFrame 与 Dataset 的创建；SparkSQL vs SparkSQL DSL 深度剖析；与 RDD 类似的 Transformation 算子；持久化相关的操作；`select` 相关函数；`where` 相关函数。**动手**：同一查询分别用 SQL 字符串和 DSL 写，对比 `explain` 输出。产出：SQL vs DSL 对照笔记 + explain 执行计划解读。 | ☐ |
| 2027-03-17 | 周三 | 重要 ★★ | `ch10-21 ~ ch10-26`（6 条） | 2h11m | `groupBy` 相关函数；`orderBy` 相关函数；集合相关操作；缺失值处理；`when` 相关函数；SparkSQL 中 NULL 使用全解。**动手**：构造含 null、重复、数组 / Map 列的样例数据，练 groupBy / orderBy / 集合函数 / `when` / `na.fill`。产出：空值处理与条件表达式速查表。 | ☐ |
| 2027-03-18 | 周四 | 重要 ★★ | `ch10-27 ~ ch10-31`（5 条） | 1h52m | SparkSQL 中 Action 操作；内置基础函数案例实战；开窗函数使用讲解；排序函数深度剖析；分析函数深度剖析。**动手**：用 `Window.partitionBy(...).orderBy(...)` 跑 row_number / rank / dense_rank / lag / lead / sum over。产出：开窗函数三类（排序、分析、聚合）速查 + 1 个实战 SQL。 | ☐ |
| 2027-03-19 | 周五 | 重要 ★★ | `ch10-32 ~ ch10-37`（6 条） | 2h11m | 聚合函数深度剖析；开窗函数中对空值的处理；开窗函数中的排序问题；`from` 中指定 TVF 详解；`SELECT` 爆炸函数中指定 TVF；`LATERAL VIEW` 子句中指定的 TVF。**动手**：练 `explode` / `posexplode` / `inline` / `LATERAL VIEW`，以及 `sum over` 在 null 和 `rows` vs `range` 下的差异。产出：TVF / 爆炸函数用法表 + 开窗空值坑点笔记。 | ☐ |
| 2027-03-20 | 周六 | 重要 ★★ | `ch10-38 ~ ch10-43`（6 条） | 2h12m | UDF 自定义函数实战；UDAF 自定义聚合函数实战；SparkSQL 中 join 的类型深度剖析；Broadcast Hash Join；Shuffle Hash Join；Sort Merge Join。**动手**：注册一个 UDF 与一个 UDAF（或 `Aggregator`）并跑通。产出：自定义函数代码 + 三种 join 实现对比表（触发条件、Shuffle、内存）。 | ☐ |
| 2027-03-21 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 14 周（2027-03-22～2027-03-28）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-03-22 | 周一 | 重要 ★★ | `ch10-44 ~ ch10-49`（6 条） | 2h11m | Cartesian Product Join 和 Broadcast Nested Loop Join；SparkSQL 是如何选择 JOIN 策略的；`sql` 算子和 `table` 算子；有管理表和无管理表；视图的概念及创建；SparkSQL 中的缓存。**动手**：用 `broadcast` hint 对比 `explain(true)` 物理计划变化；建 managed 表与 external 表，删除后对比数据是否保留。产出：Join 策略选择流程图 + 表 / 视图概念对比表。 | ☐ |
| 2027-03-23 | 周二 | 重要 ★★ | `ch10-50 ~ ch10-55`（6 条） | 2h09m | SparkSQL 元数据管理及 database / table API；函数和列相关的 catalog API；数据源之通用 `load` 和 `save` 操作；txt 格式详解；csv 格式详解；json 格式处理详解。**动手**：用 `spark.read` / `df.write` 读写 csv（header / inferSchema / mode）与 json（含嵌套结构）。产出：数据源读写参数表（txt / csv / json）。 | ☐ |
| 2027-03-24 | 周三 | 重要 ★★ | `ch10-56 ~ ch10-61`（6 条） | 2h07m | json 格式处理坑位补充；parquet 格式详细剖析；ORC 格式详解；Hive 诞生的原因；Hive on Spark 的从生到死；Hive 数据源读取和写入。**动手**：写 parquet 并读回，对比压缩编码；有 Hive 环境则配置 `hive-site.xml` 读写 Hive 表，没有则记录步骤。产出：文件格式对比表（parquet vs ORC vs csv / json）+ Hive on Spark 配置笔记。 | ☐ |
| 2027-03-25 | 周四 | 重要 ★★ | `ch10-62 ~ ch10-67`（6 条） | 2h03m | `saveAsTable` 和 `insertInto` 的区别；Hive 动态分区；Spark 和 Hive 关于 parquet 格式的一个小问题；JDBC 的读取与写入及常见配置选项；Spark JDBC 案例之同步 MySQL 数据到 Hive；Catalyst 概念引入。**动手**：用 JDBC 读写一个数据库（MySQL / SQLite 均可），再做一次 MySQL → Hive / parquet 同步。产出：同步脚本 + saveAsTable vs insertInto 差异表 + Catalyst 为什么需要。 | ☐ |
| 2027-03-26 | 周五 | 重要 ★★ | `ch10-68 ~ ch10-73`（6 条） | 1h55m | Catalyst 解析过程深度剖析；一条 SQL 的旅行：入门介绍、SQL 字符串解析、Analysis 关联元数据、逻辑执行计划优化、物理执行计划生成。**动手**：在 `spark-shell` 用 `df.queryExecution.analyzed / optimizedPlan / executedPlan` 打印一条 SQL 各阶段计划。产出：一条 SQL 的旅行流程图（Parser → Analyzer → Optimizer → Planner）+ 实跑计划文本。 | ☐ |
| 2027-03-27 | 周六 | 重要 ★★ | `ch10-74 ~ ch10-79`（6 条） | 2h03m | 一条 SQL 的旅行之变成了 RDD；AQE 概念深度剖析；Non-AQE 过程详细剖析；AQE 执行演示；AQE 相关源码剖析；动态合并 shuffle 分区（CoalesceShufflePartitions 规则）。**动手**：对比 `spark.sql.adaptive.enabled=true / false` 下同一 SQL 的物理计划与 Stage 数。产出：AQE 流程图（合并分区、倾斜优化、Join 转换的位置）+ 开关对比记录。 | ☐ |
| 2027-03-28 | 周日 | 复盘 | 周复盘 / 缓冲 | 1h00m | 就本周已学内容闭卷画图、独立解释一次核心机制、补练最薄弱项；未完成只按实际记录。 | ☐ |

### 第 15 周（2027-03-29～2027-04-04）

| 日期 | 星期 | 重要性 | 视频范围 | 预计用时 | 当日学习重点 / 产出 | 打卡 |
| --- | --- | --- | --- | ---: | --- | --- |
| 2027-03-29 | 周一 | 重要 ★★ | `ch10-80 ~ ch10-83`（4 条） + `ch11-01 ~ ch11-02`（2 条） | 2h11m | 动态优化倾斜（OptimizeSkewedJoin 规则）；动态 Join 类型转换；SparkSQL 新特性之 DPP 原理及源码全解；第十章复习；**`ch11` 阶段小项目 2：新能源小数仓**：概述与实操。**动手**：边看边做新能源小数仓（建表 → 清洗 → 聚合 → 指标输出），并跑一个 DPP 案例看 `explain` 变化。产出：新能源小数仓项目代码与指标结果 + 可复现运行说明。 | ☐ |
| 2027-03-30 | 周二 | — | 缓冲 / 项目补验收（按需） | — | 按实际欠账补齐原视频及必要实操；若无欠账可复习或休息，不强制新增知识。 | — |
| 2027-03-31 | 周三 | — | 缓冲 / 项目补验收（按需） | — | 按实际欠账补齐原视频及必要实操；若无欠账可复习或休息，不强制新增知识。 | — |
| 2027-04-01 | 周四 | — | 缓冲 / 项目补验收（按需） | — | 按实际欠账补齐原视频及必要实操；若无欠账可复习或休息，不强制新增知识。 | — |
| 2027-04-02 | 周五 | — | 缓冲 / 项目补验收（按需） | — | 按实际欠账补齐原视频及必要实操；若无欠账可复习或休息，不强制新增知识。 | — |
| 2027-04-03 | 周六 | — | 缓冲 / 项目补验收（按需） | — | 按实际欠账补齐原视频及必要实操；若无欠账可复习或休息，不强制新增知识。 | — |
| 2027-04-04 | 周日 | 验收 | `Spark新课程全文总结`（1 条）+ 总复习 | 15m | 观看全文总结；闭卷讲 RDD→DAG/Stage→Shuffle→调度→内存→SQL/Catalyst/AQE，按最终验收清单自测；没有实际证据不勾能力项。 | ☐ |


## 五、复习、优先级与补课

1. 每周根据实际记录检查进度。前五周不因 Spark 欠账占用 Flink；优先保持课程连续性，记录本周尚未完成的视频/实验。1/25 重新核对实际位置，并按剩余范围滚动。
2. 新知识当天、第 3 天、第 7 天按需短复习；章末对 ch2、ch3、ch4、ch5、ch7、ch10 进行集中复盘。用闭卷说明、代码独立复现、源码/日志验证代替只背结论。
3. **仅 ch1 快速过。不能压缩**：ch2 本地部署、IDEA 打包、spark-submit 的 client/cluster、SparkSubmit→AM→Container 提交主线；ch3 5GB 划分、MemoryStore/BlockManager；ch4 常用算子、手搓 WordCount、Shuffle、DAG、宽窄依赖与 Stage；ch5 调度、ch6 DRA、ch7 Web UI 排障；ch10 SQL、开窗、Join、Catalyst/AQE/DPP；两个小项目至少独立实操或等价实验。
4. 时间不足时只压缩非关键源码细枝末节、重复演示、复习视频（可换闭卷自测）或环境依赖强的选做实验。关键实操无环境时标待验证，不宣称跑通。持续落后则延长目标日，不缩减核心要求。
5. Spark 与 Flink 在资源、执行图、Shuffle、状态/容错、内存与 SQL 学习时可按需做对照，具体语义、版本与 API 以对应课程和官方资料核实。

## 六、最终验收清单（目标 2027-04-04，按实际证据验收）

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
