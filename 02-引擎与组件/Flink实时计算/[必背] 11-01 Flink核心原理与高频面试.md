# [必背] 11-01 Flink核心原理与高频面试

## 📌 一句话总览

> 本文档是 Flink 面试的"主干骨架"：从定位与设计理念（为什么是流批一体、四大核心特性），到运行时的四组件与 on YARN 提交流程、Slot 与并行度这套资源模型，再到四张图、算子链、作业状态机，最后补上回撤机制这类"看着边角、实际会被追问"的落点。
>
> 面试里这份材料决定了你能不能把"讲讲你对 Flink 的理解"从一句定义讲到架构、资源与一致性；Slot/并行度、运行时组件、提交流程是必答题，其余多作为追问。
>
> 考察频率 ★★★★☆ ｜ 必背点数 2/19 ｜ 建议时长 41min

---

## 🗺️ 知识地图

```text
Flink 核心原理与高频面试
├── 一、定位：Flink 是什么
│   ├── 设计理念与核心特性（必背）← 高频追问
│   └── 三大应用场景（了解）
├── 二、运行时的结构与资源
│   ├── 运行时四组件与 JobManager 内部划分（熟悉）← 高频追问
│   ├── Slot 的语义与资源隔离边界（必背）← 高频追问
│   ├── 并行度的定义与设置优先级（熟悉）
│   └── Slot 与并行度：静态能力 vs 动态使用（熟悉）
├── 三、作业从提交到运行
│   ├── 任务提交流程与 on YARN 六步（熟悉）← 高频追问
│   ├── 任务调度原理与三层通信（熟悉）
│   ├── 四张图的演进与生成位置（了解）
│   ├── 算子链与 Task 的边界（了解）
│   └── 作业状态机与全局/局部终结（了解）
├── 四、编程模型与数据流
│   ├── DataStream 程序的三段结构（熟悉）
│   ├── one-to-one 与 redistributing：对应宽窄依赖（了解）
│   └── Slot 共享的动机与 SlotSharingGroup（了解）
├── 五、横向对照
│   ├── 与 Spark Streaming 的五维对比（了解）← 高频追问
│   └── 组件栈的四层分层（了解）
├── 六、四大基石与一致性
│   ├── Checkpoint / State / Time / Window 与 Chandy-Lamport（熟悉）← 高频追问
│   └── 回撤机制：原理、场景与 Sink 语义（了解）
└── 七、面试准备方法
    └── 项目介绍与故障案例的叙述结构（了解）
```

---

## 📖 核心内容

### 🔴 必背 1：什么是 Flink？（原文第 1 节）

**【一句话答案】**
Apache Flink 是 Apache 软件基金会维护的开源分布式流处理框架，专为实时数据处理、批处理以及流批一体的大规模数据处理场景设计；它基于数据流编程模型，把实时流与批处理放在同一套系统中一致地执行。

**【展开讲解】**

面试里"谈谈你对 Flink 的理解"要从四条核心特性展开，而不是只背一句定义：

1. **事件时间处理（Event Time Processing）。** 按数据本身携带的时间戳计算，而不是按系统处理时间计算，因此能更好地处理乱序事件和窗口计算，适合实时业务监控、预警等场景。
2. **精确一次的状态一致性（Exactly-once State Consistency）。** 即使故障或重启，也能保证每条记录只被处理一次、中间结果的状态保持正确；这对维护用户会话、统计累积指标这类有状态计算至关重要。
3. **可扩展性与容错性。** 分布式运行环境适应大规模集群部署，通过 checkpoint 机制实现快速故障恢复。
4. **丰富的连接器与易用性。** 可无缝对接 Kafka、HDFS、MySQL、Elasticsearch 等数据源与下游，方便构建端到端数据处理管道；还提供动态资源调整、SQL & Table API，让开发者不必深入底层细节就能构建复杂应用。

**【面试追问链】**
- 追问1：为什么说 Flink 是"流批一体"？（它提供统一的数据处理模型，实时流处理与批量处理在同一系统中以一致的方式高效执行，批只是有界流的一种输入形态）
- 追问2：Exactly-once 靠什么落地？（底层是 checkpoint 机制保证的精确一次状态一致性，故障重启后从快照恢复，而不是靠每条记录只写一次）
- 追问3：事件时间相比处理时间解决了什么？（处理时间跟随系统时钟，乱序与迟到数据会让窗口结果错；事件时间按数据时间戳计算，能正确处理乱序事件与窗口计算）

**【易错点】**
- 只答"Flink 是流处理框架"，漏掉批处理与流批一体，直接把第一层理解分丢掉。
- 把 Exactly-once 说成"保证不重复"，正确口径是"每条记录只被处理一次，且中间结果的状态保持正确"。

---

### 🔴 必背 2：如何理解 Flink 中的 Slot？（原文第 8 节）

**【一句话答案】**
每个 TaskManager 是一个 JVM 进程，slot 是这个进程内一块固定大小的资源子集，slot 数量决定该 TaskManager 能同时接收多少个 task；一个 TaskManager 有 4 个 slot 时，JVM 内存平均分给每个 slot 25%，而且 slot 只做内存隔离、不做 CPU 隔离。

**【展开讲解】**

1. **数量约束。** 一个 worker 至少有一个 task slot；task 的并行度由该 TaskManager 中 slot 的数量决定。
2. **内存切分。** `taskmanager.numberOfTaskSlots` 决定一个 TaskManager 上 slot 的个数，内存按 slot 数均分（4 个 slot → 每个 25% 可用内存）。
3. **一个 slot 可跑多个线程。** 同一个 slot 里的线程共享同一个 JVM；同一 JVM 中的 task 共享 TCP 连接（基于多路复用）和心跳消息，也可能共享数据集与数据结构，因此降低了每个 task 的负载。
4. **slot 化的意义。** 让来自不同 job 的 task 不会为了内存而竞争，而是各自拥有一定数量的内存储备。
5. **类比。** slot 类似 Spark 中的 task，是 worker 节点上的一个线程，一般一个 slot 单独占用一个 core。

**【面试追问链】**
- 追问1：slot 隔离了什么、没隔离什么？（只对内存做了隔离，并没有对 CPU 做隔离）
- 追问2：slot 个数的配置参数是哪个？（`taskmanager.numberOfTaskSlots`）
- 追问3：同一个 slot 里的线程共享什么？（共享 JVM、TCP 连接与心跳，可能共享数据集和数据结构）

**【易错点】**
- 把 slot 说成"一个 CPU core 或一个独立的 JVM 进程"——它是 TaskManager 进程内的资源子集，CPU 未隔离。
- 忘记 slot 数与内存均分的关系（4 slot → 25%），只答"slot 就是并行度"。

---

### 🟡 熟悉 3：Flink 运行时的架构组件有哪些？各自有什么作用？（原文第 5 节）

**【一句话答案】**
运行时由四个组件协同：JobManager 是控制单个应用执行的主进程（内部又分 ResourceManager、Dispatcher、JobMaster），ResourceManager 负责 slot 的申请、分配与回收，TaskManager 是提供 slot 干活的工作进程，Dispatcher 提供 REST 接入点并为每个提交的作业启动一个 JobMaster。

**【展开讲解】**

- **JobManager。** 接收应用（JobGraph、逻辑数据流图、打包了类与库的 JAR），把 JobGraph 转成物理层面的 ExecutionGraph，向 ResourceManager 请求 slot，拿到资源后把执行图分发到 TaskManager；运行期负责任务调度、检查点管理、失败恢复。HA 模式下可同时有多个 master，其中一个 leader、其余 standby，靠 ZooKeeper 做 leader 选举。其功能还包括 Scheduler 负责 Task 调度、Checkpoint Coordinator 协调 Checkpoint 的开始与完成、通过 Actor System 与 TaskManager 通信、Recovery Metadata 供故障恢复时读取。
- **ResourceManager。** 管理 TaskManager 的 slot 资源提供、回收与分配，适配 YARN / Mesos / K8s / Standalone；slot 不够时向资源提供平台发起会话以申请启动 TaskManager 的容器，并负责终止空闲 TaskManager。**整个 Flink 集群只有一个 ResourceManager。** 注意它与 YARN 的 ResourceManager 不是一回事。
- **Dispatcher。** 提供 REST 接口用来提交应用，作为集群的 HTTP 接入点（不受防火墙阻挡），并为每个提交的作业启动一个新的 JobMaster；严格说 Flink Web UI 是 Dispatcher 启动的。
- **TaskManager。** 工作进程，启动后向 ResourceManager 注册 slot，收到指令后把 slot 提供给 JobManager 调用，执行过程中与其他 TaskManager 交换数据；内部主要组件是 Memory & I/O Manager、Network Manager、Actor System。

**【面试追问链】**
- 追问1：JobMaster 和 JobManager 是什么关系？（JobMaster 负责管理单个 JobGraph，一个集群可以同时跑多个作业、每个作业一个 JobMaster；它是 JobManager 进程内的组成部分）
- 追问2：Flink 的 ResourceManager 和 YARN 的 ResourceManager 是一回事吗？（不是，前者管 Flink 的 slot，后者管 YARN 的 Container 与集群资源）
- 追问3：Flink Web UI 是谁启动的？（严格说是 Dispatcher，早期说法是 JobManager）

---

### 🟡 熟悉 4：Flink 的任务提交流程？（原文第 6 节）

**【一句话答案】**
通用视角是 App → Dispatcher → JobMaster（经 ResourceManager 申请 slot）→ TaskManager 执行、TaskManager 之间以数据流交换数据；落到 on YARN 是六步：Client 上传 Jar 与配置到 HDFS → 向 YARN ResourceManager 提交任务并分配 Container 启动 ApplicationMaster → AM 加载环境启动 JobManager → AM 向 RM 申请资源启动 TaskManager → NodeManager 启动 TaskManager → TaskManager 向 JobManager 发心跳等待分配任务。

**【展开讲解】**

不同部署环境（YARN / Mesos / Kubernetes / standalone）下，部分步骤可以省略，或有些组件会跑在同一个 JVM 进程里。on YARN 的具体六步：

1. Flink 任务提交后，Client 向 HDFS 上传 Flink 的 Jar 包和配置。
2. 之后向 YARN ResourceManager 提交任务，ResourceManager 分配 Container 资源并通知对应 NodeManager 启动 ApplicationMaster。
3. ApplicationMaster 启动后加载 Flink 的 Jar 包和配置构建环境，然后启动 JobManager。
4. ApplicationMaster 向 ResourceManager 申请资源启动 TaskManager，分配 Container 后由 AM 通知资源所在节点的 NodeManager 启动 TaskManager。
5. NodeManager 加载 Jar 包和配置构建环境并启动 TaskManager。
6. TaskManager 启动后向 JobManager 发送心跳包，等待 JobManager 向其分配任务。

**【面试追问链】**
- 追问1：on YARN 上谁负责申请 TaskManager 的资源？（ApplicationMaster 向 ResourceManager 申请，拿到 Container 后由 AM 通知对应 NodeManager 启动）
- 追问2：JobMaster 在提交流程里什么时候出现？（Dispatcher 每收到一个提交的作业就启动一个新的 JobMaster，JobMaster 再向 ResourceManager 请求 slot）
- 追问3：YARN 上的 JobManager 是谁拉起来的？（ApplicationMaster 加载 Jar 与配置构建环境后启动 JobManager）

---

### 🟡 熟悉 5：任务调度原理（原文第 7 节）

**【一句话答案】**
集群启动后先有 JobManager 与一个或多个 TaskManager；Client 把 JobGraph 提交给 JobManager，JobManager 依据 ExecutionGraph 把任务调度到各 TaskManager 的 slot 执行，TaskManager 把心跳和统计信息汇报给 JobManager，TaskManager 之间以流的形式传输数据，三者都是独立的 JVM 进程。

**【展开讲解】**

- **Client 的定位。** 客户端不是运行时和程序执行的一部分，它负责准备并发送 dataflow（JobGraph）给 Master，之后断开连接，或者维持连接以等待接收计算结果。
- **TaskManager 内部三层。** Memory & I/O Manager → Network Manager → Actor System，最上层才是 Task Slot 与 Task。
- **JobManager 内部。** Actor System、Dataflow Graph（DAG）、Scheduler、Checkpoint Coordinator。
- **通信方向。** TaskManager → JobManager：Task Status / Heartbeats / Statistics；JobManager → TaskManager：Deploy / Stop / Cancel Tasks、Trigger Checkpoints；TaskManager 之间通过 Network Manager 走 Data Streams。

**【面试追问链】**
- 追问1：Client 属于 Flink 运行时吗？（不属于，只负责准备并提交 JobGraph，之后可断开连接）
- 追问2：JobManager 和 TaskManager 之间怎么通信？（通过 Actor System，TM 上报状态与心跳，JM 下发部署与取消指令）
- 追问3：TaskManager 之间怎么做数据交换？（以流的形式，经 Network Manager 走 Data Streams）

---

### 🟡 熟悉 6：Flink 核心数据集 DataStream 的组成（原文第 9 节）

**【一句话答案】**
一个 DataStream 程序固定三段：初始化 StreamExecutionEnvironment（设定 ExecutionConfig、CheckpointConfig、StateBackend、TimeCharacteristic 等）→ 业务逻辑转换（用 env.readTextFile() 构建 DataStreamSource 作为头节点，再用 map、reduce、keyBy 等算子搭计算逻辑）→ 调用 env.execute() 生成 StreamGraph、转成 JobGraph 并提交到集群。

**【展开讲解】**

1. **环境初始化。** 创建并初始化 StreamExecutionEnvironment，提供构建作业所需的执行环境，包括 ExecutionConfig、CheckpointConfig 等配置，以及 StateBackend、TimeCharacteristic 等变量。
2. **业务逻辑转换。** env 提供创建 DataStream 的方法，后续所有 DataStream 操作都以 DataStreamSource 为头节点；DataStream API 提供 map、reduce、keyBy 等转换算子构建完整计算逻辑。
3. **程序执行。** env.execute() 中基于 DataStream 之间的转换生成 StreamGraph，再把 StreamGraph 转成 JobGraph，最终提交到集群。

**【面试追问链】**
- 追问1：StreamGraph 是在哪一步生成的？（在 env.execute() 中，由 DataStream 之间的转换关系生成）
- 追问2：StateBackend 与 CheckpointConfig 在哪一段配？（第一段环境初始化时设定）
- 追问3：为什么业务逻辑的起点是 DataStreamSource？（env.readTextFile() 等方法构建出 DataStreamSource，后续所有操作以它为头节点）

---

### 🟡 熟悉 7：Flink 核心的四大基石是什么？（原文第 14 节）

**【一句话答案】**
四大基石是 **Checkpoint、State、Time、Window**；Flink 最重要的一致性能力来自基于 Chandy-Lamport 算法实现的分布式一致性快照，从而提供一致性语义。

**【展开讲解】**

"四大基石"不是官方标准提法，但它是实时计算的核心，面试问的深层问题基本围绕这四块展开：Checkpoint 管恢复与一致性，State 管中间结果，Time 管时间语义，Window 管有界计算。Flink 基于 Chandy-Lamport 算法实现分布式一致性快照，这是它能对外承诺一致性语义的底层依据。

**【面试追问链】**
- 追问1：四大基石里谁负责"一致性"？（Checkpoint，底层是 Chandy-Lamport 分布式一致性快照）
- 追问2：Time 和 Window 为什么总一起说？（时间语义决定窗口如何划分与推进，处理滞后数据还要靠 watermark）
- 追问3："四大基石"是官方说法吗？（不是，面试里应先说明这是业界归纳，再讲这四块确实是实时计算核心）

---

### 🟡 熟悉 8：Flink 的并行度是什么？（原文第 15 节）

**【一句话答案】**
并行度是一个算子的子任务（subtask）个数；整个流程序的并行度可以认为是所有算子中最大的并行度。设置优先级从高到低：算子单独指定 → 代码中执行环境的全局设置 → 提交时 `-p` 参数 → 集群配置文件的默认并行度。

**【展开讲解】**

- 每个算子的子任务在不同线程、不同物理机或不同容器中完全独立执行；并行数据流需要多个分区（stream partition）来分配并行任务。
- 一个程序中不同算子可以有不同的并行度。
- **算子自身实现会限制并行度。** 例如读取 socket 文本流的 `socketTextStream` 本身就是非并行 Source 算子，无论怎么设置，运行时并行度都是 1，数据流图上只有一个并行子任务。
- **生产建议：在代码中只针对算子设置并行度，不设置全局并行度**，这样提交作业时方便动态扩容。

**【面试追问链】**
- 追问1：代码里没给算子设、提交也没带 `-p`，并行度取哪？（集群配置文件里的默认并行度）
- 追问2：为什么 `socketTextStream` 设多大都是 1？（它本身是非并行的 Source 算子）
- 追问3：为什么不建议在代码里设全局并行度？（留出提交时用 `-p` 动态扩容的空间）

---

### 🟡 熟悉 9：任务槽和并行度的关系？（原文第 15.1 节）

**【一句话答案】**
task slot 是**静态概念**，指 TaskManager 具备的并发执行能力，由 `taskmanager.numberOfTaskSlots` 配置；并行度是**动态概念**，指运行程序时实际使用的并发能力，由 `parallelism.default` 配置。并行度 ≤ 可用 slot 总数就能正常执行，超过就要等资源管理器分配更多资源，因此 **TM 数量 = 算子并行度 / slot（向上取整）**。

**【展开讲解】**

以 3 个 TaskManager、每个 3 个 slot 为例（共 9 个 slot），WordCount 有四个转换算子 `source -> flatMap -> reduce -> sink`，并行度相同时 source 与 flatMap 可合并算子链，最终是 3 个任务节点：

- **并行度 = 1**：共 3 个任务，不同算子的任务可共享任务槽，最终只占 1 个 slot，8 个空闲。
- **并行度 = 2**：共 6 个任务，共享后占 2 个 slot，7 个空闲，资源没充分利用。
- **并行度 = 9**：27 个任务完全占满 9 个 slot，是当前集群下的最大并行度。
- **单独设 sink 并行度 = 1**：其他算子仍为 9，共 19 个子任务，按 slot 共享原则仍占全部 9 个 slot，sink 只在其中一个 slot 上执行。设置方式：

```java
counts.writeAsCsv(outputPath, "\n", " ").setParallelism(1);
```

所以整个 Streaming 程序的并行度应取所有算子并行度中的最大值，这代表运行程序需要的 slot 数量。

**【面试追问链】**
- 追问1：9 个 slot、并行度却设成 10 会怎样？（超出并行能力上限，程序只能等待资源管理器分配更多资源）
- 追问2：估集群 slot 需求时看哪个数？（看作业中最大的算子并行度，不必去数并行子任务总数）
- 追问3：sink 并行度设 1 会浪费 slot 吗？（不会，slot 共享下 19 个子任务仍占满 9 个 slot）

---

### ⚪ 了解 10：Flink 常见的使用场景（原文第 2 节）

**【核心结论】**
三类场景：事件驱动（欺诈检测、异常检测、基于规则的告警、业务流程监控、社交网络类 Web 应用）、数据分析（电信网络质量监控、移动应用产品更新与实验评估、实时即席分析、大规模图分析）、数据管道（电商持续 ETL 即实时数仓、实时查询索引构建）。面试里一般是结合你的项目问，不会单独考。

---

### ⚪ 了解 11：Flink 相比 Spark Streaming 有什么区别？（原文第 3 节）

**【核心结论】**
按五个角度分开答、别揉在一起：① 架构模型——Spark Streaming 是 Master / Worker / Driver / Executor，Flink 是 JobManager / TaskManager / Client / Slot；② 任务调度——Spark Streaming 微批生成 DAG（DStreamGraph、JobGenerator、JobScheduler），Flink 是 StreamGraph → JobGraph → ExecutionGraph，由 JobManager 依 ExecutionGraph 调度；③ 时间机制——Spark Streaming 只支持处理时间，Flink 支持处理时间、事件时间、摄入时间，并有 watermark 处理滞后数据；④ 容错——Spark Streaming 的 checkpoint 只能保证不丢、可能重复处理，Exactly-once 需自己实现，Flink 内置 Exactly-once；⑤ 其他角度是 state、window 等。

---

### ⚪ 了解 12：Flink 常见的组件栈有哪些？（原文第 4 节）

**【核心结论】**
分层架构，自下而上四层：**Deploy**（Local 单 JVM 内嵌 / Cluster 的 Standalone、YARN / Cloud 的 GCE、EC2）→ **Runtime**（分布式流处理、JobGraph 到 ExecutionGraph 的映射、调度等核心实现）→ **API**（面向无界流的 DataStream API、面向批的 DataSet API）→ **Libraries**（流处理方向：CEP、基于 SQL-like 的 Table 关系操作；批处理方向：FlinkML 机器学习库、Gelly 图处理）。

---

### ⚪ 了解 13：Flink 中是否也有 Spark 的宽窄依赖概念？（原文第 10 节）

**【核心结论】**
Stream 在算子间传输数据分两种模式：**one-to-one（forwarding）** 保持分区与元素顺序，map、filter、flatMap 都属于这类，并行度相同时子任务可合并，类比 Spark 的窄依赖；**redistributing** 会改变分区，如 keyBy() 按 hashCode 重分区、broadcast 与 rebalance 随机重分区，会引起 redistribute 过程，类比 Spark 的 shuffle，即宽依赖。

---

### ⚪ 了解 14：Flink 中的四张图（原文第 11 节）

**【核心结论】**
四张图按生成位置演进：**StreamGraph**（客户端生成，程序拓扑结构的 DAG）→ **JobGraph**（客户端优化生成后提交给 JobManager，把多个符合条件节点链接成算子链，含 JobVertex、JobEdge、IntermediateDataSet 的生产者—消费者关系）→ **ExecutionGraph**（JobMaster / JobManager 生成，JobGraph 的并行化版本，是调度层最核心的数据结构）→ **物理执行图**（TaskManager 部署任务时形成，包含 Task、ResultPartition、InputGate，只是执行层面的图，不是具体数据结构）。

---

### ⚪ 了解 15：你知道 Flink 中的任务链吗？（原文第 12 节）

**【核心结论】**
任务链（Operator Chain）指相同并行度的 one-to-one 操作被链接成一个 task，原算子成为其中的 subtask（subtask）；前提是两个算子并行度相同且通过本地转发（local forward）连接。不能 Chain 的算子会被分隔到不同 Task，一般一个 Task 占一个 slot，**Task 是 Flink 资源调度的最小单位**。StreamGraph 转 JobGraph 时把可合并的 StreamNode 合成一个 JobVertex、StreamEdge 转成 JobEdge，用 IntermediateDataSet 连接生产者和消费者，从而减少数据交换（网络传输）与线程上下文切换。

---

### ⚪ 了解 16：Flink 常见的任务状态及如何转换？（原文第 13 节）

**【核心结论】**
作业从 created 开始，调度后进入 running，全部任务完成转 finished；失败先到 failing 以取消所有正在运行的 task，不可重启则 failed，可重启则 restarting、重启后回到 created；用户取消走 running → cancelling → cancelled。**Finished、cancelled、failed 是全局终结态并触发作业清理**，而 **suspended 只是局部终结**——只代表对应 JobManager 终结了作业，集群里其他 JobManager 仍可从高可用存储取回作业信息并重启，所以不会被彻底清理。

---

### ⚪ 了解 17：为什么 Flink 允许共享 slot？（原文第 15.2 节）

**【核心结论】**
因为不同任务资源占用差异大：source/map 算子链耗时极短且不需要大内存，window 这类"资源密集型（intensive）任务"却重状态重计算，独立 slot 会让 sink 的 slot 空等、上游阻塞形成背压，"忙的忙死、闲的闲死"。允许 slot 共享后，重活能平均分摊到所有 TaskManager，还能保存完整的作业管道（某个 TaskManager 宕机不影响其他节点）。**同一任务节点的并行子任务不能共享 slot**，所以所需 slot 数正好等于作业中最大并行度；Flink 默认允许共享，可用 `slotSharingGroup` 手动指定，不同组必须分到不同 slot，总 slot 数是各组最大并行度之和。

```java
.map(word -> Tuple2.of(word, 1L)).slotSharingGroup("1");
```

---

### ⚪ 了解 18：谈谈对 Flink 回撤机制的理解（原文第 16 节）

**【核心结论】**
回撤流在逻辑上是"先删后加"：把一次更新拆成两条带特殊标识的消息——撤回消息（Retract，标识 `false`，让下游删掉旧数据）与新增消息（Add，标识 `true`，插入最新数据）。触发场景是流式中间结果被修正：GROUP BY 聚合（COUNT、SUM）、双流 JOIN、TopN、去重等，新数据或迟到数据到来后旧结果不再准确。对 Sink 的要求分两类：**Append-only**（普通 Kafka、日志文件、SLS）完全不支持回撤，上游产生回撤流还强行写入会直接报错；**Upsert**（有主键的 MySQL、HBase、Redis、Upsert Kafka，写入时优化为 `INSERT ... ON DUPLICATE KEY UPDATE` 语义），另外 OLAP 与数据湖也支持，如 Doris、StarRocks、ClickHouse 的 Unique Key 与 Paimon 的 Changelog。

---

### ⚪ 了解 19：Flink 相关面试如何准备？（原文第 0 节）

**【核心结论】**
现在不是纯知识点面试，而是结合具体问题考察实时架构设计、数据质量保障、业务理解深度与生产排障经验。项目介绍要给"为什么选 Flink + 量级 + 语义"，例如每分钟 10 万+ 订单的实时规则计算且要求 Exactly-Once；故障案例按"现象 → 排查过程 → 根因分析 → 解决方案 → 量化效果 → 复盘改进"准备，例如 Checkpoint 超时由背压引起、调整资源分配并开启增量 Checkpoint 后恢复；再补上对湖仓一体、流批一体等趋势的技术选型理解。

---

## ✅ 自测清单

> 进度：0/19（✅ 0 / 🟨 0 / ⬜ 19）｜ 最近复习：— ｜ 待攻克：0

下表按 必背 → 熟悉 → 了解 排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 什么是 Flink？它的四条核心特性怎么讲？ | 必背 | ⬜ | — | 未复习 |
| 2 | 如何理解 Flink 中的 Slot？隔离了什么、没隔离什么？ | 必背 | ⬜ | — | 未复习 |
| 3 | Flink 运行时的架构组件有哪些？各自有什么作用？ | 熟悉 | ⬜ | — | 未复习 |
| 4 | 详细描述 Flink 的任务提交流程（含 on YARN 六步）？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | 讲讲 Flink 的任务调度原理与三层通信？ | 熟悉 | ⬜ | — | 未复习 |
| 6 | Flink 核心数据集 DataStream 由哪三部分组成？ | 熟悉 | ⬜ | — | 未复习 |
| 7 | Flink 核心的四大基石是什么？一致性从哪来？ | 熟悉 | ⬜ | — | 未复习 |
| 8 | Flink 的并行度是什么？设置优先级怎么排？ | 熟悉 | ⬜ | — | 未复习 |
| 9 | 任务槽和并行度是什么关系？TM 数量怎么算？ | 熟悉 | ⬜ | — | 未复习 |
| 10 | Flink 常见的使用场景有哪三类？ | 了解 | ⬜ | — | 未复习 |
| 11 | Flink 相比 Spark Streaming 有什么区别？ | 了解 | ⬜ | — | 未复习 |
| 12 | Flink 的组件栈分哪几层？ | 了解 | ⬜ | — | 未复习 |
| 13 | Flink 中是否也有宽窄依赖？两种传输模式是什么？ | 了解 | ⬜ | — | 未复习 |
| 14 | Flink 的四张图分别是什么、在哪生成？ | 了解 | ⬜ | — | 未复习 |
| 15 | 你知道 Flink 中的任务链（Operator Chain）吗？ | 了解 | ⬜ | — | 未复习 |
| 16 | Flink 作业有哪些状态？如何转换？ | 了解 | ⬜ | — | 未复习 |
| 17 | 为什么 Flink 允许共享 slot？SlotSharingGroup 怎么用？ | 了解 | ⬜ | — | 未复习 |
| 18 | 谈谈对 Flink 回撤机制的理解，对 Sink 有什么要求？ | 了解 | ⬜ | — | 未复习 |
| 19 | 实时面试怎么准备项目介绍与故障案例？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-14 · 线上 slot 与并行度实际怎么配的

我们集群每个 TaskManager 配的 `taskmanager.numberOfTaskSlots` 是 ____，作业并行度是靠 `parallelism.default` 还是提交时 `-p` 传的：____；有一次作业一直卡在申请资源，最后对上的是并行度 ____ 大于可用 slot 总数 ____，处理动作是 ____。

#### 2026-12-14 · 一次 Checkpoint 超时的排查

报错关键字是 ____，根因落在 ____（背压 / 状态过大 / HDFS 抖动），最后改的是 ____（checkpoint 间隔 / 超时 / 是否开增量 Checkpoint），恢复后单次 Checkpoint 耗时从 ____ 降到 ____。

#### 2026-12-14 · 回撤流打到下游的那一次

我们那条链路做了 ____（GROUP BY / 双流 JOIN / TopN），下游 sink 是 ____（MySQL / Doris / Kafka），因为回撤踩过的坑是 ____（报错文案或数据不一致现象），最后把 sink 改成 ____ 或显式换成 ____ 语义才对上。

**面试回顾**

被问到"讲讲你对 Flink 的理解"时，我的开场是 ____，面试官接着追的是 ____，我卡住没答好的点是 ____。

**关联对比**

我最容易把 Flink 的 ____ 和 Spark 的 ____ 混在一起讲，两者的关键差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：11-00 Flink 库概览与知识地图（待建）
- **下游深入**：11-02 Flink常见的部署模式深入剖析（已建，接第 6 节提交流程往下追）
- **下游深入**：11-03 Flink四大特性之时间特性深入理解（已建，时间语义 / 乱序 / Watermark）
- **下游深入**：11-04 Flink四大特性之窗口特性深入理解（已建，窗口分类 / 生命周期 / 双流 join）
- **被追问延伸**：Flink 状态管理与 StateBackend（待建）
- **被追问延伸**：Flink Checkpoint 机制与 Exactly-Once（待建）
- **被追问延伸**：Flink 反压与生产调优（待建）
