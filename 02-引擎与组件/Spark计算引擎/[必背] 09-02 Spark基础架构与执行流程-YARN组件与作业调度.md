# [必背] 09-02 Spark基础架构与执行流程-YARN组件与作业调度

## 📌 一句话总览

> 本文档解决"Spark 这套引擎整体是怎么跑起来的"这个问题：从它为什么比 MapReduce 快、四大架构层与 YARN 三大组件，到 Client/Cluster 提交差异、Job→Stage→Task 的完整执行链路、Driver 与 Executor 的交互与容错，再到与 Hive 生态的协作方式。
>
> 考察频率 ★★★★★ ｜ 必背点数 6/21 ｜ 建议时长 63min

---

## 🗺️ 知识地图

```text
Spark基础架构与执行流程
├── 一、定位：为什么选 Spark
│   ├── 为什么 Spark 比 Hadoop 快（必背）← 高频追问
│   ├── 系统地谈 Spark 优缺点（熟悉）
│   └── 理解"基于内存的计算"（熟悉）
├── 二、架构：它长什么样
│   ├── 整体四层架构（熟悉）
│   ├── YARN 核心组件 Driver / Executor / AM（熟悉）
│   └── 五种部署方式与使用场景（了解）
│       └── Client 模式 vs Cluster 模式（必背）← 高频追问
├── 三、流程：它怎么跑
│   ├── YARN Cluster 作业提交七步流程（熟悉）
│   ├── 通用执行流程：资源申请 + 任务调度两大阶段（熟悉）
│   ├── 代码拆解：Job / Stage / Task（熟悉）
│   └── Task 调度三大策略（熟悉）
├── 四、交互：组件之间怎么配合
│   ├── Driver 与 Executor 的四阶段交互（必背）← 高频追问
│   ├── Executor 被 kill / 回收后数据与任务的处理（必背）← 高频追问
│   └── Driver 如何给 Executor 分配资源（了解）
├── 五、生态：和 Hive 的关系
│   ├── Hive 底层执行引擎三代演进（了解）
│   ├── Hive on Spark vs Spark on Hive（必背）← 高频追问
│   ├── Hive on Spark 底层运行原理（了解）
│   └── Hive → SparkSQL 迁移兼容性坑（了解）
├── 六、边界：内存与磁盘
│   └── 什么时候用内存、什么时候必须用磁盘（熟悉）
└── 七、进阶
    ├── MPP 架构 vs 大数据分布式架构（必背）← 高频追问
    └── 源码层面：Stage 划分 / distinct 算子（了解）
```

---

## 📖 核心内容

### 🔴 必背 1：为什么 Spark 比 Hadoop 快？

**【一句话答案】**
DAG 减少了 job 之间的落盘次数、shuffle 默认不排序、中间结果可缓存内存、多线程模型省掉任务启动开销。

**【展开讲解】**
先澄清两个误区：
1. "Spark 基于内存计算所以快"是错的——任何计算框架都是基于内存的，两者都是；
2. DAG 减少的是**磁盘 I/O 次数**（对比 MR 的 job 之间落盘），**不是 shuffle 次数**，shuffle 次数由数据重组次数决定，不能减少。

快的四个原因：
1. **DAG 减少落盘次数**：MR 一个 job 只能含一个 Map 和一个 Reduce，Reduce 完必须落盘；DAG 可以连续 shuffle，一个 DAG 能完成好几个 MapReduce，只需最后一次 reduce 落盘 HDFS。总 shuffle 次数越多，减少的落盘次数越多。
2. **Shuffle 优化**：MR 在 Shuffle 时默认排序，Spark 只有部分场景才排序（bypass 机制不需要排序），排序非常耗时。
3. **缓存支持**：反复使用的数据可 cache，下次直接使用不重算，减少数据加载耗时，特别适合迭代计算的机器学习算法。
4. **任务并行模型不同**：MR 是多进程模型（MapTask/ReduceTask 是 JVM 进程，每次启动重新申请资源）；Spark 是多线程模型，复用线程池减少 task 启动、关闭开销。多线程的缺点：同节点任务同进程运行，资源争用严重，难以细粒度控制每个任务的资源。

类似问法："说一说 MapReduce 和 Spark 的比较""Spark 可以取代 MapReduce 吗？"都用这一套回答。

**【面试追问链】**
- 追问1：DAG 减少的是 shuffle 次数吗？（不是，是 job 间落盘次数）
- 追问2：多线程模型相比多进程模型的优缺点？
- 追问3：Spark 的优势在哪类场景最明显？（迭代计算、DAG 层级多即 shuffle 次数多的作业）

**【易错点】**
- 开口就说"Spark 基于内存所以快"，会被当场追问；
- 把"减少磁盘 I/O"说成"减少 shuffle"，是最高频错误。

---

### 🔴 必背 2：Spark Client 模式和 Cluster 模式的区别是什么？

**【一句话答案】**
核心区别是 Driver 运行在哪里：Client 模式 Driver 在提交任务的客户端机器上，Cluster 模式 Driver 在集群内部的某个 NodeManager 上。

**【展开讲解】**
拓展背诵的四点区别：
1. **Driver 创建位置**：Client 直接在本地机器创建 Driver 进程；Cluster 通过 ResourceManager 在某个 NodeManager 中创建 Driver；
2. **SparkContext 初始化时机**：SC 随 Driver 创建而初始化，Driver 位置与时机不同，SC 初始化时机也不同；
3. **ApplicationMaster 功能**：Client 模式下 AM 只负责资源申请；Cluster 模式下 AM 既申请资源、又负责启动 Driver；
4. **终端依赖**：Driver 要和 Executors 通信，Cluster 模式提交作业后可以关闭终端，Client 模式不可以。

场景选择：
- **Client**：适合作业测试，Driver 在本地、方便看日志。缺点是一台机器上多个作业各对应一个 Driver，每个 Driver 与所属 Executor 大量网络通信（心跳、结果返回），该机网络 IO/CPU/内存压力大，作业间互相影响——生产上绝对不允许。
- **Cluster**：适合生产环境，Driver 跑在 Container 里、负载均衡到各 NodeManager，不会集中网络压力。缺点是日志不能在本地实时查看，需通过 Job Web 界面看。

**【面试追问链】**
- 追问1：为什么生产环境不允许用 Client 模式？
- 追问2：Cluster 模式下 Driver 具体跑在哪？（第一个 Container 里，即 AM 进程中）
- 追问3：Client 模式下 AM 和 Driver 是什么关系？（AM 只申请资源，Driver 在客户端）

**【易错点】**
- 混淆两种模式下 AM 的职责（Client 模式 AM 不启动 Driver）；
- 只答"Driver 位置不同"，漏掉 SC 初始化时机、AM 功能、终端依赖三点拓展。

---

### 🔴 必背 3：Spark 运行时 Driver 和 Executor 之间具体怎么交互？

**【一句话答案】**
靠 Netty RPC 打底、Executor 反向注册、Driver 广播与下发 Task、Executor 心跳汇报、失败重试——本质是"包工头和干活工人"的关系。

**【展开讲解】**
按四个阶段讲：
1. **提交与资源初始化**：客户端 spark-submit → 向 ResourceManager 申请 Application，RM 分配 AM 容器 → AM/Driver 进程启动，初始化 SparkContext、DAGScheduler、TaskScheduler → Driver 向 RM 申请 Executor 资源，RM 下发 NM 启动 Executor → Executor 启动后主动**反向注册**到 Driver，上报内存、CPU 等信息（底层全靠 RPC 收发指令）。
2. **Driver 解析代码**：解析 RDD/Dataset 算子构建逻辑 DAG，遇 Shuffle 切割 Stage；DAGScheduler 由 Stage 生成 Task 集合（一个分区 = 1 个 Task）；TaskScheduler 把 Task 入队，按 FIFO/FAIR 策略分发。
3. **下发 Task 执行**：Driver 通过 RPC 把序列化 Task 以广播形式发给空闲 Executor；Executor 线程池（CPU Core 数 = 并行线程数，默认 1 task / 1 core）拿到 Task 反序列化后执行：读 HDFS/数据源、map/filter/join 计算。**Driver 只管控元数据，不传输业务数据**。
4. **回传状态与结果**：客户端输出（collect、first）时 Executor 把结果经 RPC 回传 Driver 汇总到内存；持久化到 HDFS（saveAsTable/insert）时 Task 直接写磁盘、仅上报成败状态；Task 失败则 Executor 上报异常 → Driver 重试 Task（默认最多 4 次；fetch 失败不重试 task、直接 stage 失败），更换节点重新派发。

底层通信理解版：通信基建是 **Netty 框架（封装在 RpcEnv 中）**；派发阶段结合数据本地性原则精准派发；执行阶段公共配置表/小维表由 Driver **Broadcast** 到各 Executor 本地内存，Shuffle 时 Driver 充当协调者告知去哪拉上游数据；监控容错阶段 Executor 定期发**心跳**汇报死活与进度，连续无心跳判定宕机、任务重调度，重试仍失败则 Job 失败退出并报警。

总结：**靠 Netty 打底，靠心跳保活，Driver 负责全局调度和广播，Executor 负责埋头计算和汇报。**

**【面试追问链】**
- 追问1：Driver 和 Executor 之间用什么通信？（Netty / RpcEnv 的 RPC）
- 追问2：Driver 会传输业务数据吗？（不会，只传元数据、Task 与少量结果）
- 追问3：Task 失败重试几次？什么情况不重试？（默认最多 4 次；fetch 失败直接 stage 失败不重试 task）

**【易错点】**
- 说"Driver 把数据发给 Executor"是错的，业务数据走数据源或 Executor 之间；
- collect 类算子会把结果拉回 Driver 内存，结果集大时 Driver OOM，这是常见生产坑。

---

### 🔴 必背 4：Executor 被空闲回收或 OOM kill 掉，上面的数据怎么办？任务会失败吗？

**【一句话答案】**
任务通常不会直接失败：内存数据靠 Lineage 血缘重算，持久化数据绝对安全，Shuffle 数据靠 External Shuffle Service 托管保活。

**【展开讲解】**
按数据三类分别处理：
1. **内存数据（运行中状态与 Cache）**：Executor 一死，内存中正在计算的中间结果和 cache() 的 RDD/DataFrame 瞬间丢失。Driver 发现失联后顺着 **Lineage（血缘关系）**把丢失的 Task 重新派发给健康 Executor 从头重算——拿时间换空间。
2. **Shuffle 中间数据（面试核心考点）**：默认 Shuffle 中间文件存在 Executor 所在节点本地目录，Executor 一死下游无法拉取、导致严重重算。线上开启动态资源分配（DRA）时会频繁 kill 空闲 Executor，因此**配置 YARN 并开启 DRA 时必须同时开启 External Shuffle Service（ESS）**：Shuffle 数据交由 NodeManager 上的独立进程托管，Executor 被安全 Kill 后下游仍可向 ESS 拉取已写好的数据，完全不受影响。
3. **持久化数据（Checkpoint 与外部存储）**：长链路在关键节点手动 checkpoint() 截断血缘写 HDFS，或 saveAsTextFile 写外部系统，已脱离 Spark 生命周期，所有 Executor 挂掉数据也稳如泰山。

总结：**内存数据靠血缘重算，持久化数据绝对安全，最头疼的 Shuffle 数据靠配置 ESS 外部服务保活。**

**【面试追问链】**
- 追问1：为什么开启 DRA 就必须开 ESS？
- 追问2：checkpoint 和 cache 的区别？各自解决什么问题？
- 追问3：血缘重算的代价是什么？如何降低？（重算耗时；用 checkpoint 截断血缘）

**【易错点】**
- 漏答 ESS 是本考点最大失分点；
- 答"Executor 挂了作业就失败"是错的，Spark 有容错兜底。

---

### 🔴 必背 5：Hive on Spark 和 Spark on Hive 的区别？

**【一句话答案】**
Hive on Spark：Hive 负责存储与 SQL 解析优化、Spark 负责执行；Spark on Hive：Hive 只当存储和元数据，SQL 解析、优化、执行全由 Spark 负责。

**【展开讲解】**
- **Hive on Spark**：把 MapReduce 查询引擎替换为 Spark。Hive 仍用传统 SQL 查询语言，提交 Hive 查询后由 Hive 解析生成执行计划，再把计划提交给 Spark 执行。适用于"要用 Hive SQL 查询功能、又想利用 Spark 性能优势"的场景。总结：Hive 既作为存储又负责 SQL 的解析优化，Spark 负责执行。
- **Spark on Hive（Spark SQL 模式）**：Spark 直接访问 Hive 的数据、使用 Hive 的元数据（Metastore）。底层步骤：① SparkSQL 加载 Hive 配置文件获取 Hive 元数据；② 据元数据拿到 Hive 表数据；③ 通过 SparkSQL 操作 Hive 表中的数据。Hive 只作为存储角色。
- **版本适配（加分项）**：官方公布的适配表最高到 Hive 3.0.x / master 对应 Spark 2.3.0；最新 Hive 没有适配 Spark 3.x，需要重编译 Hive 源码才能适配。因此 **Hive on Spark 在 Spark 3.x 之后已不再推荐**，Spark 版本大于 3.x 时建议选 **Spark on Hive**。

**【面试追问链】**
- 追问1：Spark 3.x 以后推荐哪种选型？为什么？
- 追问2：Spark on Hive 模式下 SQL 解析和优化是谁做的？（Spark SQL / Catalyst）
- 追问3：企业里 Hive 还剩下什么价值？（元数据管理、数仓分层存储）

**【易错点】**
- 把两者的"解析优化职责"说反是最高频错误；
- 忽略版本适配结论（Spark 3.x 后不推荐 Hive on Spark）。

---

### 🔴 必背 6：MPP 架构和大数据（分布式架构）的区别、优缺点、短板？

**【一句话答案】**
MPP 用管道化全内存执行追求极致速度，但有致命短板效应、并发瓶颈与高容错成本；分布式架构用分阶段执行加落盘容错换取吞吐与稳定，代价是延迟高、调度开销大。

**【展开讲解】**
**核心区别**：
- MPP（Presto、StarRocks）：Pipelined（管道化）执行模型 + 全内存计算，节点间对等，数据在内存中像流水线一样流向下游，追求极致的速度；
- 大数据分布式（Spark、MapReduce）：Stage-by-Stage（分阶段）执行模型 + 内存与磁盘容错，中间数据必须落盘（Shuffle），追求极高吞吐量和高容错性。
- ⚠️ 概念别理解太死：Doris 新版本中间结果也会落盘；Spark 在一个 Stage 之内也是 Pipelined 模式执行，可视为 MPP 架构的一种变种。

**MPP 优点**：① 极低延迟——数据流式处理，不等上一 Stage 全部结束，交互式查询秒级甚至毫秒级；② 内存计算——尽量不写磁盘，压榨 CPU 和内存。
**MPP 缺点/短板**：① 致命短板效应——查询切分成多个物理 Plan 分发到所有节点同时执行，某个节点慢或挂，整个查询卡住甚至 Query Failed，不具备动态调整能力，木桶短板决定整体成败；② 并发瓶颈——每个查询把所有节点 CPU/内存拉满，不支持极高并发，并发一高内存容易 OOM；③ 容错成本高——没有中间落盘，长查询跑到第 9 分钟节点挂了可能整个失败必须重跑。

**分布式/Spark 优点**：① 强大容错——RDD Lineage 与 Checkpoint，节点挂或 Task 慢（Straggler）可只重试该 Task（Speculative Execution），不必整个任务重跑；② 超大规模扩展——动辄上千台集群、PB 级数据，不怕数据倾斜导致任务崩溃，大不了跑得慢一点。
**分布式/Spark 缺点**：① 延迟高——划分 Stage、有严格 Shuffle 边界（落盘/写 Buffer），做不到真正实时流式响应；② 资源开销大——Driver 管理大量 Task，调度开销明显大于 MPP。

**【面试追问链】**
- 追问1：为什么 MPP 不支持高并发？
- 追问2：Spark 算不算 MPP？（Stage 内 Pipelined，是 MPP 的变种）
- 追问3：Presto/Doris 和 Spark 分别适合什么查询场景？

**【易错点】**
- 把两种架构说成绝对对立（Doris 落盘、Spark Stage 内流水线都是反例）；
- 短板效应只说"会失败"，说不出"木桶效应 + 无动态调整"的机制。

---

### 🟡 熟悉 7：系统地聊聊你对 Spark 优缺点的理解？

**【一句话答案】**
优势四个字"快、易、全、兼"，局限是内存依赖与调优门槛高、微批处理实时性有上限。

**【展开讲解】**
- **快**：相比基于磁盘的 MapReduce，引入内存计算与 DAG 执行引擎，中间结果缓存在内存，官方数据内存计算下比 Hadoop 快 100 倍以上，迭代算法优势极大；
- **易**：编程模型比 MR 友好，支持 Java/Scala/Python/R，提供 DataFrame 高级抽象，配合 SparkSQL 写 SQL 即可处理复杂数据；
- **全**：一栈式（One Stack to Rule Them All）理念，统一引擎包含批处理、SparkSQL 交互式查询、Spark Streaming 流处理、机器学习与图计算库，降低企业开发运维成本；
- **兼**：无缝接入 Hadoop 生态，直读 HDFS/HBase，资源调度交给 YARN，几乎无历史包袱和迁移成本。

局限：
1. 内存消耗极大、运维调优门槛高：超大规模数据或数据倾斜时容易 OOM，考验参数调优能力，后期学习曲线陡峭；
2. 不是真正的纯流式计算：Spark Streaming 底层是微批（Micro-batch），延迟通常秒级，难做到毫秒级，严苛延迟场景要切 Flink。

结论：根据具体业务场景和资源情况扬长避短。

**【面试追问链】**
- 追问1：什么场景你不会选 Spark？
- 追问2：Spark Streaming 和 Flink 的本质差异？

---

### 🟡 熟悉 8：谈谈你对 Spark 整体架构的理解？

**【一句话答案】**
自下而上四层：存储层、资源调度层、Spark Core、生态应用层；企业最典型组合是 HDFS + YARN + Spark Core / Spark SQL。

**【展开讲解】**
```text
┌──────────┬───────────────┬───────────────────┬──────────────┐
│ Spark SQL│ Spark         │  MLlib            │  GraphX      │
│          │ Streaming     │ (machine learning)│  (graph)     │
├──────────┴───────────────┴───────────────────┴──────────────┤
│                         Spark Core                          │
├──────────┬───────────────┬────────┬────────┬───────────────┤
│ 本地运行 │ 独立运行      │ Mesos  │ YARN   │ Kubernetes    │
│ 模式     │ 模式          │        │        │               │
├──────────┴───────────────┴────────┴────────┴───────────────┤
│     HDFS        Amazon S3      Hypertable     HBase    etc… │
└─────────────────────────────────────────────────────────────┘
```
1. **生态应用层**：Spark SQL（结构化数据，DataFrame/SQL 底层转化为 RDD 执行）、Spark Streaming（微批准实时流处理）、MLlib（分布式机器学习：回归、分类、聚类）、GraphX（图分析与图算法，如社交关系、风控网络）；
2. **核心引擎层**：基础抽象为 RDD，上层库最终都转化为 RDD 计算；提供任务调度、内存管理、容错机制；
3. **资源调度层**：本地开发用 Local，小型集群用 Standalone，企业生产用 YARN 或 Kubernetes；
4. **存储层**：HDFS、HBase、Amazon S3、Azure Blob 等。

**【面试追问链】**
- 追问1：上层 SQL/Streaming/MLlib/GraphX 最终靠什么执行？（RDD）

---

### 🟡 熟悉 9：Spark on YARN 核心组件的功能？

**【一句话答案】**
Driver 建作业、拆 Task、调度监控；Executor 执行 Task、管缓存与 shuffle 数据；AM 是作业专属资源代理，向 RM 申请资源并启动 Executor。

**【展开讲解】**
1. **Driver**：运行用户提交的 main() 方法并创建 SparkContext。核心职责：① 将用户程序转换为 Spark 作业（Job）；② 拆分作业为 Task 并调度到 Executor 执行；③ 负责作业监控、任务状态收集与 Web UI 显示。注意 Driver 并非单独类，而是用户提交作业的 JVM 主进程。
2. **Executor**：运行在 Container 里的 JVM 进程，负责执行 Task，是 Spark 的核心计算单元。核心功能：① 执行 Driver 下发的 Task；② 提供 BlockManager，管理 RDD 缓存和 shuffle 数据；③ 支持任务容错：某 Executor 异常时 Driver 重新调度 Task 到其他 Executor。
3. **ApplicationMaster**：Spark 部署在 YARN 上独有组件，作业专属的资源管理代理。核心功能：① 向 YARN ResourceManager 请求 CPU、内存资源；② 启动 Executor 容器并协调任务执行。AM 是独立进程，实现资源调度与作业逻辑解耦；每种计算框架在 YARN 上都有类似 AM 的实现。

**【面试追问链】**
- 追问1：Cluster 模式下 Driver 跑在哪个组件里？（AM）

---

### 🟡 熟悉 10：详细描述 Spark on YARN 的作业提交流程？（Cluster 模式）

**【一句话答案】**
提交申请 AM → RM 选节点起 AM（即 Driver）→ AM 申请资源起 Executor → Executor 反向注册 → 分发 Task 并监控汇报 → 完成后 AM 注销。

**【展开讲解】**
1. YARN Cluster 模式下任务提交后与 ResourceManager 建立通讯，发出申请启动 ApplicationMaster 的请求；
2. RM 接收 Job 后在集群选一个合适的 NodeManager，分配第一个 Container 并启动 ApplicationMaster，**此时 AM 就是 Driver**；
3. AM 启动后向 RM 申请资源，RM 在有资源的合适 NodeManager 中分配 Container；
4. AM 对指定 NodeManager 分配的 Container 发出启动 Executor 进程请求；
5. Executor 启动后向 Driver **反向注册**，全部注册完成后 Driver 开始执行 Job 任务；
6. AM 中的 SparkContext 分配 Task 给 Executor 执行，Executor 运行 Task 并向 AM 汇报状态、进度与计算结果，使 AM 掌握任务状态、失败时可重启任务；
7. 应用运行完成后，AM 向 RM 申请注销并关闭自己。

**【面试追问链】**
- 追问1：Executor 是谁启动的？（AM 通知 NodeManager 在 Container 里拉起）
- 追问2：Client 模式的提交流程和 Cluster 差在哪一步？（Driver 在客户端，AM 只申请资源）

---

### 🟡 熟悉 11：Spark 作业从提交到运行结束的通用执行流程？

**【一句话答案】**
两大阶段：资源申请（SC 初始化 → Executor 拉起并反向注册）与任务调度执行（Action 触发 DAG → DAGScheduler 切 Stage → TaskScheduler 按数据本地化派发 → Executor 执行并心跳汇报）。

**【展开讲解】**
**资源申请阶段**：
- 第一步：程序启动后在 Driver 侧创建 SparkContext 对象；
- 第二步：SparkContext 向集群资源管理器（如 YARN）申请资源，YARN 在 Container 里拉起 Executor 进程；关键动作：**Executor 启动后第一件事是主动向 Driver 的 SparkContext 反向注册**，告知资源已就位。

**任务调度执行阶段**：
- 第三步：代码运行碰到 Action 算子（数据写入或收集）时触发一个 Job，Spark 根据 RDD 依赖关系生成完整 DAG；
- 第四步：DAG 交给 DAGScheduler，按 Shuffle（宽依赖）把 DAG 切分成 Stage，每个 Stage 的任务打包成 TaskSet 交给 TaskScheduler；
- 第五步：TaskScheduler 严格遵循数据本地化原则（计算向数据移动），把 Task 派发到离数据最近的 Executor，减少网络传输；
- 最后：Executor 内部线程池执行 Task，全程与 Driver 保持心跳汇报状态和进度；所有 Task 执行完毕，Driver 向集群注销释放资源。

总体逻辑：**先拉起 Executor 注册，再通过 Action 触发 DAG 解析，最后分发 Task 落地执行。**

**【面试追问链】**
- 追问1：Stage 由谁划分、依据什么？（DAGScheduler，依据宽依赖/Shuffle）
- 追问2：TaskSet 由谁打包、由谁分发？（DAGScheduler 打包，TaskScheduler 分发）

---

### 🟡 熟悉 12：Spark 一段代码在底层如何拆解的？

**【一句话答案】**
Job 以 Action 为界、Stage 以宽依赖（Shuffle）为界、Task 以分区数衡量；DAGScheduler 做 Stage 级调度，TaskScheduler 做 Task 级调度，SchedulerBackend 对接资源系统。

**【展开讲解】**
三个概念：
- **Job**：以 Action 方法为界，遇到一个 Action 触发一个 Job；
- **Stage**：Job 的子集，以 RDD 宽依赖（Shuffle）为界，遇到 Shuffle 做一次划分；
- **Task**：Stage 的子集，以并行度（分区数）衡量，分区数是多少就有多少个 Task。

调度两路：RDD 通过 Transformation 形成血缘关系图即 DAG，Action 调用触发 Job 并调度执行；**DAGScheduler 划分 Stage 并负责 Stage 级调度**，将 Job 切分成若干 Stage、每个 Stage 打包成 TaskSet 交给 TaskScheduler；**TaskScheduler 负责 Task 级调度**，按指定策略把 TaskSet 分发到 Executor 执行；**SchedulerBackend** 有多种实现（Mesos/Yarn/Standalone），负责提供可用资源。

```text
 Job
  │    ┌─────────┐ ┌─────────┐   ┌─────────┐
  │    │ stage 1 │ │ stage 2 │   │ stage 3 │
  │    └─────────┘ └─────────┘   └─────────┘
  │        │ Stage 级划分（DAGScheduler）
  ▼
Stages  ──► DAGScheduler
  │            │
  │            │ 切分 Stage，打包成 TaskSet
  ▼            ▼
Tasks   [TaskSet] [TaskSet] [TaskSet] ──► TaskScheduler
  │                                          │
  │                                          ▼
  │                                       SchedulerBackend
  │                                ┌────────┬────────┬───────────┐
  │                                │ Mesos  │  Yarn  │ Standalone│
  │                                └────────┴────────┴───────────┘
  ▼
┌──────────────────┬──────────────────┬──────────────────┐
│  Executor1       │  Executor3       │  Executor2       │
│  Executor4       │  Executor5       │  Executor6       │
└──────────────────┴──────────────────┴──────────────────┘
```

**【面试追问链】**
- 追问1：Task 数量由什么决定？（分区数）
- 追问2：ResultStage / ShuffleMapStage 分别对应哪种 Task？（ResultTask / ShuffleMapTask）

---

### 🟡 熟悉 13：Spark 任务底层 task 的调度原则，task 是如何调度的？

**【一句话答案】**
数据本地性优先（PROCESS_LOCAL→NODE_LOCAL→RACK_LOCAL），FIFO/FAIR 配合 DRA 动态调配资源，推测执行与黑名单兜底长尾。

**【展开讲解】**
三大核心策略：
1. **数据本地性优先（Data Locality）**："移动数据不如移动计算"。优先把 Task 派到离数据最近的 Executor，优先级梯度：PROCESS_LOCAL（数据在当前进程内存）> NODE_LOCAL（同节点磁盘）> RACK_LOCAL（同机架）。跑海量订单宽表时调度器默认等 3 秒（`spark.locality.wait`），等不到最优节点才降级跨节点拉数据。
2. **集群调度模式与资源分配**：默认 FIFO（先进先出）；多业务线共享的 YARN 集群里纯 FIFO 会让超大任务占满资源、小任务饿死，可按需切 FAIR（公平调度）配置资源池权重均衡分配；配合动态资源分配（DRA）实时感知 Executor 空闲负荷，动态向 YARN 申请或释放资源，削峰填谷。
3. **兜底机制：推测执行与黑名单**：物理节点性能参差不齐，某 Task 因节点磁盘老化/网络卡顿拖慢大盘时，推测执行（Speculative Execution）在健康节点启动同样的备份任务，谁先跑完用谁的结果；某节点连续让 Task 失败则被拉黑，避免后续任务继续掉坑。

本质：**尽最大努力让计算靠近数据，在公平的前提下动态榨取资源，并用推测执行来砍掉长尾任务。**

**【面试追问链】**
- 追问1：spark.locality.wait 默认值？等不到会怎样？
- 追问2：什么场景从 FIFO 切 FAIR？
- 追问3：推测执行会不会浪费资源？如何权衡？

---

### 🟡 熟悉 14：Spark 运行时什么时候用内存，什么时候必须用磁盘？

**【一句话答案】**
缓存与广播内存主力；计算执行内存优先、溢写磁盘兜底；Shuffle 落盘与 checkpoint 持久化是磁盘主导的容错边界。

**【展开讲解】**
三个业务视角：
1. **缓存加速与广播**：cache()/persist() 把高复用 RDD/DataFrame 放内存待命；极小字典表/维表 Broadcast 后全量存各 Executor 内存，砍掉网络传输。除非主动设 MEMORY_AND_DISK 且内存真塞不下，否则死磕内存。
2. **计算执行阶段**：复杂聚合（reduceByKey、窗口函数）在 Execution 内存开辟空间（底层 HashMap）暂存中间结果；数据倾斜或宽表过大撑爆 Execution 内存时，多余中间数据 Spill（溢写）到本地磁盘——磁盘是防 OOM 宕机的救火队员。
3. **容错流转场景**：Shuffle 阶段 Map 端输出必须先落本地磁盘（下游拉取前的容错铁律，堆外内存优化只缓解压力不改铁律）；血缘链路特别长时在关键节点 checkpoint()，数据雷打不动写入 HDFS 等分布式磁盘做最安全持久化。

加上最基础的 I/O：从 HDFS 读源数据、写出结果文件都是磁盘操作。

总结：**内存是用来冲锋陷阵提速度的，磁盘是用来兜底防爆和划定容错边界的。**

**【面试追问链】**
- 追问1：Shuffle 为什么必须落盘？
- 追问2：Spill 和 Checkpoint 的区别？

---

### 🟡 熟悉 15：如何深入理解 Spark 是基于内存计算的？

**【一句话答案】**
算子结果可缓存内存、Stage 内 Pipeline 执行不落盘、迭代器逐条拉取不全量进内存——三点让磁盘极少参与，故称"基于内存的计算"。

**【展开讲解】**
所有计算都基于内存（CPU 数据来自内存），Spark 区别于 MR 的三点理由：
1. **结果缓存**：RDD 某算子结果可直接缓存内存，后续操作再用到时无需重算、直接取缓存（如统计人口平均身高的例子），减少 IO、网络传输与重算代价，对 Shuffle 后的数据集缓存尤其显著提高速度；
2. **Pipeline 执行策略**：MR 解决复杂问题需多个 job 协同、中间结果大量落盘换入换出；Spark 支持 DAG 与丰富算子，一个 DAG 解决复杂问题，除 shuffle 外数据都通过内存传递，Stage 内部各操作 Pipeline 执行完成，减少大量中间结果磁盘 IO；
3. **迭代器模式**：内存有限无法支撑过大数据量，Spark 每个算子不把全量数据拉进内存，小数据集也不全量拉取，而是迭代器一条一条拉取，内存很小也能处理大数据集，不需要磁盘参与、也不会在算子层面造成 OOM（开发者使用不当如 mapPartition 造成的 OOM 除外）。

正是这三点基本基于内存提效、尽可能减少磁盘参与，故称 **Spark 是基于内存的计算，MapReduce 是基于磁盘的计算**。

**【面试追问链】**
- 追问1：基于内存计算是不是把全量数据加载到内存？

---

### ⚪ 了解 16：数据从 Hive 迁移到 SparkSQL 会遇到哪些兼容性问题？

**【核心结论】**
SparkSQL 语法默认与 HiveSQL 基本兼容但**并非完全兼容**（`spark.sql.ansi.enabled=true` 时改用 ANSI SQL 方言）。常见差异：① SparkSQL 不支持 boolean 和 int 类型比较（Hive 可以）；② 自研 Hive UDF 无法直接运行，需重写 Spark UDF；③ 数值字符串转 int 超上限时转成 NULL，再与 int 比较恒不成立；④ struct 返回列名不同：HiveSQL 返回 col1、col2，SparkSQL 返回真实列名；⑤ insert overwrite 生成文件名不同：SparkSQL 为 `part-xxx`、HiveSQL 为 `00000_0`，且 SparkSQL 可能多生成 `_SUCCESS` 文件。

---

### ⚪ 了解 17：Spark 有几种部署方式？各自使用场景？

**【核心结论】**
五种：① **Spark on YARN** 是生产绝对主力（国内基座多为 Hadoop 自带 YARN，运维成本最低）；其中开发测试用 **Client 模式**（控制台实时看日志方便调试），生产上线（跑批报表、数仓 ETL）全部切 **Cluster 模式**（Driver 跑集群节点，避免本地客户端单点故障）；② **Local 模式**：IDEA 里本地快速跑通算子逻辑、做单元测试；③ **Standalone 模式**：纯 Python 数据分析或脱离 Hadoop 体系时使用；典型场景是架构选型时与 Impala、Trino 做性能 PK，搭 Standalone 集群排除 YARN 调度干扰做基准测试；④ **Spark on K8s**：云原生趋势，Spark 3.0 起支持成熟，存算分离新架构的方向；⑤ **Mesos**：国内基本淘汰，无需关注。一句话：**日常开发用 Local，生产主力跑 YARN**。

---

### ⚪ 了解 18：Spark 中 driver 怎么分配资源给 executor？

**【核心结论】**
该问法不严谨：Driver 不直接"握住"资源，而是通过 **Driver（调度层）与 Cluster Manager（YARN/K8s/Standalone）之间的交互协议**申请资源。决定性参数：`--executor-cores`（每个 Executor 并行 Task 数）、`--executor-memory`（堆内存大小）、DRA（决定启动多少 Executor）。YARN 流程：① Driver 通过 AM 向 RM 申请启动 Executor 的 Container；② YARN 按"公平调度 + 数据本地化"决定在哪些节点分配 Container；③ Container 里拉起 Executor，经 RpcEndpoint 反向注册；④ Driver 的 TaskScheduler 纳管全部 Executor 及其 Core 数。

---

### ⚪ 了解 19：Hive 底层默认是什么执行引擎？它可以跑 Spark 吗？

**【核心结论】**
三代演进：① **MapReduce**（最老牌默认，极稳定适合大吞吐兜底跑批，但复杂 SQL 拆成多个 MR 任务疯狂落盘、太慢，已边缘化）；② **Tez**（很多发行版默认 `hive.execution.engine=tez`，引入真正 DAG 架构，合并多个 MR 阶段、中间结果内存传递，是常规数仓跑批主力）；③ **Hive on Spark**（`hive.execution.engine=spark`）。实战补充：企业里单纯配 Hive on Spark 的人越来越少，主流是**反向操作——直接用 Spark SQL 读 Hive Metastore**，因为 Catalyst 优化器远强于 Hive 解析器，相当于架空 Hive 计算层、只把 Hive 当元数据管理。选型：MR 适合稳定批处理，Tez 适合优化 DAG 任务，Spark 适合高性能场景。

---

### ⚪ 了解 20：Hive on Spark 底层怎么运行？和默认 MapReduce 的区别？

**【核心结论】**
前半段流程完全一样、由 Hive 主导：编译器（Driver）用 Antlr 做词法语法解析 → AST → 逻辑执行计划（OperatorTree），并顺带做谓词下推、合并多余 Shuffle 等优化。分水岭在最后一步**生成物理执行计划**：MR 模式把逻辑树死板翻译成多个独立 MR Job 丢给 YARN，每阶段强制落盘；Hive on Spark 模式通过内部 **SparkCompiler 把操作树直接翻译成 Spark 的 DAG**，交给 Spark 核心引擎跑，中间结果在内存流转。总结：SQL 的词法解析、语法树构建和逻辑优化全是 Hive 的事，只是最后执行时把 MapReduce 引擎替换成了基于内存计算的 Spark。

---

### ⚪ 了解 21：你了解过 Spark 的源码吗？（框架层面 / 算子层面）

**【核心结论】**
框架层面以 Stage 划分为例：DAGScheduler 根据 finalRDD 逆推所有依赖 RDD，遇窄依赖（NarrowDependency）合并进当前 Stage、遇宽依赖（ShuffleDependency）开启新 Stage（`getMissingParentStages`）；划分后 `submitMissingTasks` 计算待计算分区、计算最佳位置（getPreferredLocs）、把分区映射为 ShuffleMapTask / ResultTask 并封装 TaskSet 提交给 TaskScheduler。关键链路：DAGScheduler（谋士，划 Stage）→ TaskScheduler（资源计算、映射 TaskSet、提交）→ SchedulerBackend（对接 executor）；DAGSchedulerEventProcessLoop 是 DAG 调度的主事件循环（内部队列）。

```scala
private def getMissingParentStages(stage: Stage): List[Stage] = {
  val missing = new HashSet[Stage]
  val visited = new HashSet[RDD[_]]
  val waitingForVisit = new ArrayStack[RDD[_]]
  def visit(rdd: RDD[_]) {
    if (!visited(rdd)) {
      visited += rdd
      val rddHasUncachedPartitions = getCacheLocs(rdd).contains(Nil)
      if (rddHasUncachedPartitions) {
        for (dep <- rdd.dependencies) {
          dep match {
            case shufDep: ShuffleDependency[_, _, _] =>
              val mapStage = getOrCreateShuffleMapStage(shufDep, stage.firstJobId)
              if (!mapStage.isAvailable) {
                missing += mapStage
              }
            case narrowDep: NarrowDependency[_] =>
              waitingForVisit.push(narrowDep.rdd)
          }
        }
      }
    }
  }
  waitingForVisit.push(stage.rdd)
  while (waitingForVisit.nonEmpty) {
    visit(waitingForVisit.pop())
  }
  missing.toList
}
```

算子层面以 distinct 为例：很多人以为 distinct 一定产生 shuffle，源码里有模式匹配两个分支——匹配 `case Some(_) if numPartitions == partitions.length`（**存在分区器且分区数与父 RDD 一致**）时走 `mapPartitions`，**不产生 shuffle**；其他情况走 `map(x => (x, null)).reduceByKey(...)`，**产生 shuffle**。

```scala
def distinct(numPartitions: Int)(implicit ord: Ordering[T] = null): RDD[T] = withScope {
  def removeDuplicatesInPartition(partition: Iterator[T]): Iterator[T] = {
    val map = new ExternalAppendOnlyMap[T, Null, Null](
      createCombiner = _ => null,
      mergeValue = (a, b) => a,
      mergeCombiners = (a, b) => a)
    map.insertAll(partition.map(_ -> null))
    map.iterator.map(_._1)
  }
  partitioner match {
    case Some(_) if numPartitions == partitions.length =>
      mapPartitions(removeDuplicatesInPartition, preservesPartitioning = true)
    case _ => map(x => (x, null)).reduceByKey((x, _) => x, numPartitions).map(_._1)
  }
}
```

总结关键字：逆推、finalRDD、ResultStage、ShuffleMapStage、ShuffleMapTask、ResultTask、ShuffleDependency、NarrowDependency、DAGScheduler、TaskScheduler、SchedulerBackend、DAGSchedulerEventProcessLoop。

---

## ✅ 自测清单

> 进度：0/21（✅ 0 / 🟨 0 / ⬜ 21）｜ 最近复习：— ｜ 待攻克：0

复习完本文档后，盖住上面内容，逐条口述自测，然后更新下表的状态列。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
|---|---|---|---|---|---|
| 1 | 为什么 Spark 比 Hadoop 快？ | 必背 | ⬜ | — | 未复习 |
| 2 | Spark Client 模式和 Cluster 模式的区别是什么？ | 必背 | ⬜ | — | 未复习 |
| 3 | Spark 运行时 Driver 和 Executor 之间具体怎么交互？ | 必背 | ⬜ | — | 未复习 |
| 4 | Executor 被空闲回收或 OOM kill，上面的数据怎么办？任务会失败吗？ | 必背 | ⬜ | — | 未复习 |
| 5 | Hive on Spark 和 Spark on Hive 的区别？ | 必背 | ⬜ | — | 未复习 |
| 6 | MPP 架构和大数据分布式架构的区别、优缺点与短板？ | 必背 | ⬜ | — | 未复习 |
| 7 | 系统地聊聊你对 Spark 优缺点的理解？ | 熟悉 | ⬜ | — | 未复习 |
| 8 | 谈谈你对 Spark 整体架构的理解？ | 熟悉 | ⬜ | — | 未复习 |
| 9 | Spark on YARN 核心组件（Driver/Executor/AM）的功能？ | 熟悉 | ⬜ | — | 未复习 |
| 10 | 详细描述 Spark on YARN 的作业提交流程？ | 熟悉 | ⬜ | — | 未复习 |
| 11 | Spark 作业从提交到运行结束的通用执行流程？ | 熟悉 | ⬜ | — | 未复习 |
| 12 | Spark 一段代码在底层如何拆解（Job/Stage/Task）？ | 熟悉 | ⬜ | — | 未复习 |
| 13 | Spark 任务底层 task 的调度原则，task 是如何调度的？ | 熟悉 | ⬜ | — | 未复习 |
| 14 | Spark 运行时什么时候用内存，什么时候必须用磁盘？ | 熟悉 | ⬜ | — | 未复习 |
| 15 | 如何深入理解 Spark 是基于内存计算的？ | 熟悉 | ⬜ | — | 未复习 |
| 16 | 数据从 Hive 迁移到 SparkSQL 会遇到哪些兼容性问题？ | 了解 | ⬜ | — | 未复习 |
| 17 | Spark 有几种部署方式？不同的部署方式使用场景？ | 了解 | ⬜ | — | 未复习 |
| 18 | Spark 中 driver 怎么分配资源给 executor？ | 了解 | ⬜ | — | 未复习 |
| 19 | Hive 底层默认是什么执行引擎？它可以跑 Spark 吗？ | 了解 | ⬜ | — | 未复习 |
| 20 | Hive on Spark 底层怎么运行？和默认 MapReduce 的区别？ | 了解 | ⬜ | — | 未复习 |
| 21 | Spark 源码：框架层面（Stage 划分）与算子层面（distinct）？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：逐条盖住答案口述，讲完回头看，把 ⬜ 替换成 🟨 或 ✅；「最近复习」填当天日期，「卡在哪」只写半句话（如"忘了 Storage 不能主动抢"）。
> ② 今天该复习什么：只看「状态不是 ✅ 且 最近复习超过 7 天」的行——这就是间隔重复。
> ③ 第二轮不要重置：只改状态 / 最近复习 / 卡在哪三列，不删行、不重排、**不加列**；**「卡在哪」列一定要留着**，那是上一轮的战果，面试前 10 分钟你只能看这一列。
> ④ 错题本：凡标成 🟨 或 ⬜ 的必背点（1~6 号），抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说「统计本文档自测清单里三种符号各多少个，更新进度快照行」即可。

---

## 📝 我的笔记

> 这一节只写**只有你写得出来**的东西：你线上的参数、你踩过的坑、你被追问卡壳的地方。技术原理谁都能背，项目细节编不出来。

#### 2026-11-24 · deploy-mode 与线上提交

我线上提交脚本用的 `--deploy-mode` 是____，原因是____；查任务进度我习惯用的命令是____（如 `yarn application -list` / `spark-history-server`）；本地调试时我会临时切成____模式，因为____；切换模式时踩过的坑是____（如 cluster 模式下 `--files` 必须写绝对路径）。

#### 2026-11-24 · Client vs Cluster 的真实取舍

我们调度平台是____（DolphinScheduler/Azkaban/自研），它容器化了吗：____；如果是，client 模式的 Driver 会不会被容器销毁带走：____；我有没有因为 client 模式把提交机内存打满过：____，那次之后我改成了____。

#### 2026-11-24 · YARN 提交与资源分配

我线上 `--num-executors` 配____、`--executor-memory` 配____G、`--executor-cores` 配____；这套组合是默认还是调优后的：____；调优前作业耗时____，调优后____；Driver 资源我一般给____G，给小的话出过什么问题：____。

#### 2026-11-24 · 血缘与慢作业定位

我最近一次追 RDD 血缘 / 看 DAG 的作业是____；排查慢作业时我先看的瓶颈 Stage 类型是____（shuffle / 读 / 写），当时是用____发现的（Spark UI / 日志 / 数仓平台）。

#### 面试回顾

这个主题被面试官问过吗？____；我当时的回答____；卡壳在____。

#### 关联对比

本知识库里可以和本文对照的文档是____（如 09-03 Spark Core 的血缘容错 vs 本文的执行流程、09-05 Spark-Shuffle vs 本文的 Task 调度）。

---

## 🔗 关联文档

- 上游基础：待补充（09-00 Scala及Spark面试说明，待建）
- 下游深入：09-03 Spark Core核心原理-RDD血缘容错与OOM
- 被追问延伸：09-05 Spark-Shuffle（待建）、09-06 Spark内存模型（待建）
