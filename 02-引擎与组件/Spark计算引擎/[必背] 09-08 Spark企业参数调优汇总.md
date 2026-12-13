# [必背] 09-08 Spark企业参数调优汇总

## 📌 一句话总览

> 本文档是 Spark 企业级参数调优的汇总背诵篇：按"资源规格（Driver / Executor 内存与核数）→ 统一内存池与堆外 → 网络稳定性 → Shuffle 与分区并行度 → 广播 / AQE / DPP → 动态资源、推测执行、黑名单、本地化 → 大厂定制参数"逐层展开，每个参数都给默认值、调优方向与企业实战值。
>
> 面试里问法集中在"你们 Executor 内存和核数怎么配""OOM 怎么调""AQE 那几个参数干什么""DRA 为什么要配 ESS"，被追问时往往顺着某个参数深挖到默认值和反转条件。
>
> 考察频率 ★★★★★ ｜ 必背点数 8/15 ｜ 建议时长 59min

---

## 🗺️ 知识地图

```text
Spark 企业参数调优汇总
├── 一、资源规格与内存模型（给多少）
│   ├── Driver 内存、堆外、核数与结果集限制（必背）← 高频追问
│   ├── Executor 内存规格与核数配比（必背）
│   └── 统一内存池与堆外内存（必背）
├── 二、网络稳定性（不因超时挂掉）
│   └── 网络超时与 RPC 消息上限（必背）
├── 三、Shuffle 与并行度（跑得快）
│   ├── Shuffle 读写四个核心参数（熟悉）
│   └── 分区数与并行度控制（必背）← 高频追问
├── 四、数据倾斜与执行优化（少扫少搬）
│   ├── 广播变量与广播阈值（必背）← 高频追问
│   ├── AQE 三大特性参数集（必背）← 高频追问
│   └── DPP 动态分区裁剪参数（熟悉）
├── 五、调度与容错（稳得住）
│   ├── DRA 动态资源分配十个参数（必背）
│   ├── 推测执行四个参数（熟悉）
│   ├── 黑名单机制五个参数（熟悉）
│   ├── 本地化级别与四个等待参数（熟悉）
│   └── Task 失败重试 spark.task.maxFailures（了解）
└── 六、企业定制化
    └── 字节跳动 Dorado 定制参数（熟悉）
```

---

## 📖 核心内容

### 🔴 必背 1：Driver 内存和核数相关参数怎么配？（原文第 1 节）

**【一句话答案】**
Driver 侧四个抓手：`spark.driver.memory` 设 Driver JVM 堆内存上限；`spark.driver.memoryOverhead` 给堆外内存（不足会被 YARN 以 Cglimit 从外部 kill 掉 Driver）；`--driver-cores` 控 Driver 的并发处理能力；`spark.driver.maxResultSize` 限制从所有 Executor 收集回 Driver 的结果大小。生产上简单 ETL 给 4-8GB、复杂 SQL 给 8-16GB，堆外按堆内存 15%-20% 取，核数 2-4 覆盖多数作业。

**【展开讲解】**

**1、`spark.driver.memory`（Driver JVM 堆内存总大小）**

| 作业类型 | 推荐 Driver 内存 | 关键考虑因素 |
| --- | --- | --- |
| 简单 ETL 批处理 | 4-8GB | 元数据管理、广播小表 |
| 复杂 SQL 查询 | 8-16GB | 查询计划优化、大量元数据 |

大厂实战：字节跳动 Dorado 平台 Driver 端默认内存 20G，快手 Spark 任务 Driver 端默认 25G。内存使用率较高或 Full GC 严重时可适当增加 Driver 内存；反之也可根据需求减小，降低资源开销。

**2、`spark.driver.memoryOverhead`（Driver 堆外内存大小）**

堆外不足时可能触发 YARN 的 Cglimit 限制从外部 kill 掉 Driver 进程。

| Driver 堆内存 | 默认 Overhead 比例 | 生产推荐范围 | 典型生产值 | 适用场景 |
| --- | --- | --- | --- | --- |
| 1-2GB | 15% | 200-500MB | 384MB | 测试/开发环境 |
| 4GB | 18% | 512MB-1GB | 768MB | 小型 ETL 作业 |
| 8GB | 20% | 1-2GB | 1.5GB | 中型生产作业 |
| 16GB | 20% | 2-4GB | 3GB | 复杂 SQL/流处理 |

**3、Driver 核数（`--driver-cores`）**：设置 Driver 进程可用的 CPU 核心数量，控制 Driver 的并发处理能力。

| 场景 | 推荐核心数 | 理由 |
| --- | --- | --- |
| 轻量级作业 | 1-2 核 | 简单 ETL、小规模数据处理 |
| 中等规模作业 | 2-4 核 | 多数生产作业，处理百 GB 级数据 |
| 重度作业 | 4-8 核 | 复杂 SQL、机器学习、流处理作业 |
| 交互式查询 | 4-8 核 | 需要快速响应用户查询 |

大厂实战：Dorado 平台 Driver 端默认 core 是 4，快手 Driver 端默认 core 是 5。

**4、`spark.driver.maxResultSize`（collect 回传结果上限）**：专门限制从所有 Executor 收集回 Driver 的结果数据的大小，防止一次 collect 拉太多数据把 Driver 撑爆；即使总内存还有很多，单次结果太大也会触发错误。

- 场景一（Driver 处理逻辑重、很少拉大量结果）：主要调 `--driver-memory`；`spark.driver.maxResultSize` 保持默认或设一个较小值作安全护栏。
- 场景二（要拉一个很大的结果集到本地）：必须调大 `spark.driver.maxResultSize`，使其大于要拉取数据的序列化后大小；同时相应调大 `--driver-memory`，因为拉回来的数据要占 Driver 总内存。
- 二者关联：结果内存包含在总内存里，所以 `maxResultSize` 不能超过 `--driver-memory`。
- 局限：参数本意是用序列化结果大小保护 Driver，但实际累计值超过阈值任务就直接失败，与内存不足导致失败效果一样，实际并没有起到保护作用。

**【面试追问链】**
- 追问1：Driver 内存和 maxResultSize 什么关系？（结果内存算在 Driver 总内存内，maxResultSize 不能超过 --driver-memory）
- 追问2：collect 报错该调哪个？（调大 maxResultSize，同时相应调大 driver-memory）
- 追问3：Driver 堆外为什么要单独配？（不足会触发 YARN Cglimit 从外部 kill 掉 Driver 进程）

**【易错点】**
- 把 `spark.driver.maxResultSize` 说成"防止 Driver OOM 的护栏"——原文明确它超阈值即任务失败，实际没起到保护作用。
- 只配 `--driver-memory` 不配堆外，Driver 仍可能被 Cglimit kill；也容易把 `spark.driver.memory` 与 `spark.executor.memoryOverhead` 记混。

---

### 🔴 必背 2：Executor 内存规格与核数配比怎么定？（原文第 2 节）

**【一句话答案】**
`--executor-memory` 最终落到 Executor JVM 的 Heap（对应 Xmx 和 Xms），`--executor-cores` 决定单 Executor 并行 Task 数（默认一核一 Task），`--num-executors` 决定 Executor 个数（现在一般用得少，因为多数公司开 DRA）。配比标准是 memory:cores 在 1:2 到 1:4 之间，两条硬约束：Executor 内存最好不超过 64GB（否则易长时间 Full GC）、不低于 4GB（否则频繁 Spill）。

**【展开讲解】**

**1、`--executor-memory`**：几乎所有运行时性能相关的内容都或多或少间接和内存大小相关；理论上多多益善，但受机器配置、运行环境、资源共享、JVM GC 效率影响，需要设合理值。多大算合理要看实际情况。

| 场景分类 | 数据规模 | 作业类型 | Executor 内存 | 核心数 | Overhead | 分区数 | 关键优化点 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 小规模测试 | ≤100GB | 开发测试 | 4GB | 2 | 1GB | 50-100 | 快速启动，低资源消耗 |
| ETL 批处理 | 100GB-1TB | 数据清洗 | 8GB | 4 | 2GB | 200-400 | 避免 Spill，I/O 优化 |
| 大规模批处理 | 1TB-10TB | 数据加工 | 12GB | 4 | 3GB | 400-800 | 内存优化，GC 调优 |
| 超大规模 | >10TB | 全量计算 | 16-24GB | 4-8 | 4-6GB | 800-2000 | 分而治之，动态分配 |
| 交互式查询 | 任意 | Notebook | 8-16GB | 4-8 | 2-4GB | 100-200 | 快速响应，结果收集 |

| 集群类型 | 节点配置 | Executor 内存 | 核心数 | Overhead | Executor/节点 | 推荐理由 |
| --- | --- | --- | --- | --- | --- | --- |
| 小规模集群 | 8核32GB | 4-8GB | 2-4 | 1-2GB | 2-4 | 资源受限，避免 OOM |
| 中等集群 | 16核64GB | 8-12GB | 4 | 2-3GB | 3-4 | 黄金比例，通用性好 |
| 大规模集群 | 32核128GB | 12-16GB | 4-8 | 3-4GB | 4-6 | 高并发，高吞吐 |
| 超大规模 | 64核256GB | 16-24GB | 4-8 | 4-6GB | 6-8 | 分而治之，避免大 GC |

一线大厂实战配置：

| 公司 | 场景 | Executor 内存 | 核心数 | Overhead | 核心优化技术 |
| --- | --- | --- | --- | --- | --- |
| 字节跳动 | 推荐系统 | 15G-25G | 5-7 | 2-3GB | CPU 超发，动态 Overhead |
| 腾讯 | 广告计算 | 12-16GB | 4-5 | 3-4GB | 小 Executor 策略，高 Overhead |
| 阿里 | 电商分析 | 16GB | 4 | 4GB | 1:4 比例，AQE 深度优化 |
| 美团 | 实时风控 | 8GB | 4 | 2GB | 流批一体，状态管理 |
| 拼多多 | 用户画像 | 12GB | 4 | 3GB | 列存优化，向量化计算 |
| 京东 | 物流调度 | 16GB | 4 | 4GB | 动态资源分配，混合部署 |

**2、`--executor-cores`**：每个 Executor 所能支持的 Task 并行数量取决于其 CPU Core 数量，通过 `--executor-cores 2` 配置，2 即每个 Executor 运行的核数、也是最大并行 Task 数。标准是 memory:cores 一般建议在 1:2 或 1:4 之间。

| 公司 | 核心-内存比例 | 理论依据 | 适用场景 |
| --- | --- | --- | --- |
| 阿里 | 1:4（4GB/核心） | 平衡计算与内存 | 通用批处理 |
| 腾讯 | 1:3（3GB/核心） | 偏向计算密集型 | 流处理、实时计算 |
| 字节跳动 | 1:5（5GB/核心） | 偏向内存密集型 | 机器学习、图计算 |
| 美团 | 1:2.5（2.5GB/核心） | 成本优化型 | ETL、数据清洗 |

核心数过多 → 每个任务内存不足 → 频繁 Spill；核心数过少 → 内存浪费 → 资源利用率低。核心设置不当会带来三类问题：

```text
问题1：CPU 利用率过低（< 50%）
原因分析：1. 核心数设置过多，任务数不足 2. I/O 等待时间过长 3. 数据倾斜导致部分核心闲置
解决方案：1. 减少 executor-cores，提高单个任务资源 2. 优化数据本地性，减少网络传输 3. 使用 AQE 自动优化数据倾斜

问题2：频繁 Full GC
原因分析：1. 核心数过多，每个任务内存不足 2. 对象创建频繁，生命周期短 3. 大对象分配导致内存碎片
解决方案：1. 减少 executor-cores，增加单个任务内存 2. 使用堆外内存存储大对象 3. 调整 GC 策略为 G1GC

问题3：长尾任务严重
原因分析：1. 数据分布不均匀 2. 核心数过多，放大了倾斜效应 3. 某些任务处理逻辑复杂
解决方案：1. 减少 executor-cores，降低并发竞争 2. 使用 repartition 或自定义分区器 3. 开启 AQE 的倾斜处理功能
```

**3、JVM 参数 `spark.executor.extraJavaOptions`（GC 策略在这里下发）**：默认值原文未给出（待补充）。如上面"频繁 Full GC"的解决方案就是调整 GC 策略为 G1GC，落地方式即通过该参数传入 JVM 参数。原文大内存集群 GC 优化案例（问题：Executor 因 GC 暂停导致心跳超时；背景：512G 内存，Parquet 格式数据处理）的优化方案是先调 `spark.network.timeout=900s`、`spark.executor.heartbeatInterval=60s`，再配合 JVM 调优：

```text
spark.executor.extraJavaOptions="-XX:+UseG1GC \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:ConcGCThreads=4 \
  -XX:MaxGCPauseMillis=200"
```

**4、`--num-executors`**：设置有多少个 Executor，现在一般用得比较少，因为一般公司基本都开启 DRA 属性，由动态资源分配自己扩缩容。

**【面试追问链】**
- 追问1：Executor 内存能不能直接给到 100GB？（不建议，最好不超过 64GB，否则可能长时间 Full GC）
- 追问2：memory 和 cores 的推荐比例？（1:2 到 1:4，阿里 1:4、腾讯 1:3、字节 1:5、美团 1:2.5）
- 追问3：为什么 `--num-executors` 现在少用了？（生产中普遍开 DRA，由动态分配控制 Executor 数量）

**【易错点】**
- 认为 Executor 内存"越多越好"，忽略上限 64GB（长时间 Full GC）与下限 4GB（频繁 Spill）这两条硬约束。
- 把 `--executor-cores` 说成 Executor 个数（那是 `--num-executors`）；写配置时又把 memory:cores 的 1:4 记反成 4:1。

---

### 🔴 必背 3：统一内存池与堆外内存相关参数怎么配？（原文第 2 节）

**【一句话答案】**
`spark.memory.offHeap.enabled`（默认 false）打开堆外、`spark.memory.offHeap.size`（单位字节）定堆外大小，服务 Tungsten；`spark.executor.memoryOverhead` 默认 `max(0.1 * executorMemory, 384)M`，兜 Netty 等直接内存；`spark.memory.fraction` 默认 0.6，决定统一内存池大小 =（堆内存 − 预留内存）× fraction；`spark.memory.storageFraction` 默认 0.5，只是存储与执行的初始边界。调大 fraction 偏向缓存与执行，调小 fraction 反而能缓解用户内存 OOM。

**【展开讲解】**

**1、`spark.memory.offHeap.enabled` / `spark.memory.offHeap.size`**：支持 Tungsten 项目（提升内存与 CPU 利用率、逼近硬件极限）。参数默认关闭，`offHeap.enabled` 默认 false，开启后可用 `offHeap.size` 设置堆外内存大小，单位是字节。推荐场景：Executor 内存 > 32GB 且 GC 成为瓶颈时堆外占 20%-40%；缓存密集、堆内 GC 频繁时用堆外存缓存数据。大厂实践：字节跳动推荐系统因 GC 暂停影响推荐延迟，关闭改参数后改为开启并设 6GB，GC 暂停减少 80%、P99 延迟降低 40%；阿里云 MaxCompute 大内存作业设 12GB 应对大规模 Join、Sort，Full GC 从每小时 10 次降至 1 次。

```properties
# 中等规模作业
spark.executor.memory=16g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=4g  # 25%比例

# 大规模作业
spark.executor.memory=32g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=12g # 37.5%比例
```

**2、`spark.executor.memoryOverhead`**：YARN、K8s 部署模式下 Container 预留的堆外内存，用于创建 Java Object 的额外开销、Native 方法调用、线程栈、NIO Buffer 等（如 Shuffle 部分用 Netty，会申请 PooledByteBufAllocator 堆外缓存），很多地方也称"直接内存"。取值默认 `max(0.1 * executorMemory, 384)M`。Spark 2.3 前叫 `spark.yarn.executor.memoryOverhead`，该参数尚未完全废弃：若未配新参数但配了旧参数，会取旧参数值并给出警告。按作业类型推荐：轻量 ETL 4-8GB 给 512MB-1GB（10%-15%）；通用批处理 8-16GB 给 1-2GB；大规模 Shuffle 16-32GB 给 3-6GB（15%-20%）。大厂：阿里 MaxCompute 新作业用 15% 固定比例、跑后按峰值调整，Container 被杀频率 < 0.1%；字节推荐系统批处理配 15%-20%。常见问题：`Container killed by YARN for exceeding memory limits` → 立即增加 memoryOverhead 20%-50%；Overhead 使用率持续过低（<30%）→ 适当减少以节约资源。

**3、`spark.memory.fraction`**：统一内存管理的核心参数，定义 Executor 堆内用于计算和缓存的内存比例，默认 0.6。提高后统一内存池更大：缓存容量增大、命中率提高、减少磁盘 I/O；执行内存增加，对 Join、GroupBy、Shuffle 效果明显。三个关联 spill 参数：

- `spark.shuffle.spill.numElementsForceSpillThreshold`：在 shuffle、smj、aggr、windows、cartesian 中指定每计算 n 条数据强制 spill，默认不设置（内存 Pool 不足时自动 Spill），内存不足场景可用来增强稳定性；window / smj / cartesian 中分别等同于 `spark.sql.windowExec.buffer.spill.threshold`、`spark.sql.sortMergeJoinExec.buffer.spill.threshold`、`spark.sql.cartesianProductExec.buffer.spill.threshold`。
- `spark.sql.sortMergeJoinExec.buffer.in.memory.threshold`：SortMergeJoin 中一侧 key match 另一侧条数非常多时判断是否 Spill，默认值非常大（match 数据全用内存），特殊场景可能 OOM。
- `spark.shuffle.spill.diskWriteBufferSize`：spill 写盘过程中 SpillWriter 内部 buffer，合并小记录提升效率；溢写次数非常多时可适当调小以提升稳定性，默认 1024*1024。

按作业类型推荐 fraction：ETL 批处理 0.6-0.7、SQL 分析 0.6-0.7、交互式查询 0.7-0.8；缓存密集型 0.7-0.8、计算密集型 0.6-0.7、混合型默认 0.6、特殊场景针对性调整。大厂策略：

```text
阿里巴巴 MaxCompute：
  - OLAP查询：fraction=0.7，存储比例=0.6
  - ETL作业：fraction=0.65，存储比例=0.5
  - 机器学习：fraction=0.75，存储比例=0.7
字节跳动推荐系统：
  - 实时训练：fraction=0.7，优先执行内存
  - 离线训练：fraction=0.8，优先存储内存
腾讯广告计算：核心业务 0.75 / 非核心 0.6 / 特殊场景用堆外补充
美团物流优化：路径计算 0.7 / 订单分配 0.65 / 实时调度 0.6
```

两个面试题：缓存命中率低（重复计算、性能低下）→ 增加 fraction、增加 storageFraction、优化缓存存储级别；用户内存 OOM（`java.lang.OutOfMemoryError`）→ 减少 fraction、增加 Executor 总内存、优化代码减少对象创建。

**4、`spark.memory.storageFraction`**：Spark 1.6.0 起 Unified Memory Manager 成为默认内存管理器，执行内存与存储内存的边界由该参数设置，默认 0.5。该大小只是初始化大小，UMM 下两者可动态抢占，但"不需要调优"是错误认知：IO 密集型（交互查询）初始存储内存更大可少借用；CPU 密集型若初始存储内存大，执行内存要反复借用，增加判断逻辑影响效率。

```text
分析作业缓存需求
 ├── 高重用性（迭代算法、交互查询） → 提高 storageFraction（0.6-0.8）
 ├── 中等重用性（复杂ETL、SQL分析） → 适中 storageFraction（0.5-0.6）
 ├── 低重用性（一次性ETL、流处理）  → 降低 storageFraction（0.4-0.5）
 └── 无重用性（Map-only、简单ETL）  → 最低 storageFraction（0.3-0.4）
结合计算模式：Shuffle-heavy 适当降低 / Join-heavy 适中 / Cache-heavy 提高
```

| 数据特征 | 推荐 storageFraction | 优化策略 |
| --- | --- | --- |
| 小数据集多次重用 | 0.7-0.8 | 全部缓存，避免重复计算 |
| 大数据集部分重用 | 0.5-0.7 | 缓存热点数据，LRU 管理 |
| 列式存储格式 | 0.4-0.5 | 列存压缩高，可减少缓存 |
| 宽表处理 | 0.5-0.6 | 选择性缓存常用列 |
| Join 键值重复 | 0.6-0.7 | 缓存构建表，加速 Join |
| 频繁 Shuffle | 0.4-0.5 | 优先保证执行内存 |

经验值：缓存密集型 0.6-0.8、计算密集型 0.3-0.5、混合型 0.5 左右，建议从默认 0.5 起步。四组组合参数：

```properties
# 1、缓存优化组合
spark.memory.fraction=0.7
spark.memory.storageFraction=0.7
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=4g

# 2、计算优化组合
spark.memory.fraction=0.7
spark.memory.storageFraction=0.4
spark.shuffle.compress=true
spark.shuffle.spill.compress=true

# 3、混合负载优化
spark.memory.fraction=0.6
spark.memory.storageFraction=0.5
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true

# 4、大内存作业优化
spark.memory.fraction=0.8
spark.memory.storageFraction=0.6
spark.executor.memory=32g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=8g
```

SMM 补充：Spark 3.x 起 SMM 已被淘汰，但 3.x 之前版本仍多。SMM 中存储内存由 `spark.storage.memoryFraction` 配置（默认 0.6），执行内存由 `spark.shuffle.memoryFraction` 配置（默认 0.2），比值固定，配比原则同上。

**【面试追问链】**
- 追问1：fraction 调大是不是一定更好？（不是，调大挤压用户内存，用户内存 OOM 时要减少 fraction 并增加 Executor 总内存）
- 追问2：storageFraction 是硬边界吗？（不是，UMM 下只是初始边界，存储与执行可互相抢占）
- 追问3：堆外内存什么时候值得开？（Executor 内存 > 32GB 且 GC 成为瓶颈，或缓存密集堆内 GC 频繁）

**【易错点】**
- 认为开了 UMM 就不必调 `spark.memory.storageFraction`——初始边界仍影响借用判断逻辑与效率。
- 把 `spark.executor.memoryOverhead` 默认值说成固定 384MB，实际是 `max(0.1 * executorMemory, 384)M`；也容易漏掉旧的 `spark.yarn.executor.memoryOverhead` 仍可兜底。

---

### 🔴 必背 4：网络相关的超时与 RPC 消息参数怎么调？（原文第 3 节）

**【一句话答案】**
`spark.network.timeout` 默认 120s，是所有网络交互（心跳、Shuffle 拉取、文件获取、RPC 等）的统一全局超时；`spark.rpc.message.maxSize` 默认 128MB，限单条 RPC 消息大小。大数据量 Shuffle、长 GC 暂停、集群规模扩张三类场景要把 timeout 调大（300-600s）并配合 `spark.executor.heartbeatInterval`、`spark.shuffle.io.maxRetries`；只有报 `Serialized task ... exceeds max allowed` 时才去调 rpc.message.maxSize。

**【展开讲解】**

**1、`spark.network.timeout`**：决定分布式系统内组件间通信的容错能力，默认 120s。三类典型场景：

- 大数据量 Shuffle：现象 `FetchFailedException: Failed to connect to host:port`、`Lost executor: Heartbeat timeout`；特征为 Reduce 拉取 GB 级以上数据、千兆网络带宽受限、倾斜导致单连接传输过久。
- 长 GC 暂停：现象 `ExecutorLostFailure: Executor heartbeat timed out`、`Connection reset by peer`；特征为大内存（64G+）下 GC 暂停可达数十秒，心跳在 GC 期间无法发送。
- 集群规模扩展：现象 `Executor registration timeout`、`Transport RPC timeout`；特征为 100+ 节点、通信路径复杂、网络拥塞或交换机瓶颈。

生产三套策略：按数据规模分层、按作业类型精细、按网络质量自适应，并配一份标准模板：

```properties
# 策略1：按数据规模分层
# 小型集群/小数据量（<100节点，<1TB数据）
spark.network.timeout=120s    # 保持默认
# 中型集群/中等数据量（100-500节点，1-10TB数据）
spark.network.timeout=300s
spark.executor.heartbeatInterval=30s
# 大型集群/大数据量（>500节点，>10TB数据）
spark.network.timeout=600s
spark.executor.heartbeatInterval=60s
spark.files.fetchTimeout=600s
spark.sql.broadcastTimeout=1200s

# 策略3：网络质量自适应
# 高速网络环境（万兆/InfiniBand）
spark.network.timeout=180s
spark.shuffle.io.maxRetries=5
spark.reducer.maxSizeInFlight=96m  # 可增大传输块
# 低速/不稳定网络
spark.network.timeout=900s
spark.shuffle.io.maxRetries=20
spark.shuffle.io.retryWait=120s
spark.reducer.maxSizeInFlight=24m  # 减小传输块

# 生产环境标准配置模板（适用于大多数场景）
spark.network.timeout=300s
spark.executor.heartbeatInterval=30s
spark.files.fetchTimeout=300s
spark.rpc.askTimeout=300s
spark.sql.broadcastTimeout=600s
spark.shuffle.io.maxRetries=10
spark.shuffle.io.retryWait=30s
```

按作业类型：ETL 批处理 `spark.network.timeout=600s` + `spark.shuffle.io.maxRetries=10` + `spark.shuffle.io.retryWait=60s`；交互式查询 `spark.network.timeout=180s` + `spark.sql.broadcastTimeout=300s`。案例1（千兆网络传 10TB Shuffle，FetchFailed 频繁）：`spark.network.timeout` 由 120s 调到 600s、`spark.shuffle.io.maxRetries` 由 3 调到 10、`spark.shuffle.io.retryWait` 由 5s 调到 60s，`spark.reducer.maxSizeInFlight=48m` 减小每次拉取量，并 `spark.shuffle.compress=true`、`spark.io.compression.codec=lz4`。案例2（512G 内存 Parquet 大集群，GC 暂停致心跳超时）：`spark.network.timeout=900s`、`spark.executor.heartbeatInterval=60s`，配合 `-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:ConcGCThreads=4 -XX:MaxGCPauseMillis=200`。案例3（跨机房 20-50ms 延迟）：`spark.network.timeout=1200s`，本地化各级放宽到 `spark.locality.wait=30s` / `spark.locality.wait.process=60s` / `spark.locality.wait.node=120s` / `spark.locality.wait.rack=300s`，`spark.shuffle.io.retryWait=120s`、`spark.shuffle.io.maxRetries=15`。

**2、`spark.rpc.message.maxSize`**：Spark RPC 流程为"序列化消息 → 网络传输 → 反序列化处理"，该参数定义单个消息的最大尺寸，默认 128MB。超限报错形如 `Job aborted due to stage failure: Serialized task 523:49 was 146289487 bytes, which exceeds max allowed: spark.rpc.message.maxSize (134217728 bytes). Consider increasing spark.rpc.message.maxSize or using broadcast variables for large values.` 此时按需调大，或改用广播变量。一般生产过程中该参数不做任何修改，除非遇到上述问题。

**【面试追问链】**
- 追问1：network.timeout 调大解决什么问题？（大数据量 Shuffle、长 GC、大集群下的拉取/心跳超时失败）
- 追问2：timeout 和 heartbeatInterval 什么关系？（通常一起调，心跳间隔要小于总超时，避免误判 Executor 丢失）
- 追问3：什么时候才动 rpc.message.maxSize？（Driver 提交任务序列化超过 128M 报 Serialized task exceeds max allowed 时）

**【易错点】**
- 把 `spark.network.timeout` 记成只作用于 Shuffle 拉取，实际是心跳、Shuffle、文件获取、RPC 的全局统一超时。
- 遇到 Executor 心跳超时直接怀疑网络，其实是长 GC 暂停导致心跳无法发送（案例2 的教训）。

---

### 🔴 必背 5：DRA 动态资源分配十个参数怎么配？（原文第 8 节）

**【一句话答案】**
一个总开关 `spark.dynamicAllocation.enabled`（默认 false，生产按需 true），加 min/max/initial 三个数量参数（默认 0 / Integer.MAX_VALUE / 同 minExecutors）、两个扩容等待（schedulerBacklogTimeout 1s、sustainedSchedulerBacklogTimeout 同前者）、两个空闲回收（executorIdleTimeout 60s、cachedExecutorIdleTimeout infinity）、两个 Shuffle 跟踪（shuffleTracking.enabled 默认 true、shuffleTracking.timeout 默认按 GC 释放）。Spark 2.x 开 DRA 必须配 External Shuffle Service，3.0 起可用 shuffleTracking 不依赖 ESS 但有性能损失。

**【展开讲解】**

| 参数 | 作用 | 默认值 | 生产推荐 |
| --- | --- | --- | --- |
| `spark.dynamicAllocation.enabled` | DRA 总开关 | false | true（需要 DRA 时启用） |
| `spark.dynamicAllocation.minExecutors` | 最小 Executor 数，保障基础处理能力 | 0 | 2-10（Dorado 一般默认 5） |
| `spark.dynamicAllocation.maxExecutors` | 最大 Executor 数，防止资源过度占用 | Integer.MAX_VALUE（无限制） | 按集群规模；Dorado 默认 900 |
| `spark.dynamicAllocation.initialExecutors` | 作业启动初始 Executor 数 | spark.dynamicAllocation.minExecutors | 按预估负载 |
| `spark.dynamicAllocation.schedulerBacklogTimeout` | 任务首次积压触发扩容的等待时间 | 1s | 1-5s |
| `spark.dynamicAllocation.sustainedSchedulerBacklogTimeout` | 持续积压时后续扩容的等待间隔 | 同 schedulerBacklogTimeout | 1-5s |
| `spark.dynamicAllocation.executorIdleTimeout` | 普通 Executor 空闲超时 | 60s | 60-300s（滴滴设 120s） |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout` | 含缓存数据的 Executor 空闲超时 | infinity（永不释放） | 按缓存重要性 |
| `spark.dynamicAllocation.shuffleTracking.enabled` | 启用 Shuffle 数据跟踪（Spark 3.0+） | true | true |
| `spark.dynamicAllocation.shuffleTracking.timeout` | Shuffle 数据跟踪超时 | 使用 GC 垃圾回收控制释放 | 按 Shuffle 保留需求 |

要点补充：`maxExecutors` 计算口径为 maxExecutors ≤ 集群总资源 / 单个 Executor 资源；`executorIdleTimeout` 调大（120-300s）减少启停开销、适用于 Task 时间波动大或有批次间隔的应用，调小（30-60s）更快释放、适用于 Task 密集且短的应用；`cachedExecutorIdleTimeout` 重要缓存保持 infinity，可重建缓存设有限值（如 240s）。

为什么要依赖 ESS：Spark 计算需要 shuffle 时，每个 Executor 要把上一 stage 的 mapper 输出写磁盘并作为 server 等 reducer 获取，若 Executor 在 map 阶段完成后被回收，reducer 就找不到 block 位置。开启 DRA 时配 External Shuffle Service，mapper 输出位置元数据由长期运行的守护进程登记保存，Executor 不需保留状态即可安全回收。Spark 3.0 起引入 shuffleTracking 可不依赖 ESS（SPARK-27963），但有性能损失，生产中仍以配合 ESS 为主。本质上这就是解决"Executor 被动态 kill 后其上的 shuffle data 怎么办"，解决这个问题并不一定非要依赖 ESS。

扩容是指数级的：

```text
指数级扩容机制：
第1次超时：申请1个Executor
第2次超时（间隔 sustainedSchedulerBacklogTimeout）：再申请2个
第3次超时：再申请4个
第4次超时：再申请8个
...
直到：达到 maxExecutors 或任务积压消除
```

通用生产配置模板：

```properties
# 中等规模集群通用配置
spark.dynamicAllocation.enabled=true
spark.shuffle.service.enabled=true
spark.dynamicAllocation.minExecutors=2
spark.dynamicAllocation.maxExecutors=100
spark.dynamicAllocation.initialExecutors=2
spark.dynamicAllocation.schedulerBacklogTimeout=3s
spark.dynamicAllocation.sustainedSchedulerBacklogTimeout=3s
spark.dynamicAllocation.executorIdleTimeout=120s
spark.dynamicAllocation.cachedExecutorIdleTimeout=infinity
spark.dynamicAllocation.shuffleTracking.enabled=true
```

企业实践：滴滴供需平衡系统 minExecutors=10、maxExecutors=50、schedulerBacklogTimeout=1s、executorIdleTimeout=120s，空驶率下降 35.3%、调度延迟降低 81.7%；得物电商大促日志分析为 5 核、20GB 堆内存 + 4GB 堆外，开启动态分配初始 200 个 Executor、最大扩到 500 个。

**【面试追问链】**
- 追问1：开了 DRA 为什么还要 ESS？（Executor 被回收后 reducer 找不到 map 输出，需外部服务保管元数据）
- 追问2：Spark 3.0 之后能不开 ESS 吗？（能，shuffleTracking 可跟踪 Shuffle 数据，但有性能损失，生产仍多用 ESS）
- 追问3：executorIdleTimeout 该调大还是调小？（波动大/有批次间隔调大 120-300s，短任务密集调小 30-60s）

**【易错点】**
- 只配 `enabled=true` 却不配 `spark.shuffle.service.enabled`，导致 Spark 2.x 上 DRA 不可用。
- 把 `cachedExecutorIdleTimeout` 当成普通空闲超时——它默认 infinity，有缓存的 Executor 永不释放。

---

### 🔴 必背 6：分区数与并行度参数怎么算？（原文第 9 节）

**【一句话答案】**
`spark.default.parallelism` 是 RDD 算子的默认并行度，分布式模式下默认等于所有 Executor 核心总数，推荐设为总核心数 ×2 到 ×4；`spark.sql.shuffle.partitions` 默认 200，决定 SQL/DataFrame 做 join、groupBy、window、distinct 等 Shuffle 后的下游并行度，推荐按数据量估算（Shuffle 后每个分区 200MB-500MB）或按总核心数 ×3 到 ×5，Spark 3.x 还可交给 AQE 的 `spark.sql.adaptive.coalescePartitions.initialPartitionNum` 动态决定。

**【展开讲解】**

**1、`spark.default.parallelism`**：为 RDD 转换操作（join、reduceByKey 及未指定 numPartitions 的 parallelize 等）设置默认分区数，不作用于读文件时初始分区（由 minPartitions 或文件块大小决定）。影响范围主要是 RDD API 作业，Spark SQL/DataFrame 通常不生效，除非显式转成 RDD。源码口径：

```scala
// org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend
override def defaultParallelism(): Int = {
  conf.getInt("spark.default.parallelism", math.max(totalCoreCount.get(), 2))
}
```

目标：每个分区处理 100MB 到 1GB，分区数最好是 Executor 核心总数的整数倍（2-4 倍）。推荐值 = Executor 核心总数 ×2 到 ×4，例如 10 个 Executor ×4 核 = 40 核，建议设 80 到 160。

```bash
spark-submit --conf spark.default.parallelism=120 ...
```

但各算子有自己的一套分区规则，规则都不适用时才考虑该参数，实际生产中并不会直接设置它。

**2、`spark.sql.shuffle.partitions`**：默认 200，配置 SQL/DataFrame 执行 Shuffle 后产生的分区数量，直接决定 Shuffle 阶段下游任务并行度，是开发中最常调整的参数之一。默认 200 常导致：数据量极大时分区过少、单分区 >>1GB，易 OOM 和 GC 过长；数据量小时分区过多、单分区 <<100MB，产生大量小任务与小文件。推荐策略：

1. 基于数据量估算（最合理）：目标 Shuffle 后每分区约 200MB-500MB，分区数 = 预计 Shuffle 后总数据量 / 目标分区大小，如 100GB 希望每分区 ~400MB，则 `100 * 1024 / 400 ≈ 256`。
2. 基于集群资源估算（无法预估数据量时）：总核心数 ×3 到 ×5，如总核心 40 可设 120 到 200。
3. 动态调整：ETL 流水线先按资源估，再观察 Spark UI 中 Shuffle 阶段输出数据量，用公式 1 校准。

Spark 3.x 注意：AQE 可动态调整 SQL shuffle 分区数，`spark.sql.adaptive.coalescePartitions.initialPartitionNum` 表示合并前 Shuffle 分区的初始数量，未设置时等于 `spark.sql.shuffle.partitions`（即 200）；把它设得足够大，Spark 才能在运行时选到合适的 shuffle 分区数。

**【面试追问链】**
- 追问1：两个并行度参数的区别？（`spark.default.parallelism` 管 RDD，`spark.sql.shuffle.partitions` 管 SQL/DataFrame 的 Shuffle 后分区）
- 追问2：200 这个默认值问题在哪？（大数据量分区过少易 OOM，小数据量分区过多产生小任务与小文件）
- 追问3：分区数怎么估？（数据量/目标分区大小 200-500MB，或总核心数 ×3 到 ×5）

**【易错点】**
- 以为 `spark.default.parallelism` 能控制读 HDFS 的初始分区数——那个由 minPartitions 或文件块大小决定。
- 在 Spark 3.x 上仍死磕 `spark.sql.shuffle.partitions`，忽略 AQE 会按 `spark.sql.adaptive.coalescePartitions.initialPartitionNum` 在运行时重算分区数。

---

### 🔴 必背 7：广播变量与广播 Join 阈值怎么配？（原文第 10 节）

**【一句话答案】**
`spark.broadcast.blockSize` 默认 4m，按广播变量大小调到 8m-32m；`spark.broadcast.compress` 默认 true，减网络传输 30%-70%、增 CPU 5%-10%；`spark.sql.autoBroadcastJoinThreshold` 默认 10MB，控制优化器是否自动把小表广播成 Broadcast Hash Join，-1 表示禁用。核心风险：广播变量放在 Driver 内存里也会占 Executor 存储内存，阈值设太大直接 Driver OOM。

**【展开讲解】**

**1、`spark.broadcast.blockSize`**：控制广播变量传输时的块大小，默认 4m。小广播变量（< 100MB）保持默认 4MB；中等（100MB-500MB）调 8MB-16MB；大广播变量（> 500MB）调 16MB-32MB。

```bash
# 根据广播变量大小调整
if [ $BROADCAST_SIZE -lt 104857600 ]; then
    # < 100MB，使用默认
    BLOCK_SIZE="4m"
elif [ $BROADCAST_SIZE -lt 524288000 ]; then
    # 100MB-500MB，使用8MB
    BLOCK_SIZE="8m"
else
    # > 500MB，使用16MB
    BLOCK_SIZE="16m"
fi
```

**2、`spark.broadcast.compress`**：是否压缩广播变量传输，默认 true，通常保持 true 减少网络传输；若广播变量本身已是高度压缩格式可设 false。

**3、`spark.sql.autoBroadcastJoinThreshold`**：默认 10MB（10,485,760 字节），取值 -1 到 Long.MAX_VALUE，-1 禁用自动广播连接。判断逻辑：

```text
评估小表实际大小
IF 小表大小 < 100MB THEN        设置阈值 = 小表大小 × 1.5
ELSE IF 小表大小 < 500MB THEN   评估集群内存：充足则 阈值 = 小表大小 × 1.2，否则保持默认或适当降低
ELSE IF 小表大小 < 2GB THEN     谨慎评估，需要充分测试
ELSE                            不建议使用广播连接
```

大厂实践：阿里云 EMR 推荐 `spark.sql.autoBroadcastJoinThreshold=134217728`（128MB）；腾讯内部推荐 104857600（100MB）；字节按业务线差异化——广告业务（小表多）209715200（200MB）、推荐业务（中等表）52428800（50MB）、视频处理（大表为主）10485760（10MB，默认）。

特别提醒：广播变量大小要综合 Driver 大小和 Executor 大小，广播变量放在 Driver 内存中，设置不当会造成 Driver 端 OOM；同时也会放 Executor 存储内存，虽然存储级别是 MEMORY_AND_DISK，但 Executor 内存不足会造成大量广播数据在磁盘上写入写出、消耗性能。

**【面试追问链】**
- 追问1：广播阈值越大越好吗？（不是，超过几百 MB 要评估集群内存、Driver 会 OOM，2GB 以上不建议广播）
- 追问2：广播变量存哪？（Driver 内存一份，Executor 端存储内存，级别 MEMORY_AND_DISK）
- 追问3：AQE 开了以后广播阈值看哪个？（看 `spark.sql.adaptive.autoBroadcastJoinThreshold`，AQE 启动时优先级更高）

**【易错点】**
- 只考虑 Executor 内存，忽略广播变量在 Driver 侧也占内存导致 Driver OOM。
- 把 `-1` 说成"自动"，实际是禁用自动广播连接。

---

### 🔴 必背 8：AQE 的三大特性参数集怎么调？（原文第 11 节）

**【一句话答案】**
AQE 三大特性共 11 个参数：动态合并 shuffle 分区 6 个（`spark.sql.adaptive.coalescePartitions.enabled` 默认 true、`spark.sql.adaptive.advisoryPartitionSizeInBytes` 默认 64MB、`spark.sql.adaptive.coalescePartitions.minPartitionSize` 默认 1MB、`spark.sql.adaptive.coalescePartitions.initialPartitionNum` 默认同 shuffle.partitions 即 200、`spark.sql.adaptive.coalescePartitions.minPartitionNum` 默认集群默认并行度、`spark.sql.adaptive.coalescePartitions.parallelismFirst` 默认 true 建议设 false）；动态优化倾斜 3 个（`spark.sql.adaptive.skewJoin.enabled` 默认 true、`spark.sql.adaptive.skewJoin.skewedPartitionFactor` 默认 5.0、`spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` 默认 256MB）；动态 join 类型转换 2 个（`spark.sql.adaptive.autoBroadcastJoinThreshold` 默认 10M、`spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin` 默认 0.2）。生产中真正要动的核心是 `spark.sql.adaptive.advisoryPartitionSizeInBytes`，从 128MB 起步。

**【展开讲解】**

**1、动态合并 shuffle 分区**：`spark.sql.adaptive.coalescePartitions.enabled`（默认 true）；`spark.sql.adaptive.advisoryPartitionSizeInBytes`（默认 64MB，与老的 `spark.sql.adaptive.shuffle.targetPostShuffleInputSize` 一致）；`spark.sql.adaptive.coalescePartitions.minPartitionSize`（默认 1MB）；`spark.sql.adaptive.coalescePartitions.initialPartitionNum`（未设置时等于 `spark.sql.shuffle.partitions` 即 200）；`spark.sql.adaptive.coalescePartitions.minPartitionNum`（未设置时默认集群默认并行度）；`spark.sql.adaptive.coalescePartitions.parallelismFirst`（默认 true，为 true 时合并相邻分区不遵循 spark.sql.adaptive.advisoryPartitionSizeInBytes、而按集群默认并行度自适应计算目标大小，通常小于配置值；建议设 false 遵从配置目标）。

`spark.sql.adaptive.advisoryPartitionSizeInBytes` 是 AQE 的"指挥棒"：Shuffle 完成后按实际中间数据量把分区调到接近该值——大量远小于目标的分区会被顺序扫描合并到接近但不超过目标；远大于目标的倾斜分区会被拆成多个更小的分区。最终生效目标尺寸 = min(spark.sql.adaptive.advisoryPartitionSizeInBytes, 总 Shuffle 数据量 / spark.sql.adaptive.coalescePartitions.minPartitionNum)，所以 spark.sql.adaptive.coalescePartitions.minPartitionNum 设太大会限制合并。

| 场景 | 推荐值 | 说明与依据 |
| --- | --- | --- |
| 通用基准 | 128MB - 256MB | 建议至少设为集群存储块大小（HDFS 通常 128/256MB），减少小文件、匹配 I/O 粒度 |
| 数据量极大，追求高吞吐 | 256MB - 512MB | 批处理、Shuffle 数百 GB 以上，减少任务数、降低调度开销，但降低并行度 |
| 数据量中等，追求低延迟 | 64MB - 128MB | 交互式或准实时，并行度高但调度与启动开销增加 |
| 存在严重数据倾斜 | 64MB - 128MB | 更小目标便于精细拆分倾斜分区，配合 spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes 使用 |

观察调优：看 Spark UI 的 Shuffle Write Size / Records，合并后大小均匀接近设定值即合理；仍很小很多就调大；过大导致个别任务慢或 OOM 就调小。目标区间一般 100MB-500MB。`spark.sql.adaptive.coalescePartitions.minPartitionSize` 一般不动（字节跳动设为 5）；`spark.sql.adaptive.coalescePartitions.initialPartitionNum` 通常设较大值（1000-20000），给 AQE 足够"原材料"合并，避免小文件与倾斜。老版本参数 `spark.sql.adaptive.maxNumPostShufflePartitions` 已被淘汰，由 `spark.sql.adaptive.coalescePartitions.initialPartitionNum` 取代。

**2、动态优化倾斜**：`spark.sql.adaptive.skewJoin.enabled` 默认 true，通过拆分倾斜分区动态处理 join 倾斜。判定：分区大小 > `spark.sql.adaptive.skewJoin.skewedPartitionFactor`（默认 5.0）乘分区大小中位数，并且 > `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`（默认 256MB）。理想情况下阈值应设得大于 `spark.sql.adaptive.advisoryPartitionSizeInBytes`。factor 调优：宽松 5.0-10.0（轻度倾斜或对拆分开销敏感）、保守 3.0-5.0（倾斜明显）、激进 2.0-3.0（极度敏感、愿接受拆分代价）。阈值按集群规模：小集群（<100核）128-256MB、中集群（100-1000核）256-512MB、大集群（>1000核）512MB-1GB；宽表提高、窄表降低；高内存节点可提高，低内存节点降低避免 OOM。

**3、动态 join 类型转换**：`spark.sql.adaptive.autoBroadcastJoinThreshold`（默认与 `spark.sql.autoBroadcastJoinThreshold` 相同即 10M，设 -1 禁用广播；两个都配时 AQE 启动下前者优先级更高）；`spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin`（默认 0.2，非空分区比例低于该值时 AQE 避免把 SMJ 转成 BHJ，因为一侧为空时 shuffle join 更快，许多任务会立即完成）。

```text
两张大表执行 Sort Merge Join → 各自完成 Shuffle Write → AQE 收集 Map 端统计信息（分区大小、非空分区数）
→ 非空分区比例 = 非空分区数 / 总分区数
if (非空分区比例 < spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin) {
    添加 NO_BROADCAST_HASH hint，避免广播，使用 Shuffle Join
} else {
    继续判断数据量是否小于广播阈值，可以考虑广播
}
```

该比例按业务场景配：OLAP 分析（宽表、Filter 后空分区多）0.1-0.2；实时数仓（窄表、数据均匀）0.2-0.3；流批一体（增量、分区热度高）0.3-0.4。

**【面试追问链】**
- 追问1：AQE 默认开不开，最该调哪个？（默认一般开启，最重要是 spark.sql.adaptive.advisoryPartitionSizeInBytes，从 128MB 起步）
- 追问2：为什么 spark.sql.adaptive.coalescePartitions.minPartitionNum 设大会限制合并？（实际目标尺寸取 min(spark.sql.adaptive.advisoryPartitionSizeInBytes, 总量/spark.sql.adaptive.coalescePartitions.minPartitionNum)）
- 追问3：倾斜分区的判定条件？（同时大于 factor × 中位数 和 spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes）

**【易错点】**
- 以为把 `spark.sql.adaptive.advisoryPartitionSizeInBytes` 调大就万事大吉，忽略 `spark.sql.adaptive.coalescePartitions.parallelismFirst=true` 会让实际目标小于配置值。
- 把两个广播阈值记混：AQE 启动时 `spark.sql.adaptive.autoBroadcastJoinThreshold` 优先级更高。

---

### 🟡 熟悉 9：Shuffle 读写四个核心参数怎么调？（原文第 4 节）

**【一句话答案】**
`spark.shuffle.file.buffer` 默认 32KB（生产调 64-128KB）、`spark.reducer.maxSizeInFlight` 默认 48MB（生产调 64-96MB，内存紧或倾斜时降回 24-48MB）、`spark.shuffle.io.maxRetries` 默认 3（超大数据量 Shuffle 可加到 30-60）、`spark.shuffle.io.retryWait` 默认 5s（网络差时加到 30-120s）；另外 `spark.shuffle.compress` 保持 true 的收益远大于缓冲区调优。

**【展开讲解】**

**1、`spark.shuffle.file.buffer`（写阶段缓冲）**：控制每个 Shuffle 中间文件输出流的缓冲区大小。影响 I/O 效率（减少写盘系统调用、合并小写入，机械硬盘收益明显）与内存开销（并发写任务多时总内存增加）。推荐：通用基准 64KB-128KB（从 64KB 开始）；数据量巨大、Shuffle 压力重 128KB-256KB；HDD 至少 128KB；SSD/高效云存储 64KB-128KB；Executor 内存紧张保持默认 32KB 或谨慎调到 64KB。关联 `spark.shuffle.spill.batchSize`（溢出到磁盘时的批量序列化大小）与 `spark.shuffle.compress`（通常保持 true）。

**2、`spark.reducer.maxSizeInFlight`（读阶段拉取上限）**：限制单个 Reduce 任务同时从各 Map 任务拉取的所有数据块总大小。影响网络并发与吞吐、内存开销（决定 Reduce 端暂存缓冲区大小）、任务公平性。推荐：通用起步 64MB-96MB；Shuffle 数据量极大、网络成瓶颈 96MB-128MB；InfiniBand/RoCE 等高速网络 128MB-256MB；内存紧张或数据倾斜保持 48MB 或降至 24MB；External Shuffle Service 压力大用 48MB-64MB。

**3、`spark.shuffle.io.maxRetries` / `spark.shuffle.io.retryWait`**：Shuffle Read Task 拉取失败自动重试的最大次数与每次重试的等待间隔。包含特别耗时 Shuffle 操作的作业建议增加重试次数（如 60 次），避免 Full GC 或网络不稳导致拉取失败；超大数据量（数十亿至上百亿）Shuffle 调该参数可大幅提升稳定性。

```properties
// 生产推荐，默认情况下
spark.shuffle.io.maxRetries=3
spark.shuffle.io.retryWait=5s

// 所以15s还没有抓取到数据就会出现 shuffle file not found 的错误。解决办法是调大上述参数，例如：
spark.shuffle.io.maxRetries=30
spark.shuffle.io.retryWait=30s
```

**【面试追问链】**
- 追问1：调大 file.buffer 的收益和代价？（减少写盘次数提升吞吐，但每个并发写任务的缓冲内存增加）
- 追问2：什么时候反而要把 maxSizeInFlight 调小？（Executor 内存紧张、数据倾斜、Shuffle 服务端压力大时）
- 追问3：默认配置下多久会出现 shuffle file not found？（3 次 × 5s = 15s 抓不到数据就会报错）

---

### 🟡 熟悉 10：推测执行四个参数怎么调？（原文第 5 节）

**【一句话答案】**
推测执行开关 `spark.speculation` 默认关闭，集群节点性能不均、存在数据倾斜、网络波动频繁时生产建议开启；四个配套参数：`spark.speculation.interval` 默认 100ms（生产 300-500ms）、`spark.speculation.quantile` 默认 0.75（生产 0.8-0.9）、`spark.speculation.multiplier` 默认 1.5（任务时间差异大时 1.8-2.0）、`spark.speculation.minTaskRuntime` 默认 100ms（Spark 3.2.0 引入，生产设 1000ms 以上）。

**【展开讲解】**

一个 stage 什么时候完成取决于 stage 下最后一个 task 的完成时间（短板效应），而 task 完成时间受 Partition 分配、Executor 资源、host 状态、集群网络等影响；让过慢的 task 重新跑起来可以缓解，这就是 speculation。

- `spark.speculation.interval`：检测周期，单位毫秒，默认 100，生产可设 300-500ms 以减少频繁检查开销。
- `spark.speculation.quantile`：一个 stage 下多少百分比的 tasks 运行完成才开启推测机制，默认 0.75，生产可提到 0.8-0.9，确保大部分 Task 已完成，避免少数正常 Task 被误判为慢 Task。
- `spark.speculation.multiplier`：任务延迟比例，默认 1.5。75% 的 task 完成后取其中位数与未完成任务对比，超过 1.5 倍则开启推测、重新启动一个副本；任务时间差异大可提高到 1.8-2.0 减少误触发。
- `spark.speculation.minTaskRuntime`：考虑推测前任务运行的最短时间，用于避免启动非常短的推测副本任务，Spark 3.2.0 起引入，默认 100ms，生产可设 1000ms（1 秒）以上。

**【面试追问链】**
- 追问1：推测执行默认开吗？（关闭，`spark.speculation` 默认 false，节点性能不均/倾斜/网络波动时才开）
- 追问2：quantile 是什么含义？（stage 内多少比例 task 完成才开启推测，默认 0.75）
- 追问3：什么时候会误触发推测？（任务时间差异大、短任务多，所以 multiplier 提到 1.8-2.0、minTaskRuntime 提到 1s 以上）

---

### 🟡 熟悉 11：黑名单机制五个参数怎么调？（原文第 6 节）

**【一句话答案】**
黑名单把"任务失败就重试"升级为主动规避不可靠节点：开关 `spark.excludeOnFailure.enabled` 生产建议显式设 true；`timeout` 默认 1h（稳定集群 30min、故障频繁 4h）、`task.maxTaskAttemptsPerExecutor` 默认 1 次（生产可设 3）、`task.maxTaskAttemptsPerNode` 默认 2 次（一般不改）、`stage.maxFailedTasksPerExecutor` 默认 2 次（生产 3-4）、`killExcludedExecutors` 默认 false（谨慎开启）。

**【展开讲解】**

设计目标：一个任务在 Executor A 上失败后普通逻辑会重调度到 B，但若 A 所在物理节点本身不稳定（磁盘将满、网络抖动、CPU 过热），后续任务也会频繁失败；当某节点/Executor 上任务失败率达到阈值，系统暂时或永久将其列入黑名单，一段时间内不再分配新任务，避免整个作业被个别"坏节点"拖垮。生产建议显式把 `spark.excludeOnFailure.enabled` 设为 true，可有效避免坏盘、网络故障导致的重复失败。

参数：

- `spark.excludeOnFailure.timeout`：被列入黑名单的持续时间，超时自动移出给它"改过自新"的机会，默认 1h；集群稳定可缩短至 30min，故障频繁可延长至 4h。
- `spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor`：将 Executor 列入黑名单前同一任务可在其上重试的最大次数，默认 1 次，生产可设 3 次，给多个 Executor 一些机会。
- `spark.excludeOnFailure.task.maxTaskAttemptsPerNode`：将节点列入黑名单前同一任务可在该节点重试的最大次数，默认 2 次，一般生产不建议修改。
- `spark.excludeOnFailure.stage.maxFailedTasksPerExecutor`：同一 Stage 中某 Executor 上失败的最大任务数，默认 2 次，生产可设 3-4，避免偶发故障误判。
- `spark.excludeOnFailure.killExcludedExecutors`：是否直接杀掉被列入黑名单的 Executor（YARN 结合动态资源分配可释放资源），默认 false，生产应谨慎开启，仅资源充足且需强制隔离时设 true。

术语说明：早期版本配置项前缀是 `spark.blacklist`，社区出于术语中立性更名为 `spark.excludeOnFailure`，功能完全一致，新名称是当前推荐用法。

**【面试追问链】**
- 追问1：黑名单解决什么问题？（规避磁盘将满、网络抖动等不稳定节点，避免重复失败拖垮作业）
- 追问2：旧参数名是什么？（`spark.blacklist.*`，与 `spark.excludeOnFailure.*` 功能一致）
- 追问3：killExcludedExecutors 什么时候开？（默认 false；资源充足且需要强制隔离时才设 true）

---

### 🟡 熟悉 12：本地化级别与四个等待参数怎么配？（原文第 7 节）

**【一句话答案】**
本地化根本原则是"移动计算而非移动数据"，级别从优到劣为 PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY（另有 NO_PREF 表示数据位置无意义）；延迟调度四个等待参数默认都是 10s：`spark.locality.wait` 生产 10-30s、`wait.process` 60s、`wait.node` 30s、`wait.rack` 20s，高级别等待最长、低级别较短。

**【展开讲解】**

机制分三个层面：数据本地化级别（数据与计算的远近）、调度策略（优先选本地化级别高的节点，不满足则等待，超时则降低级别）、延迟调度（为达到更好级别而分阶段等待，对应不同级别）。

```text
PROCESS_LOCAL : 数据与代码在同一 JVM 进程内（最佳性能）
NODE_LOCAL    : 数据与代码在同一节点不同进程
RACK_LOCAL    : 数据与代码在同一机架不同节点
ANY           : 数据与代码在集群任意位置（性能最差）
```

只有这四个是因为还有 NO_PREF：数据从哪里访问都一样、本地性无意义，典型是从 MySQL、MongoDB 之类数据源读数据。

- `spark.locality.wait`：全局默认等待时间，默认 10s，生产可设 10-30s；观察 Spark UI 中 Task 的本地化级别分布，若 NODE_LOCAL/ANY 比例高应增加等待时间。
- `spark.locality.wait.process`：PROCESS_LOCAL 级别，默认 10s，生产可设 60s，优先等待进程本地化。
- `spark.locality.wait.node`：NODE_LOCAL 级别，默认 10s，生产可设 30s，平衡等待与资源利用。
- `spark.locality.wait.rack`：RACK_LOCAL 级别，默认 10s，生产可设 20s，避免过度等待。

**【面试追问链】**
- 追问1：本地化级别有哪几档？（PROCESS_LOCAL / NODE_LOCAL / RACK_LOCAL / ANY，另有 NO_PREF 无位置偏好）
- 追问2：等待参数该怎么分配？（高级别等最久：process 60s > node 30s > rack 20s，全局 10-30s）
- 追问3：怎么判断等待时间不够？（Spark UI 里 Task 的 NODE_LOCAL/ANY 比例高说明本地化没等到）

---

### 🟡 熟悉 13：DPP 动态分区裁剪三个参数怎么配？（原文第 12 节）

**【一句话答案】**
DPP（Spark 3.0 引入）在运行时推断需扫描的分区以减少磁盘 I/O，开关 `spark.sql.optimizer.dynamicPartitionPruning.enabled` 默认 true；三个调优参数：`spark.sql.optimizer.dynamicPartitionPruning.useStats` 默认 true（用统计信息估算收益，收益 = 原始扫描成本 −（子查询成本 + 过滤后扫描成本），仅收益 > 0 才应用）、`spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio`（统计信息缺失时按"原始表大小 × 该比例"估算过滤后大小，原文未给出默认值（待补充））、`spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly` 默认 true（仅与 BroadcastHashJoin 结合时生效）。

**【展开讲解】**

触发必要条件：① 基础开关 `spark.sql.optimizer.dynamicPartitionPruning.enabled=true`（默认）；② 被裁剪的表必须是分区表，且分区字段必须在 Join 的 ON 条件中；③ Join 类型支持 INNER、LEFT SEMI、LEFT OUTER（右表是分区表）、RIGHT OUTER（左表是分区表）；④ 小表（维度表）必须存在过滤谓词。即使满足条件 DPP 也不一定触发，Spark 会基于统计信息和参数配置评估是否"有益"。

`spark.sql.optimizer.dynamicPartitionPruning.useStats`（默认 true）：为 true 时收集分区表列级统计信息（通过 ANALYZE TABLE），基于不同值计数估算过滤后数据大小并算收益。一般用默认值即可。true 决策更准确、避免负优化，但依赖统计信息准确性（适合统计信息完善的稳定环境）；false 不依赖外部统计信息，但可能误判导致性能下降（适合统计信息缺失或变化频繁）。

`spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio`：统计信息缺失时（spark.sql.optimizer.dynamicPartitionPruning.useStats=false、未 ANALYZE TABLE、统计信息不准确或过期）作为默认过滤比率。高选择性查询（单日）0.1-0.3；中等选择性（周级）0.3-0.5；低选择性（月级）0.5-0.7；统计信息完善时保持 0.5、依赖 spark.sql.optimizer.dynamicPartitionPruning.useStats 精确计算。

`spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly`（默认 true）：true 时 DPP 仅在与 BroadcastHashJoin 结合时生效、复用广播结果，执行计划简单可预测、性能风险低，适合星型模型小维度表；false 时可扩展到 SortMergeJoin 等其他 Join 类型，需评估子查询额外成本，计划复杂、需要准确收益评估，适合复杂关联大维度表。

分环境推荐：开发测试 `spark.sql.optimizer.dynamicPartitionPruning.useStats=false`、`spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio=0.5`、`spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly=true`（看稳定性防 OOM）；预发 `spark.sql.optimizer.dynamicPartitionPruning.useStats=true`、`spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio=0.3-0.4`、`spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly=false`（看性能对比与误判率）；生产星型模型 true、0.2、true（DPP 触发率 >70%、性能提升 >20%）；生产复杂关联 true、0.4、false（子查询开销 <15%、无负优化）；生产即席查询 false、0.4、true（看查询成功率与 P99）。

**【面试追问链】**
- 追问1：DPP 什么时候不生效？（表非分区表、分区字段不在 ON 条件、Join 类型不支持、小表无过滤谓词）
- 追问2：统计信息缺失时看哪个参数？（`spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio`，按原始表大小 × 比例估算）
- 追问3：spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly=false 的风险？（DPP 扩展到 SMJ 等类型，需要评估子查询成本，计划更复杂）

---

### 🟡 熟悉 14：字节跳动 Dorado 有哪些定制化参数？（原文第 14 节）

**【一句话答案】**
Dorado 侧重点参数分四类：资源类 `spark.vcore.boost.ratio`（默认 1，虚拟核放大，大任务建议 2 但要同步提内存）；读文件并行度 `spark.sql.parquet.adaptiveFileSplit` / `spark.sql.orc.adaptiveFileSplit`（默认 false，建议 true）、`spark.datasource.splits.max`（建议 50000）；Shuffle/AQE 相关 `spark.shuffle.highlyCompressedMapStatusThreshold`（默认 5000，须 ≥ maxNumPostShufflePartitions）、`spark.sql.adaptive.skewedJoinWithAgg.enabled` 与 `spark.sql.adaptive.multipleSkewedJoin.enabled`（默认 true）；小文件合并一组 `spark.merge.files.byBytes.*` 与 `spark.sql.fragPartition.*`（默认 false，建议 true）。

**【展开讲解】**

| 分类 | 参数 | 完整描述 | dorado 默认值 | 大型任务建议值 |
| --- | --- | --- | --- | --- |
| 资源参数 | spark.vcore.boost.ratio | 虚拟核数放大比例；>1 可让 1 核同时跑多个 Task，提升 CPU 利用率；复杂任务存在 OOM 风险。实际并发 = maxExecutors × cores × vcore.boost.ratio | 1 | 2（需同步提高 executor 内存） |
| 读文件并行度 | spark.sql.parquet.adaptiveFileSplit | 开启 Parquet 自适应文件切分，自动调整每个分区大小，适配列裁剪、不同数据类型场景 | false | true |
| 读文件并行度 | spark.sql.orc.adaptiveFileSplit | 开启 ORC 自适应文件切分，逻辑同 Parquet 自适应切分 | false | true |
| 读文件并行度 | spark.datasource.splits.max | 控制第一阶段扫表的最大 Task 数量；超过该值会自动合并分区，避免 Task 过多导致下阶段 OOM | 无（按文件大小 / 分区字节计算） | 50000 |
| shuffle 相关 | spark.shuffle.highlyCompressedMapStatusThreshold | 必须 ≥ spark.sql.adaptive.maxNumPostShufflePartitions，否则 AQE 倾斜优化可能失效；建议两参数设为相同 | 5000 | 与 maxNumPostShufflePartitions 一致 |
| AQE 相关 | spark.sql.adaptive.skewedJoinWithAgg.enabled | 开启 Join 后带聚合场景的倾斜优化 | true | true |
| AQE 相关 | spark.sql.adaptive.multipleSkewedJoin.enabled | 开启多表 Join 场景的倾斜优化 | true | true |
| 小文件合并 | spark.merge.files.byBytes.v2.enabled | 基于目标文件大小的新一代小文件合并方案，推荐使用 | false | true |
| 小文件合并 | spark.merge.files.byBytes.repartitionNumber | 小文件合并时的重分区数 | - | 1000 |
| 小文件合并 | spark.merge.files.byBytes.fileBytes | 合并后目标单文件大小（字节） | - | 256MB（268435456B） |
| 小文件合并 | spark.merge.files.byBytes.compressionRatio | 压缩比预估系数 | - | 3 |
| 小文件合并 | spark.sql.fragPartition.compactEnabled | 分区碎片自动合并，接入 ODS 数据时推荐开启 | false | true |
| 小文件合并 | spark.sql.fragPartition.threshold | 碎片文件检测阈值 | - | 256MB（268435456B） |
| 小文件合并 | spark.sql.fragPartition.expectedBytes | 合并后期望单文件大小 | - | 256MB（268435456B） |
| 小文件合并 | spark.sql.fragPartition.maxShuffleBytes | 执行 Shuffle 合并的最大数据阈值 | - | 256MB（268435456B） |
| 其他重要参数 | tqs.pbo.overwrite.enabled | 是否开启 PBO 参数自动优化；开启后可能覆盖用户自定义参数，导致配置不一致 | true | false（建议关闭，保证用户参数生效） |

主线理解：这些参数是通用 Spark 之外的平台增强，面试里能说出"虚拟核放大和 CPU 超发""Parquet/ORC 自适应切分控制第一阶段 Task 数""小文件按目标字节合并"这三条就够用。

**【面试追问链】**
- 追问1：`spark.vcore.boost.ratio` 开大会有什么风险？（1 核跑多 Task，复杂任务 OOM，需同步提高 executor 内存）
- 追问2：小文件合并核心是哪几个参数？（`spark.merge.files.byBytes.fileBytes` 目标 256MB、`repartitionNumber` 1000、`compressionRatio` 3）
- 追问3：为什么 `highlyCompressedMapStatusThreshold` 要 ≥ maxNumPostShufflePartitions？（否则 AQE 倾斜优化可能失效，建议两者设成相同）

---

### ⚪ 了解 15：特殊场景能用什么参数提升 Task 容错？（原文第 13 节）

**【核心结论】**
`spark.task.maxFailures=4`：TaskSetManager 记录 Task 失败次数，未超过最大重试次数就放回待调度池重跑，超过则整个 Application 失败；该次数由 `spark.task.maxFailures` 在 taskSchedulerImpl 初始化时控制，默认允许失败 4 次。数据量特别大、Shuffle 复杂、整体执行时间长但集群服务稳定性不佳的场景，可把它设到 5-6 以增强 Task 容错、保障整个任务执行。

---

## ✅ 自测清单

> 进度：0/15（✅ 0 / 🟨 0 / ⬜ 15）｜ 最近复习：— ｜ 待攻克：0

下表按必背 → 熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | Driver 内存和核数相关参数怎么配？ | 必背 | ⬜ | — | 未复习 |
| 2 | Executor 内存规格与核数配比怎么定？ | 必背 | ⬜ | — | 未复习 |
| 3 | 统一内存池与堆外内存相关参数怎么配？ | 必背 | ⬜ | — | 未复习 |
| 4 | 网络相关的超时与 RPC 消息参数怎么调？ | 必背 | ⬜ | — | 未复习 |
| 5 | DRA 动态资源分配十个参数怎么配？ | 必背 | ⬜ | — | 未复习 |
| 6 | 分区数与并行度参数怎么算？ | 必背 | ⬜ | — | 未复习 |
| 7 | 广播变量与广播 Join 阈值怎么配？ | 必背 | ⬜ | — | 未复习 |
| 8 | AQE 的三大特性参数集怎么调？ | 必背 | ⬜ | — | 未复习 |
| 9 | Shuffle 读写四个核心参数怎么调？ | 熟悉 | ⬜ | — | 未复习 |
| 10 | 推测执行四个参数怎么调？ | 熟悉 | ⬜ | — | 未复习 |
| 11 | 黑名单机制五个参数怎么调？ | 熟悉 | ⬜ | — | 未复习 |
| 12 | 本地化级别与四个等待参数怎么配？ | 熟悉 | ⬜ | — | 未复习 |
| 13 | DPP 动态分区裁剪三个参数怎么配？ | 熟悉 | ⬜ | — | 未复习 |
| 14 | 字节跳动 Dorado 有哪些定制化参数？ | 熟悉 | ⬜ | — | 未复习 |
| 15 | 特殊场景能用什么参数提升 Task 容错？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · 我们线上 Executor 规格的真实取值

我们集群单个 Executor 配的是 `--executor-memory ____`、`--executor-cores ____`，memory:cores 落在 ____ 这个比例上；`spark.executor.memoryOverhead` 实际给了 ____，原因是 ____。曾经因为 Executor 内存超过 ____ 出现过 ____ 分钟的 Full GC，后来改成 ____。

#### 2026-12-13 · 堆内、堆外与 fraction 的取舍

我们作业属于 ____ 型（缓存密集/计算密集/混合），`spark.memory.fraction` 最终定在 ____，`spark.memory.storageFraction` 定在 ____；`spark.memory.offHeap.enabled` 我们是 ____（开/关），开的时候 `spark.memory.offHeap.size` 给了 ____。踩过的坑是 ____，现象是 ____。

#### 2026-12-13 · 印象最深的一次参数相关故障

那次报错原文是 ____（例如 Container killed by YARN for exceeding memory limits / FetchFailedException / shuffle file not found），我判断是 ____ 参数不合适，先改 ____ 再改 ____，最后 ____ 恢复；这次之后我把 `spark.network.timeout` 设成了 ____。

**面试回顾**

被问到"你们 Spark 参数怎么调"时，我的开场是 ____，面试官顺着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Spark 的 ____ 参数和 ____ 放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- **上游基础**：09-06 Spark内存模型-统一内存管理与BlockManager
- **下游深入**：09-09 Spark场景调优-count(distinct)优化
- **下游深入**：09-10 Spark生产常见报错参考案例
- **被追问延伸**：09-05 Spark Shuffle机制-四类ShuffleManager与调优
- **被追问延伸**：09-07 SparkSQL核心原理-Catalyst优化器与Join策略
- **被追问延伸**：09-03 Spark Core核心原理-RDD血缘容错与OOM
