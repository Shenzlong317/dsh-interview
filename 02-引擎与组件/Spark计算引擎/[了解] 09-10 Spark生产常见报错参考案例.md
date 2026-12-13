# [了解] 09-10 Spark生产常见报错参考案例

## 📌 一句话总览

> 本文档是 Spark 生产报错案例清单：把 OOM、Shuffle、Executor Lost、数据倾斜、序列化、GC、资源调度、Checkpoint、Catalyst、Broadcast、日期兼容等 19 类常见错误，逐条给出典型报错文案、根本原因与解决方案。
>
> 面试里它不直接考"背报错"，而是被当作排障素材——问"线上作业挂了你怎么定位""OOM 和 GC 你怎么区分"，答案是先套 5S：**Spill 溢出、Skew 倾斜、Shuffle 数据重分区、Storage 存储、Serialization 序列化**。
>
> 考察频率 ★★☆☆☆ ｜ 必背点数 0/19 ｜ 建议时长 19min

---

## 🗺️ 知识地图

```text
Spark 生产常见报错参考案例
├── 一、内存与 GC 类
│   ├── 堆内存耗尽
│   │   ├── OutOfMemoryError（了解）
│   │   └── Java Heap Space Error（了解）
│   ├── GC 与磁盘溢写
│   │   ├── Long Garbage Collections(GC) Times（了解）
│   │   └── Disk Spilling Issues（了解）
│   └── 容器资源越界
│       └── Cluster Resource Overutilization（了解）
├── 二、Shuffle 与网络类
│   ├── Shuffle 拉取失败
│   │   └── Spark Shuffle Errors（了解）
│   └── 网络与广播超时
│       ├── Network Timeouts and Connection Errors（了解）
│       └── Broadcast Timeout Issues（了解）
├── 三、资源与调度类
│   ├── 执行器存活与作业调度
│   │   ├── Executor Lost（了解）
│   │   └── Job Stuck in Pending State（了解）
│   └── 执行计划低效
│       └── Poor Performance Due to Catalyst Optimization（了解）
├── 四、数据与序列化类
│   ├── 序列化失败
│   │   ├── Serialization Errors（了解）
│   │   └── Kryo Serialization Errors（了解）
│   └── 倾斜与分区不足
│       ├── Skewed Data（了解）
│       └── Insufficient Number of Partitions（了解）
└── 五、存储与结果正确性类
    ├── 存储与读写路径
    │   ├── Checkpointing Issues（了解）
    │   └── Poor Job execution with Hive SerDe-based R/W（了解）
    └── 结果正确性与兼容
        ├── Incorrect Results Due to DataFrame API Misuse（了解）
        └── Datetime Incompatibility Exception（了解）
```

---

## 📖 核心内容

### ⚪ 了解 1：最常见的 OutOfMemoryError（原文第 1 节）

**【核心结论】**
典型现象是 `ERROR Executor: Exception in task 7.0 in stage 6.0 (TID 439) java.lang.OutOfMemoryError`，堆栈落在 `java.io.ByteArrayOutputStream.hugeCapacity` 与 `JavaSerializationStream.writeObject`，发生在 driver 或 Executor 处理过程中耗尽内存时。根因是生产数据量明显高于 QA 环境、上游误差会让每日数据负载突然增加。处置方向：增加 Executor 和 driver 内存、用 DataFrame/DataSet 走 Catalyst Optimizer、持久化优先 `MEMORY_AND_DISK`（对节点故障极敏感时再考虑 `MEMORY_AND_DISK_2` 多重副本，生产中很少见）、开启动态资源分配、让预生产环境按数据量对齐生产。

---

### ⚪ 了解 2：Spark Shuffle Errors（原文第 2 节）

**【核心结论】**
典型现象是五类异常：`FetchFailedException: Failed to connect to host:port ShuffleMapStage has failed the maximum allowable number of times`、`BlockManagerException: Block not found`、`ShuffleFileNotFoundException`、`ShuffleBlockException`、`MetadataFetchFailedException: Missing an output location for shuffle 14 partition 0`。根因是 join/groupBy 导致跨分区数据分布不均、集群缩放造成 Executor loss 或 worker 下线、外部 shuffle 服务在 worker 上不可用、shuffle 文件过大带来高 I/O 与内存消耗。处置方向：增大 `spark.sql.shuffle.partitions`、用 `spark.io.compression.codec` 压缩（Snappy 平衡速度与压缩率、LZ4 为默认值、GZIP 追求高压比）、小数据集走广播 join、确认 `spark.shuffle.service.enabled=true`、调大 `spark.shuffle.file.buffer`、提高 `spark.executor.memoryOverhead` 与 `spark.executor.memory`、增大 `spark.shuffle.io.numConnectionsPerPeer`（这是源码中搜不到的拼接参数：`getConfKey("io.numConnectionsPerPeer")` 拼成 `spark.shuffle.` + suffix）。

---

### ⚪ 了解 3：Executor Lost（原文第 3 节）

**【核心结论】**
典型现象是 `Lost executor 1 on host: Executor heartbeat timed out after 128083 ms`。根因是 Executor 因硬件故障、网络问题或 YARN/Kubernetes 集群的容器驱逐而丢失。处置方向：调大 `spark.task.maxFailures` 允许更多重试、确认集群资源稳定且不超额分配、设置 `spark.speculation=true` 启用推测执行以缓解因执行过久导致 executor loss 的长尾任务。

---

### ⚪ 了解 4：Skewed Data（原文第 4 节）

**【核心结论】**
典型现象是 `Stage X contains a task with very large runtime: 1024.0s`。根因是分区之间数据分布不均导致负载失衡。处置方向：用 `repartition()` 或 `coalesce()` 调整分区、加盐引入随机键（`expr("rand() * 10").cast("int")` 后 `repartition(10, col("salt"))`）、使用自定义分区平衡数据分布。

---

### ⚪ 了解 5：Serialization Errors（原文第 5 节）

**【核心结论】**
典型现象是 `org.apache.spark.SparkException: Task not serializable`，发生在 Spark 无法序列化用户定义对象时（executor 之间传数据必需序列化）。根因是不可序列化的类、匿名函数或内部类捕获了不可序列化变量（闭包）、`transient` 关键字没被正确使用。处置方向：让自定义类实现可序列化特质、检查闭包中所有变量可序列化、避免在转换需要的字段上使用 `@Transient`、用 `ObjectOutputStream` 写一遍来测试类是否可序列化。

---

### ⚪ 了解 6：Long Garbage Collections(GC) Times（原文第 6 节）

**【核心结论】**
典型现象是 GC 次数增多导致性能骤降，并出现 `WARN TaskSetManager: Lost task X.X in stage Y.Y (TID Z, host, executor Y): ExecutorLostFailure (executor Y exited caused by one of the running tasks) Reason: Executor heartbeat timed out after 128083 ms`。根因是内存使用低效导致 GC 时间延长。处置方向：通过减少对象数量和对象大小降低 GC 成本，并用 `spark.executor.extraJavaOptions` / `spark.driver.extraJavaOptions` 调整 JVM 参数——`-XX:+UseG1GC`（默认是 `-XX:+UseParallelGC`）、`-XX:InitiatingHeapOccupancyPercent=35`、`-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps` 开 GC 日志、`-XX:OnOutOfMemoryError='kill -9 %p'`。

---

### ⚪ 了解 7：Incorrect Results Due to DataFrame API Misuse（原文第 7 节）

**【核心结论】**
典型现象是滥用 DataFrame API 导致逻辑错误与意外结果，例如 `WARN QueryExecution: org.apache.spark.sql.catalyst.analysis.UnresolvedException: Invalid call to xxx() after end()`。根因是误解了 DataFrame API 的行为，尤其是在懒惰计算中。处置方向：用 `explain` 检查执行计划调试 transformation、牢记 transformations 是 lazy 的只有 Action 才触发、期望多次使用同一 DataFrame 时先 `cache()` 避免冗余计算。

---

### ⚪ 了解 8：Java Heap Space Error（原文第 8 节）

**【核心结论】**
典型现象是 `java.lang.OutOfMemoryError: Java heap space`。根因是分配给 Spark 的 JVM 堆空间不足以处理当前数据量或转换、在内存不够的情况下处理大数据集。处置方向：调大 `spark.driver.memory` 和 `spark.executor.memory`、优化程序减少内存消耗、用 DataFrame 或 DataSet 代替 RDD 以获得更好的内存管理。

---

### ⚪ 了解 9：Insufficient Number of Partitions（原文第 9 节）

**【核心结论】**
典型现象是一组数据不平衡警告，如 `WARN TaskSetManager: Stage 5 contains a task with very large runtime: 1800.0s (Task 12.0 in stage 5.0, TID 70, host, executor 1)` 与 `INFO TaskSetManager: Task 12.0 in stage 5.0 (TID 70) has a skewed data partition. Time to process partition: 1800 seconds, compared to average: 200 seconds`，最终 `ERROR JobScheduler: Job 30 failed due to extreme variance in task execution times`。根因是分区数量太低导致数据分布不平衡、资源不足，以及高度数据倾斜或单分区数据量过大。处置方向：按上下文用 `repartition()` 或 `coalesce()` 均匀分区、通过 Spark Web UI 识别倾斜并相应调整、把 `spark.sql.shuffle.partitions` 设为更高值（例如 400）。

---

### ⚪ 了解 10：Network Timeouts and Connection Errors（原文第 10 节）

**【核心结论】**
典型现象是 `org.apache.spark.network.netty.NettyRpcEnv: Ignored failure: java.io.IOException: Connection timed out`。根因是 driver 和 executors 之间的网络延迟或失败、网络配置差或瞬态网络问题。处置方向：增大 `spark.network.timeout` 和 `spark.executor.heartbeatInterval` 以适应更长延迟、确保网络稳定并优化集群节点放置、调大 shuffle 重试参数 `spark.shuffle.io.maxRetries` 与 `spark.shuffle.io.retryWait` 给系统留出恢复时间。

---

### ⚪ 了解 11：Disk Spilling Issues（原文第 11 节）

**【核心结论】**
典型现象是 `WARN MemoryStore: Memory limit exceeded. Spilling to disk. Used memory: 80% of limit.` 一路走到 `ERROR BlockManager: Unable to store block in memory and disk spilling failed. Possible out-of-disk-space issue.`，任务因 disk spilling 失败。根因是内存不足迫使 Spark 把数据溢写磁盘、带来高 I/O 等待，以及内存使用低效或大型 shuffle 操作。处置方向：增大 `spark.executor.memory` 与 `spark.executor.memoryOverhead`、使用更多分区均匀分配数据并减少 shuffle 数据大小。

---

### ⚪ 了解 12：Job Stuck in Pending State（原文第 12 节）

**【核心结论】**
典型现象是作业长时间无进展：`WARN KubernetesPodScheduler: Pod spark-executor-0 is in pending state for more than 10 minutes`、`ERROR SparkContext: Job 12 has not progressed; all executor pods remain in the pending state`、`ERROR SparkContext: Job 12 failed due to timeout`。根因是集群资源受限（缺少可用 executors 或 cores）、集群设置错误如动态分配配置不当。处置方向：检查集群资源可用性并在必要时扩容、调整 `spark.dynamicAllocation.minExecutors` 与 `spark.dynamicAllocation.maxExecutors`、验证作业中没有死锁或等待 stage。

---

### ⚪ 了解 13：Checkpointing Issues（原文第 13 节）

**【核心结论】**
典型现象是 `java.io.IOException: Checkpoint directory is not set.`。根因是没有为需要检查点的算子指定检查点目录，或目录路径错误、不可访问。处置方向：用 `sc.setCheckpointDir` 设置检查点目录（比如 `s3://path/to/checkpoint/`），并确认目录可访问且具备写入权限。

---

### ⚪ 了解 14：Poor Performance Due to Catalyst Optimization（原文第 14 节）

**【核心结论】**
典型现象是查询执行计划次优导致长耗时：`ERROR DAGScheduler: Job 17 failed: Stage 5.0 in stage 5.0 failed 4 times, most recent failure: Lost task 5.0 in stage 5.0 (TID 248) (executor 4): Task took too long to execute. Likely due to an inefficient execution plan.`，日志里还有 `INFO QueryExecution: Analysis of query took 10s, but the execution took 50m.` 与 `Full Scan on a large dataset`、`Cartesian Product with large number of rows` 等计划提示。根因是 Catalyst 优化器生成了低效计划、joins/filters/aggregations 未按最优顺序执行。处置方向：用 `explain()` 分析和调试查询计划、重排 join 顺序或对小数据集用广播 join、join 之后避免不必要的转换和过滤。

---

### ⚪ 了解 15：Kryo Serialization Errors（原文第 15 节）

**【核心结论】**
典型现象是 `java.io.IOException: Kryo serialization failed`。根因是使用 Kryo 序列化框架时遇到复杂对象或不支持的数据类型、对象大于默认缓冲区大小。处置方向：用 `spark.kryo.classesToRegister` 注册常用类、对复杂或非标准对象扩展 `Kryo.Serializer` 并注册自定义序列化器、通过 `spark.kryoserializer.buffer` 和 `spark.kryoserializer.buffer.max` 调整缓冲区大小。

---

### ⚪ 了解 16：Cluster Resource Overutilization（原文第 16 节）

**【核心结论】**
典型现象是 Executor 被杀死或卡住：`ERROR Executor: Task 5.0 in stage 10.0 (TID 125) exceeded memory limits and was killed by Kubernetes.`、`ERROR KubernetesClient: Executor pod spark-executor-0 terminated unexpectedly with exit code 137`、`Pod spark-executor-0 was killed due to OOM (Out of Memory) by Kubernetes`。根因是集群资源不足以满足 job 需求、源设置错误导致资源争夺。处置方向：调整 Executor 内存、core 与动态分配以平衡利用率，按工作负载要求监控并扩展集群，用 `spark.yarn.executor.memoryOverhead` 和 `spark.executor.cores` 防止资源被过度利用。

---

### ⚪ 了解 17：Poor Job execution with Hive SerDe-based R/W（原文第 17 节）

**【核心结论】**
典型现象是性能退化：Spark Web-UI 中能看到过多任务，任务因 Hive SerDe 处理开销而变慢。根因是 `spark.sql.hive.convertMetastoreParquet` 被设为 false 时 Spark 用 Hive SerDe 读取 Parquet 表，比原生 Parquet 读取器效率低，损失了 Catalyst Optimizer 和 Tungsten 执行引擎的性能优势（该配置仅在需要与 Hive 特定 Parquet 格式或 SerDe 兼容时才有必要，例如把 int32 列当 int64 读）。处置方向：把 `spark.sql.hive.convertMetastoreParquet` 重新设为 true 恢复 Spark 原生 Parquet 读取器，或改为规范化 Schema 保证数据类型一致（例如把所有 int32 转成 int64）。

---

### ⚪ 了解 18：Broadcast Timeout Issues（原文第 18 节）

**【核心结论】**
典型现象是 `org.apache.spark.network.TimeoutException: Waiting for 1000 ms timed out`，广播数据无法在分配时间内送达所有 executor，导致作业失败或延迟。根因是广播变量超过默认超时限制、网络问题或节点之间通信缓慢。处置方向：把 `spark.sql.broadcastTimeout` 设为更大值、只对适合内存的数据集做广播 join 并检查广播数据大小、把 `spark.sql.autoBroadcastJoinThreshold` 设为 -1 以对超大数据集禁用广播 join。

---

### ⚪ 了解 19：Datetime Incompatibility Exception（原文第 19 节）

**【核心结论】**
典型现象是 `java.lang.IllegalArgumentException: Cannot decode the Parquet datetime value 1582-10-10T00:00:00.000 to 1970-01-01T00:00:00.000 due to datetime rebasing.`，Caused by 为 `Failed to decode the datetime value due to mismatched datetime format. Consider setting the spark.sql.legacy.parquet.datetimeRebaseModeInRead config to LEGACY to handle rebasing.`。根因是不同 Spark 版本使用的日期格式（Julian vs. Gregorian）之间不匹配。处置方向：设置 `spark.sql.legacy.parquet.datetimeRebaseModeInWrite` 与 `spark.sql.parquet.datetimeRebaseModeInRead` 处理日期转换，确保日期处理正确并兼容较旧数据格式。

---

## ✅ 自测清单

> 进度：0/19（✅ 0 / 🟨 0 / ⬜ 19）｜ 最近复习：— ｜ 待攻克：0

下表与核心内容编号一一对应，从上往下过即可；本文 19 条全部为"了解"档，按报错现象 → 根因 → 处置方向三要素自述。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 最常见的 OutOfMemoryError 是什么现象、根因与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 2 | Spark Shuffle Errors 有哪几类异常，怎么处置？ | 了解 | ⬜ | — | 未复习 |
| 3 | Executor Lost 报什么、为什么丢、怎么处理？ | 了解 | ⬜ | — | 未复习 |
| 4 | Skewed Data 的现象、根因与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 5 | Serialization Errors（Task not serializable）的原因和处置方向？ | 了解 | ⬜ | — | 未复习 |
| 6 | Long GC Times 为什么会导致 task 失败，JVM 参数怎么配？ | 了解 | ⬜ | — | 未复习 |
| 7 | 滥用 DataFrame API 为什么会产生错误结果，怎么排查？ | 了解 | ⬜ | — | 未复习 |
| 8 | Java heap space 错误和一般 OOM 有什么不同，怎么处置？ | 了解 | ⬜ | — | 未复习 |
| 9 | Insufficient Number of Partitions 的现象与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 10 | Network Timeouts 与 Connection Errors 怎么定位和调参？ | 了解 | ⬜ | — | 未复习 |
| 11 | Disk Spilling Issues 的现象、根因与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 12 | Job 一直卡在 Pending 状态是什么原因、怎么办？ | 了解 | ⬜ | — | 未复习 |
| 13 | Checkpoint directory is not set 怎么解决？ | 了解 | ⬜ | — | 未复习 |
| 14 | Catalyst 生成低效执行计划的表现与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 15 | Kryo serialization failed 的原因与调优参数？ | 了解 | ⬜ | — | 未复习 |
| 16 | Cluster Resource Overutilization 的现象与处置方向？ | 了解 | ⬜ | — | 未复习 |
| 17 | Hive SerDe 读写为什么会拖慢作业，怎么恢复原生读取？ | 了解 | ⬜ | — | 未复习 |
| 18 | Broadcast Timeout 怎么调，什么情况下该禁用广播 join？ | 了解 | ⬜ | — | 未复习 |
| 19 | Datetime Incompatibility Exception 的成因与 rebase 参数？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · OutOfMemoryError 与 Java heap space 的区分

我们线上真正撞到的是 ____，日志里先出现的是 ____ 那一行（`java.lang.OutOfMemoryError` 还是 `java.lang.OutOfMemoryError: Java heap space`），当时 `spark.executor.memory` 配的是 ____、`spark.executor.memoryOverhead` 配的是 ____，堆外和堆内到底是哪一侧先爆的，我是靠 ____ 判断的；最后把持久化级别从 ____ 改成 ____ 才压下去。

#### 2026-12-13 · Shuffle 报错的实际排查顺序

遇到 `FetchFailedException` / `ShuffleFileNotFoundException` 那次，我的排查顺序是看 Spark Web UI 的 ____ → 查 ____ 节点是否下线 → 确认 `spark.shuffle.service.enabled` 是不是 ____；`spark.sql.shuffle.partitions` 原值 ____、改后 ____，`spark.io.compression.codec` 我们用的是 ____（Snappy / LZ4 / GZIP），改完效果是 ____。

#### 2026-12-13 · Datetime rebasing 这类版本兼容坑

我们集群 Spark 版本是 ____，读写那张 Parquet 历史表时报的是 `____ due to datetime rebasing`，当时 `spark.sql.legacy.parquet.datetimeRebaseModeInRead` 设的是 ____、写入侧设的是 ____；之所以不敢直接开 LEGACY，是因为 ____。

**面试回顾**

被问到"线上 Spark 作业挂了你怎么排查"时，我的开场是先套 5S：____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把本文的报错案例和 ____ 放在一起记，最关键的区分点是 ____ 这一类（比如 OOM 是堆内不够、GC 是回收效率低、shuffle 是网络与磁盘链路）。

---

## 🔗 关联文档

- **上游基础**：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- **上游基础**：09-03 Spark Core核心原理-RDD血缘容错与OOM
- **下游深入**：09-05 Spark Shuffle机制-四类ShuffleManager与调优
- **下游深入**：09-06 Spark内存模型-统一内存管理与BlockManager
- **被追问延伸**：09-04 Spark RDD算子系列-常用算子与Shuffle判断
