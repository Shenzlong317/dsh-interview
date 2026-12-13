### 🔴 必背 2：Executor 的内存规格与核数怎么配？（原文第 2 节）

**【一句话答案】**
资源规格三件套：`--executor-memory`（推荐 8-16GB，最好不超过 64GB、不低于 4GB）、`--executor-cores`（memory:cores 建议 1:2~1:4，一核对应一个 Task）、`--num-executors`（公司普遍开了 DRA 后很少手配）。

**【展开讲解】**

1. **`--executor-memory`（`spark.executor.memory`）** — 默认值：原文未给出（待补充） — 作用：最终设置到 Executor JVM 的 Heap 大小，对应 `-Xmx` 和 `-Xms`；几乎所有运行时性能相关内容都或多或少间接和内存大小相关 — 生产建议：受机器配置、运行环境、资源共享、JVM GC 效率影响，并非多多益善。

按数据规模和作业类型推荐：

| 场景分类 | 数据规模 | 作业类型 | Executor 内存 | 核心数 | Overhead | 分区数 | 关键优化点 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 小规模测试 | ≤100GB | 开发测试 | 4GB | 2 | 1GB | 50-100 | 快速启动，低资源消耗 |
| ETL 批处理 | 100GB-1TB | 数据清洗 | 8GB | 4 | 2GB | 200-400 | 避免 Spill，I/O 优化 |
| 大规模批处理 | 1TB-10TB | 数据加工 | 12GB | 4 | 3GB | 400-800 | 内存优化，GC 调优 |
| 超大规模 | >10TB | 全量计算 | 16-24GB | 4-8 | 4-6GB | 800-2000 | 分而治之，动态分配 |
| 交互式查询 | 任意 | Notebook | 8-16GB | 4-8 | 2-4GB | 100-200 | 快速响应，结果收集 |

按集群环境推荐：

| 集群类型 | 节点配置 | Executor 内存 | 核心数 | Overhead | Executor/节点 | 推荐理由 |
| --- | --- | --- | --- | --- | --- | --- |
| 小规模集群 | 8核32GB | 4-8GB | 2-4 | 1-2GB | 2-4 | 资源受限，避免 OOM |
| 中等集群 | 16核64GB | 8-12GB | 4 | 2-3GB | 3-4 | 黄金比例，通用性好 |
| 大规模集群 | 32核128GB | 12-16GB | 4-8 | 3-4GB | 4-6 | 高并发，高吞吐 |
| 超大规模 | 64核256GB | 16-24GB | 4-8 | 4-6GB | 6-8 | 分而治之，避免大 GC |

一线大厂实战配置：字节跳动（推荐系统）15G-25G / 5-7 核 / 2-3GB Overhead，CPU 超发 + 动态 Overhead；腾讯（广告计算）12-16GB / 4-5 核 / 3-4GB，小 Executor 策略 + 高 Overhead；阿里（电商分析）16GB / 4 核 / 4GB，1:4 比例 + AQE 深度优化；美团（实时风控）8GB / 4 核 / 2GB，流批一体 + 状态管理；拼多多（用户画像）12GB / 4 核 / 3GB，列存优化 + 向量化计算；京东（物流调度）16GB / 4 核 / 4GB，动态资源分配 + 混合部署。

两条硬约束：Executor 内存最好不要超过 64GB，否则可能导致长时间 Full GC；最好不要低于 4GB，否则可能导致频繁 Spill。

2. **`--executor-cores`** — 默认值：原文未给出（待补充） — 作用：每个 Executor 能支持的 Task 并行数量取决于其 CPU Core 数，默认一个 core 对应一个 Task；如 `--executor-cores 2` 表示每个 Executor 2 核、最多并行 2 个 Task — 生产建议：`memory:cores` 一般建议在 1:2 或 1:4 之间。阿里 1:4（4GB/核心，通用批处理）、腾讯 1:3（3GB/核心，流处理/实时计算）、字节 1:5（5GB/核心，机器学习/图计算）、美团 1:2.5（2.5GB/核心，ETL/数据清洗）。核心数过多 → 每个任务内存不足 → 频繁 Spill；核心数过少 → 内存浪费 → 资源利用率低。三类典型问题：CPU 利用率过低（<50%，减 cores、优化本地性、用 AQE 处理倾斜）、频繁 Full GC（减 cores、堆外存大对象、GC 改 G1GC）、长尾任务严重（减 cores、repartition 或自定义分区器、开 AQE 倾斜处理）。

3. **`--num-executors`** — 默认值：原文未给出（待补充） — 作用：设置有多少个 Executor — 生产建议：现在一般用得比较少，因为一般公司基本都开启了 DRA 属性。

**【面试追问链】**
- 追问1：Executor 内存为什么不能一味加大？（超过 64GB 容易长时间 Full GC，低于 4GB 容易频繁 Spill，还受机器配置与 GC 效率约束）
- 追问2：memory:cores 怎么定？各厂口径差在哪？（1:2~1:4；阿里 1:4、腾讯 1:3、字节 1:5、美团 1:2.5）
- 追问3：cores 配多了会怎样？（每任务分到的内存少了，频繁 Spill，长尾更明显）

**【易错点】**
- 把 Executor 内存开到 64GB 以上——长时间 Full GC，收益被吃掉。

---

### 🔴 必背 3：统一内存池与堆外内存怎么配？（原文第 2 节）

**【一句话答案】**
四个内存参数：`spark.executor.memoryOverhead` 兜堆外（默认 `max(0.1 * executorMemory, 384)M`，大 Shuffle 取 15%-20%）、`spark.memory.offHeap.enabled`（默认 false）配 `spark.memory.offHeap.size` 解 GC 瓶颈、`spark.memory.fraction`（默认 0.6）定统一内存池大小、`spark.memory.storageFraction`（默认 0.5）定存储/执行初始边界。

**【展开讲解】**

1. **`spark.memory.offHeap.enabled` / `spark.memory.offHeap.size`** — 默认值：`enabled` 默认 false（关闭）、`size` 单位为字节 — 作用：支持 Tungsten 项目（提升内存与 CPU 利用率，使性能达到硬件极限），开启后设置堆外内存大小 — 生产建议：

| 场景 | 理由 | 推荐配置 |
| --- | --- | --- |
| 大内存作业 | Executor 内存 > 32GB，GC 成为瓶颈 | 堆外内存占 20%-40% |
| 缓存密集型 | 大量 RDD 缓存，堆内 GC 频繁 | 堆外内存存储缓存数据 |

大厂经验：字节跳动推荐系统关闭该参数主要是 GC 暂停影响推荐延迟，开启并设为 6GB 后 GC 暂停减少 80%、P99 延迟降低 40%；阿里云 MaxCompute 针对大内存作业的 GC 瓶颈设为 12GB（应对大规模 Join、Sort），Full GC 频率从每小时 10 次降至 1 次。

2. **`spark.executor.memoryOverhead`** — 默认值：`max(0.1 * executorMemory, 384)M` — 作用：YARN、K8s 部署模式下 Container 预留的堆外内存，用于创建 Java Object 时的额外开销、Native 方法调用、线程栈、NIO Buffer 等（如 Shuffle 用 Netty 传输时申请的堆外缓存 PooledByteBufAllocator、AbstractByteBufAllocator），很多地方也称"直接内存" — 生产建议：

| 作业类型 | Executor 内存 | 推荐 Overhead | 比例 | 理论依据 |
| --- | --- | --- | --- | --- |
| 轻量 ETL | 4-8GB | 512MB-1GB | 10%-15% | 基础开销为主 |
| 通用批处理 | 8-16GB | 1-2GB | 10%-15% | 平衡稳定性与资源 |
| 大规模 Shuffle | 16-32GB | 3-6GB | 15%-20% | NIO 缓冲区需求高 |

- 版本沿革：该参数在 Spark 2.3 前叫 `spark.yarn.executor.memoryOverhead`，尚未完全废弃；若配置了 `spark.executor.memoryOverhead` 就用它，若没配置但配置了 `spark.yarn.executor.memoryOverhead`，则取后者并给出警告。
- 大厂经验：阿里 MaxCompute 新开作业用 15% 固定比例，运行后按实际峰值调整，Container 被杀频率 < 0.1%；字节推荐系统批处理作业配 15%-20%。

3. **`spark.memory.fraction`** — 默认值：0.6 — 作用：统一内存管理的核心参数，定义 Executor 堆内内存中用于计算和缓存的内存比例；统一内存池大小 =（堆内存 − 预留内存）× `spark.memory.fraction` — 生产建议：提高该参数可让统一内存池更大 → ①增大缓存容量、提高缓存命中率、减少磁盘 I/O；②增加执行内存，对 Join、GroupBy、shuffle 效果明显。缓存密集型 0.7-0.8、计算密集型 0.6-0.7、混合型默认 0.6、列式存储可降到 0.5-0.6，建议从默认值 0.6 起步小步快跑。

   - 关联参数 **`spark.shuffle.spill.numElementsForceSpillThreshold`** — 默认值：默认不需要设置（Spark 会在内存 Pool 不足时自动 Spill） — 作用：在 shuffle、smj、aggr、windows、cartesian 中指定每计算 n 条数据强制 spill；某些内存不足场景下可增强内存稳定性。以下参数本质上仍在调用它：`spark.sql.windowExec.buffer.spill.threshold`（window 算子）、`spark.sql.sortMergeJoinExec.buffer.spill.threshold`（smj 算子）、`spark.sql.cartesianProductExec.buffer.spill.threshold`（cartesian）。
   - 关联参数 **`spark.sql.sortMergeJoinExec.buffer.in.memory.threshold`** — 默认值：非常大（即 match 数据全部使用内存） — 作用：SortMergeJoin 中某一侧某个 key match 另一侧数据条数非常多时，用它判断是否需要 Spill；特殊场景下可能出现 OOM。
   - 关联参数 **`spark.shuffle.spill.diskWriteBufferSize`** — 默认值：1024*1024 — 作用：spill 写数据时 SpillWriter 维护的 buffer，用于缓存大量小内存记录、合并溢写过程提升效率；溢写次数非常多时为提升稳定性可适当降低该 buffer 大小。

4. **`spark.memory.storageFraction`** — 默认值：0.5（50%） — 作用：从 Spark 1.6.0 起的 Unified Memory Manager（UMM）中，执行内存与存储内存的初始边界由它设置；这只是初始大小，UMM 下两者动态可互相抢占 — 生产建议：很多同学觉得该参数不用调，这是错误认知。初始存储内存更大 → 缓存容量更大、命中率更高，IO 密集型不用一开始就向执行内存借用；CPU 密集型若初始存储内存过大，执行内存需反复借用、增加判断逻辑、影响执行效率。

| 数据特征 | 推荐 storageFraction | 优化策略 |
| --- | --- | --- |
| 小数据集多次重用 | 0.7-0.8 | 全部缓存，避免重复计算 |
| 大数据集部分重用 | 0.5-0.7 | 缓存热点数据，LRU 管理 |
| 列式存储格式 | 0.4-0.5 | 列存压缩高，可减少缓存 |
| 宽表处理 | 0.5-0.6 | 选择性缓存常用列 |
| Join 键值重复 | 0.6-0.7 | 缓存构建表，加速 Join |
| 频繁 Shuffle | 0.4-0.5 | 优先保证执行内存 |

   按重用性决策：高重用性（迭代算法、交互查询）0.6-0.8；中等重用性（复杂 ETL、SQL 分析）0.5-0.6；低重用性（一次性 ETL、流处理）0.4-0.5；无重用性（Map-only、简单 ETL）0.3-0.4。结合计算模式：Shuffle-heavy 适当降低、Join-heavy 适中、Cache-heavy 提高。结论收敛：缓存密集型 0.6-0.8、计算密集型 0.3-0.5、混合型 0.5 左右。
   - SMM（Spark 3.x 起已被淘汰，但老版本仍需知道）：存储内存由 `spark.storage.memoryFraction` 配置、默认 0.6，执行内存由 `spark.shuffle.memoryFraction` 配置、默认 0.2，两者比值固定，配比原则同上。

**【配置模板】**（原文 offHeap 通用配置、fraction 大厂策略与四组组合参数）

```properties
# 通用配置建议 — 中等规模作业
spark.executor.memory=16g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=4g  # 25%比例

# 通用配置建议 — 大规模作业
spark.executor.memory=32g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=12g # 37.5%比例
```

```text
阿里巴巴 MaxCompute：
理论基础：基于负载特征的动态调整
配置策略：
  - OLAP查询：fraction=0.7，存储比例=0.6
  - ETL作业：fraction=0.65，存储比例=0.5
  - 机器学习：fraction=0.75，存储比例=0.7
监控指标：缓存命中率>80%，溢写率<5%

字节跳动推荐系统：
理论基础：混合负载的资源隔离
配置策略：
  - 实时训练：fraction=0.7，优先执行内存
  - 离线训练：fraction=0.8，优先存储内存
  - A/B测试：使用动态fraction调整
创新点：基于强化学习的自动调参

腾讯广告计算：
理论基础：成本与性能的平衡
配置策略：
  - 核心业务：fraction=0.75，保证性能
  - 非核心业务：fraction=0.6，节省资源
  - 特殊场景：使用堆外内存补充
效果：资源利用率提升30%，成本降低20%

美团物流优化：
理论基础：时间与空间的权衡
配置策略：
  - 路径计算：fraction=0.7，缓存路网数据
  - 订单分配：fraction=0.65，平衡计算与缓存
  - 实时调度：fraction=0.6，低延迟优先
监控：95%任务在内存中完成
```

```properties
# 1、缓存优化组合：
spark.memory.fraction=0.7
spark.memory.storageFraction=0.7
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=4g

# 2、计算优化组合：
spark.memory.fraction=0.7
spark.memory.storageFraction=0.4
spark.shuffle.compress=true
spark.shuffle.spill.compress=true

# 3、混合负载优化：
spark.memory.fraction=0.6
spark.memory.storageFraction=0.5
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true

# 4、大内存作业优化：
spark.memory.fraction=0.8
spark.memory.storageFraction=0.6
spark.executor.memory=32g
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=8g
```

**【面试追问链】**
- 追问1：`spark.memory.fraction` 和 `spark.memory.storageFraction` 是什么关系？（前者定统一内存池占堆内多大比例，后者定池内存储与执行的初始边界，UMM 下边界可互相抢占）
- 追问2：什么时候该开堆外内存？（Executor 内存 > 32GB 且 GC 成瓶颈、或缓存密集导致堆内 GC 频繁，取堆内的 20%-40%）
- 追问3：memoryOverhead 不够会怎样？（容器被 YARN/K8s 按 Cgroup 限制从外部 kill，表现为 Executor Lost）

**【易错点】**
- 把 `spark.memory.fraction` 当成"存储内存比例"（那是 `storageFraction` 的活），或以为 `storageFraction` 是硬边界——UMM 下只是初始边界。
- 忘了 `spark.executor.memoryOverhead` 的默认值是 `max(0.1 * executorMemory, 384)M`，把固定 384MB 当默认值。

---
