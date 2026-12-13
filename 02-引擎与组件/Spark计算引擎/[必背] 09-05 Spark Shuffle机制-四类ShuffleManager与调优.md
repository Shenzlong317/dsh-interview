# [必背] 09-05 Spark Shuffle机制-四类ShuffleManager与调优

## 📌 一句话总览

> 本文档是 Spark Shuffle 专题：从"为什么必须有 Shuffle"讲到 Shuffle Write / Shuffle Read 两阶段、四代 ShuffleManager 演进（未优化 Hash → 优化 Hash → Sort → Bypass）、Sort 与 Hash / MapReduce 与 Spark 的横向对比，最后落到四个调优参数与数据清理、复用、fetch 细节。
>
> 面试里这章几乎必问，问法集中在"Sort 和 Hash 到底差在哪""为什么放弃 Hash""参数怎么调"，被追问时往往顺着写到磁盘文件数与 fetch 时机。
>
> 考察频率 ★★★★☆ ｜ 必背点数 3/19 ｜ 建议时长 37min

---

## 🗺️ 知识地图

```text
Spark Shuffle 机制
├── 一、定位：Shuffle 存在的必然性
│   ├── 为什么 Spark 计算必须 Shuffle（了解）
│   ├── 为什么需要文件合并（了解）
│   └── 为什么需要排序（了解）
├── 二、执行主线：Write 与 Read
│   ├── Shuffle 整体执行过程（熟悉）← 高频追问
│   └── Write / Read 的详细过程（熟悉）← 高频追问
├── 三、ShuffleManager 四代演进
│   ├── 未经优化的 HashShuffleManager（了解）
│   ├── 优化的 HashShuffleManager（了解）
│   ├── SortShuffleManager（了解）← 高频追问
│   └── Bypass 运行机制（了解）
├── 四、横向对比与选型理由
│   ├── 为什么放弃 Hash 选 Sorted-Based（熟悉）
│   ├── Sort Shuffle 与 Hash Shuffle 的区别（必背）← 高频追问
│   └── MapReduce 与 Spark 的 Shuffle 区别（必背）← 高频追问
├── 五、调优与运行时行为
│   ├── 四个核心调优参数（必背）
│   ├── Shuffle 数据什么时候被清理（了解）
│   └── Shuffle 复用（了解）
└── 六、Shuffle Read / fetch 细节
    ├── 何时 fetch（了解）
    ├── 边 fetch 边处理还是一次性 fetch（了解）
    ├── fetch 来的数据放在哪（了解）
    └── 怎么获得要 fetch 的数据位置（了解）
```

---

## 📖 核心内容

### 🔴 必背 1：Spark 的 Sort Shuffle 和 Hash Shuffle 有什么区别？（原文第 7 节）

**【一句话答案】**
Hash Shuffle 是"一个 Map 对多个 Reduce 直接写文件"，按 partition hash 分桶、默认不排序，文件数 = Map Task 数 × Reduce Task 数，小文件爆炸；Sort Shuffle 是"先排序、再合并写入一个 data 文件 + 一个 index 文件"，文件数通常只有 Map Task 数 × 2，是 Spark 默认且更适合大规模 Shuffle 的实现。

**【展开讲解】**

**写入阶段（Map 端）**

| | Sort Shuffle | Hash Shuffle |
| --- | --- | --- |
| 1 | Map 任务输出先写入内存排序缓冲区（按 partition 排序） | Map 任务输出直接按 partition hash 分桶到多个内存缓冲区 |
| 2 | 内存满或 Map 任务结束 → spill 到磁盘（分区内排序好的文件） | 内存满 → spill 到磁盘（每个 partition 一个文件） |
| 3 | 所有 spill 文件合并生成单个按 partition 排序的文件（Index 文件记录每个 partition 偏移） | 最终每个 partition 可能有多个 spill 文件，无额外排序，文件按写入顺序排列 |

**读取阶段（Reduce 端）**

- **Sort Shuffle**：① 通过 Index 文件获取对应 partition 数据偏移；② 一次性从 Map 输出文件读取按 partition 排序好的数据；③ 不需要再在 Reduce 端排序，可直接做 Aggregation/Join。
- **Hash Shuffle**：① 需要从每个 Map 输出目录读取对应 partition 的多个文件；② 读取顺序不保证有序；③ 若下游需要排序（如 sortByKey、reduceByKey 聚合），Reduce 端必须再做排序。

**总体区别**

| 对比项 | Hash Shuffle | Sort Shuffle |
| --- | --- | --- |
| 核心思想 | 按 Reduce 分区直接写文件 | 先排序，再合并写入 data/index 文件 |
| 文件数量 | Map Task 数 × Reduce Task 数 | 通常是 Map Task 数 × 2（1 个数据 + 1 个索引文件） |
| 是否排序 | 默认不强调排序 | 会按照分区组织，并进行排序或归并 |
| 小文件问题 | 非常严重 | 大幅缓解 |
| 磁盘 I/O | 文件多，I/O 开销大 | 文件少，顺序写更多 |
| Reduce 端读取 | 从大量文件中拉取数据 | 根据 index 精准读取 data 文件片段 |
| 适用场景 | 早期 Spark 简单实现 | Spark 生产环境默认方案 |
| 主要优势 | 实现简单 | 文件少、扩展性好、适合大规模 Shuffle |
| 主要缺点 | 小文件爆炸 | 排序和归并本身有一定 CPU 开销 |

**【面试追问链】**
- 追问1：Sort Shuffle 为什么能减文件？（一个 task 只对应一个磁盘文件，多个 spill 文件最后 merge 成 data + index）
- 追问2：Sort Shuffle 多出来的代价是什么？（强制排序，增加了排序与 shuffle 复杂度）
- 追问3：还有没有跳过排序的优化？（Bypass Merge Sort Shuffle，Reduce 分区数少且不需要聚合时可跳过排序）

**【易错点】**
- 把 Hash Shuffle 说成"就是没排序所以快"——它快在没有排序与归并，但代价是每个 Reduce 一个文件、小文件与 buffer 数量爆炸。

---

### 🔴 必背 2：MapReduce 的 Shuffle 和 Spark 的 Shuffle 有什么区别？（原文第 8 节）

**【一句话答案】**
MapReduce Shuffle 以稳定、确定、强容错为核心，Map 端溢写、Reduce 端拉取、归并排序三段固定，且强制按 Key 排序；Spark Shuffle 以性能和灵活性为核心，内存优先、Map 端可预聚合、输出 data/index 合并、可按需启用 Bypass 跳过排序，代价是复杂度更高（内存压力更大、Shuffle 数据丢失要靠 RDD 血统重算）。

**【展开讲解】**

**MapReduce Shuffle**

- 阶段划分清晰：Map 端溢写 → Reduce 端拉取 → 归并排序。
- Map 端：输出先写入环形内存缓冲区（既存实际数据也存元数据），达到阈值触发 Spill，按分区和 Key 排序后写磁盘临时文件；数据量大时产生多个 Spill，Map Task 结束前归并成最终 Map 输出文件。
- Reduce 端：通过网络从各 Map Task 所在节点拉取属于自己分区的数据，先入内存缓冲、不足再落盘，最后对来自不同 Map Task 的有序片段归并排序，形成 Reduce 输入。
- 优点：流程固定、行为可预期、容错模型清晰，适合超大规模、稳定性要求高的离线批处理。
- 缺点：磁盘 I/O 重，Map 端与 Reduce 端都可能多次溢写与归并；强制按 Key 排序，而很多场景只需要分组聚合，造成额外排序开销。

**Spark Shuffle**

- 同样是 Write + Read 两阶段，但更偏向性能优化与执行灵活性。
- Shuffle Write：优先在内存里分区、聚合、排序；reduceByKey、aggregateByKey 可在 Map 端先局部聚合，减少落盘与网络传输；内存不足才 Spill；每个 Map Task 通常生成一个 data 文件 + 一个 index 文件。
- Shuffle Read：下游 Reduce Task 按 MapOutputTracker 的元数据定位上游输出，再按 index 中的 offset 精准拉取自己分区的数据。
- 三个核心优化：① 内存优先；② 文件合并（data/index，避免大量小文件）；③ 按需优化（Bypass Shuffle 跳过排序；Tungsten 的高效内存管理、二进制数据处理与排序减少 JVM 对象开销）。

**【面试追问链】**
- 追问1：Spark 的灵活性具体体现在哪？（内存优先、Map 端可预聚合、Bypass 可跳过排序）
- 追问2：Spark 的"文件合并"省在哪？（每 Map Task 只一个 data + 一个 index，避免 M×R 个小文件）
- 追问3：Spark 灵活性的代价是什么？（内存管理压力更大；上游 Shuffle 数据丢失或 Stage 失败要按 RDD 血统重算上游 Stage）

**【易错点】**
- 只说"Spark 比 MapReduce 快"，讲不出三个具体优化点（内存优先 / 文件合并 / 按需优化）。

---

### 🔴 必背 3：Spark Shuffle 相关参数怎么调？（原文第 9 节）

**【一句话答案】**
四个参数：map 端缓冲 `spark.shuffle.file.buffer`（32K→64）、reduce 端缓冲 `spark.reducer.maxSizeInFlight`（48M→96）、拉取重试 `spark.shuffle.io.maxRetries`（3→6）、重试间隔 `spark.shuffle.io.retryWait`（5s→30）。

**【展开讲解】**

1. **调整 map 端缓冲区大小**：内存资源充足时可适当调大，以减少磁盘溢写次数、提高效率。参数配置：修改 `spark.shuffle.file.buffer=64`（默认 32K）。
2. **调整 reduce 端缓冲区大小**：内存充足时适当调大，可减少数据拉取次数、减少网络传输次数。参数配置：修改 `spark.reducer.maxSizeInFlight=96`（默认 48M）。
3. **调整 reduce 端拉取数据重试次数**：网络不稳定时，拉取重试次数超过阈值会导致任务失败，可适当调大以提高任务执行稳定性。参数配置：`spark.shuffle.io.maxRetries=6`（默认 3 次）。
4. **调整 reduce 端拉取数据等待间隔**：reduce 端拉取重试时会等待一段时间再重试，网络极不稳定时可适当增大该间隔，提高 shuffle 操作稳定性。参数配置：`spark.shuffle.io.retryWait=30`（默认 5s）。

**【面试追问链】**
- 追问1：调大 map 端 buffer 的直接收益是什么？（减少溢写次数，少落盘）
- 追问2：reduce 端 buffer 调大解决什么问题？（一次能拉更多数据，减少拉取次数与网络往返）
- 追问3：什么情况下调 maxRetries 和 retryWait？（网络抖动、拉取失败导致任务失败时）

**【易错点】**
- 记错默认值（32K / 48M / 3 次 / 5s），或把 reduce 端缓冲参数说成 `spark.shuffle.file.buffer`。

---

### 🟡 熟悉 4：能详细讲讲 Spark Shuffle 的执行过程吗？（原文第 2 节）

**【一句话答案】**
Spark 默认 SortShuffle 机制，执行过程拆成 Shuffle Write 与 Shuffle Read：前者在上游 Stage 末尾把中间结果按分区规则写出，并由 MapOutputTracker 记录位置；后者在下游 Stage 开始，按元数据去各 Executor 拉取自己分区的数据。

**【展开讲解】**

- **Shuffle Write（上游 Task）**：每个 ShuffleMapTask 先处理自己的输入数据，再按 Shuffle 依赖中的分区器（如 HashPartitioner、RangePartitioner）划分到目标 Reduce 分区，完成三个动作：① 对上游计算结果进行处理；② 按 Key 或分区规则划分到不同下游分区；③ 把中间结果写入 Executor 本地存储，由 BlockManager 统一管理。
- **MapOutputTracker（Driver 端）**：ShuffleMapTask 完成后把输出状态上报给 Driver，MapOutputTracker 维护 Map 输出的元数据——数据位于哪个 Executor、对应哪些 Block、每个 Reduce 分区的数据大小。下游 Task 本身不知道上游数据分布，必须先取元数据才知道去哪里拉；它不负责传输数据，只负责"告诉下游数据在哪"。
- **Shuffle Read（下游 Task）**：① 获取 Shuffle 元数据；② 定位上游 Shuffle Block；③ 通过网络拉取属于当前 Reduce 分区的数据；④ 对拉取到的数据进行合并、聚合、排序或后续计算。Shuffle Read 是网络 I/O 最集中的阶段，也是 Spark 作业性能瓶颈最常出现的环节之一。

**【面试追问链】**
- 追问1：MapOutputTracker 在 Driver 还是 Executor？（Driver 端，维护 Map 输出元数据）
- 追问2：Shuffle Write 只是写磁盘吗？（不是，是"计算 → 分区 → 写出"三个动作）
- 追问3：为什么说瓶颈常在 Shuffle Read？（网络 I/O 最集中）

---

### 🟡 熟悉 5：具体讲讲 Shuffle Write 和 Shuffle Read 的过程？（原文第 2.1 节）

**【一句话答案】**
Write 用 ExternalSorter 一类外部排序结构：写内存 → 达阈值 Spill（分区 + Key 排序）→ 循环 → 最后归并成 data 文件与 index 文件；Read 先向 MapOutputTracker 取元数据，再按 index 中的 offset 定向拉取分区数据。口诀：Write 分区、排序、溢写、归并；Read 定位、拉取、反序列化、计算。

**【展开讲解】**

**Shuffle Write 详细过程**

- 内部实现上 Sort Shuffle 通常使用类似外部排序器的结构（如 `ExternalSorter`），先把数据写入内存数据结构，按目标 Reduce 分区与 Key 的顺序组织；内存压力达阈值时触发 Spill——把内存数据排序后溢写到磁盘临时文件。
- 循环过程：① 数据进入内存缓冲区；② 达阈值触发 Spill；③ Spill 前按分区和 Key 排序；④ 排序后写入磁盘临时文件；⑤ 清空内存继续处理后续数据。
- 全部处理完后，磁盘上可能已产生多个 Spill 临时文件，内存中还残留部分未溢写数据，Spark 做最终归并，合并成完整的 Shuffle 输出文件。
- 每个 Map Task 通常输出两个核心文件：**data 文件**（保存该 Map Task 生成的所有 Shuffle 数据，不同 Reduce 分区的数据按分区顺序依次写入同一文件）；**index 文件**（保存每个 Reduce 分区在 data 文件中的偏移量，通过这些 offset 知道各区数据的起止位置）。

**Shuffle Reader 详细过程**

- 进入下游 Stage，每个 Reduce Task 先向 Driver 端 MapOutputTracker 获取 Shuffle 输出元数据（上游每个 Map Task 的输出位于哪个 Executor、对应哪些 Block），再按自己负责的 Reduce 分区编号去各 Executor 拉取。
- 关键在 index 文件：对每个上游 Map Task 的 data 文件，按 index 中的 offset 定位所需分区范围，从远端 Executor 拉取数据块；若数据就在本地 Executor，可直接本地读取。Shuffle Read 的核心不是读取全部数据，而是基于元数据和索引做定向拉取。

**【面试追问链】**
- 追问1：为什么必须有 index 文件？（data 文件里混着所有分区的数据，需要偏移量才能精准取某分区）
- 追问2：Spill 前为什么要先排序？（排序后才能按分区顺序写，并为后续归并与 Reduce 端免排序服务）
- 追问3：本地 Executor 上有数据还要走网络吗？（不用，直接本地读取）

---

### 🟡 熟悉 6：为什么 Spark 放弃了 HashShuffle，选择了 Sorted-Based Shuffle？（原文第 6 节）

**【一句话答案】**
因为 HashShuffle 在 shuffle 过程中产生大量小文件，严重制约 Spark 性能与水平扩展能力；解决的抓手就是减少 Mapper 端 shuffle writer 产生的文件数量，让集群规模能从几百台扩到几千甚至几万台。代价是 Mapper 端必须先排序（Bypass 可跳过），后来由 Tungsten-Sort Shuffle（钨丝排序）改进排序速度。

**【展开讲解】**

- 根本症结：大量小文件严重制约 Spark 的性能及水平扩展能力。
- 解决思路：减少 Mapper 端 shuffle writer 产生的文件数量，使 Spark 从几百台集群的规模瞬间变成可以支持几千台甚至几万台。
- sorted shuffle 的缺点：强制要求数据在 Mapper 端先排序（触发 bypass 机制可以跳过排序），因此排序速度有点慢。
- 演进：Tungsten-Sort Shuffle（俗称钨丝排序）对排序算法做了改进、优化了速度；目前已并入 Sorted Shuffle，Spark 引擎会自动识别程序需要的是 Sorted-Based Shuffle 还是 Tungsten-Sort Shuffle。
- 顺带一句"Spark Shuffle 优于 MapReduce Shuffle 的原因"：① 减少了磁盘 IO；② 可选的 shuffle 和排序。

**【面试追问链】**
- 追问1：HashShuffle 到底产生多少文件？（每个 ShuffleMapTask 产生 R 个，M 个则有 M×R 个）
- 追问2：Bypass 在整条演进线里是什么角色？（带 Hash 风格的回退方案，条件满足时跳过排序）
- 追问3：Tungsten-Sort 现在还在吗？（已并入 Sorted Shuffle，由引擎自动识别）

---

### ⚪ 了解 7：为什么 Spark 的计算过程需要 Shuffle？如果不发生 Shuffle 行不行？（原文第 1 节）

**【核心结论】**
Shuffle 是分布式计算中实现数据重新分布的必要机制：数据分散在不同节点，业务要按某个规则重组时就必然跨节点搬数据。常见触发场景有三类：① 按 Key 聚合（groupByKey、reduceByKey、aggregateByKey）；② 大表 Join（未提前同分布时按 Join Key 重分发）；③ 主动调整分区（repartition）。严格说只要涉及跨节点数据重组就无法完全避免，优化目标是避免无意义的 Shuffle、让必要的 Shuffle 尽可能少、尽可能轻——因为它带来较高的网络 I/O、磁盘 I/O 与序列化开销。

---

### ⚪ 了解 8：一般的 shuffle 过程为什么需要文件合并？（原文第 3 节）

**【核心结论】**
三个理由：① 内存放不下就溢写，多次溢写形成很多小文件，不合并会小文件泛滥、集群要额外资源管理；② 任务读取的文件数增多，打开的文件句柄数（引用数）也增多；③ 单个文件有序不代表全局有序，只有把小文件合并一起排序才全局有序。总结：减少系统管理小文件的开销。

---

### ⚪ 了解 9：一般的 shuffle 过程为什么需要排序？（原文第 4 节）

**【核心结论】**
① key 存在 combine 操作，排序后相同 key 放到一块方便合并；② reduce task 按 key 处理数据，不排序就得把所有数据里当前 key 的 value 全拿出来、每个 key 都要全量扫描一次，排序后可直接得到 value 集合；③ 按 key 顺序读取，读到文件末尾的 key 就标志处理完毕，否则还要额外逻辑记录哪些 key 处理完了。代价是很耗资源，有些业务其实并不需要排序，只是一般都会做。

---

### ⚪ 了解 10：未经优化的 HashShuffleManager 是怎么执行的？（原文第 5.1 节）

**【核心结论】**
流程：每条数据的 key 通过 hash 算出 hash 值，按下游 Stage 并行度（下一个 stage 的 task 个数）取余，reducer 再去 fetch 属于自己的那部分进入 shuffle read。两个缺点：① 产生的文件过多——每个 ShuffleMapTask 产生 R（reducer 个数）个小文件，M 个就是 M×R 个，Spark job 的 M 和 R 都很大，磁盘上会有大量数据文件；② 缓冲区占内存大——每个 ShuffleMapTask 要开 R 个 buffer，一个 JVM 上同时存在的 buffer 可达 cores×R 个、占用 cores×R×32 KB，8 核 1000 个 reducer 就是 256MB。

---

### ⚪ 了解 11：优化的 HashShuffleManager 改了什么？（原文第 5.2 节）

**【核心结论】**
相比未优化版本，就是让一个 Executor 中所有 task 共用一个 buffer 内存。缺点：虽然降低了小文件数量，但没有从根本上解决问题。补充：Spark 1.2 以后默认 ShuffleManager 改为 SortShuffleManager，Spark 2.0 起 Hash Based Shuffle 源码被删除，生产上使用要记清版本；理解 hash shuffle 仍有必要，因为知道它的弊端才能引出为什么用 Sort Shuffle。

---

### ⚪ 了解 12：SortShuffleManager 的执行流程是什么？（原文第 5.3 节）

**【核心结论】**
① 数据先写入内存数据结构（不同 shuffle 算子可能选用不同结构）；② 每写一条就判断是否达临界阈值，达到则溢写到磁盘（segment）并清空内存结构；③ 溢写前先按 key 对已有数据排序，再分批写入磁盘；④ 一个 task 处理过程中会发生多次溢写、产生多个临时文件；⑤ 最后 merge：把临时文件数据读出依次写入最终磁盘文件；⑥ 由于一个 task 只对应一个磁盘文件，下游各 task 的数据都在这一个文件里，因此会单独写一份索引文件，标识下游各 task 所需数据（排好序）在文件中的 start offset 与 end offset。优点：从根本上解决小文件问题；缺点：增加了排序与 shuffle 复杂度。

---

### ⚪ 了解 13：SortShuffle 的 bypass 运行机制是什么？（原文第 5.4 节）

**【核心结论】**
bypass 是 Sort Shuffle 提供的一个带 Hash 风格的回退方案：当 Reducer 端任务数少于 `spark.shuffle.sort.bypassMergeThreshold`（默认 200）时启用，相比 sort based shuffle 少了排序。其磁盘写机制在合并前与未优化 HashShuffleManager 一模一样（都要创建大量磁盘文件），最后做一个文件合并，因此最终磁盘文件少、shuffle read 性能更好。与普通 SortShuffleManager 的两点不同：① 磁盘写机制不同；② 不会进行排序。优点：既有 HashShuffleManager 的快（不需排序），又有 SortShuffleManager 不产生小文件的特点；缺点：使用场景受限、约束条件比较多。

---

### ⚪ 了解 14：Spark 的 Shuffle 数据什么时候会被清理？（原文第 10 节）

**【核心结论】**
Shuffle data 持久化在磁盘上，不清理会撑爆磁盘，一般分 3 种场景：① application 主动停止，清理其下全部 Shuffle data；② application 存活但某阶段 Shuffle data 不再需要——靠 Java GC 判断，宽依赖创建 ShuffleDependency 时以弱引用注册到 ContextCleaner，ContextCleaner 周期性地（`spark.cleaner.periodicGC.interval`，默认 30min）检查弱引用是否被回收，回收即说明不再被依赖、可清理，为避免久不 GC 还会定期调 `system.gc` 建议 GC；③ 机器异常掉电，application 来不及执行关闭逻辑，一般依赖 YARN 等外围清理机制（Spark on YARN 的 shuffle 位置就是 YARN 的 LOCAL_DIRS），或在外围加周期性检查程序清理非存活 application 的所有 shuffle 数据。

---

### ⚪ 了解 15：怎么理解 Spark 的 Shuffle 复用？（原文第 11 节）

**【核心结论】**
只要 application 一直运行，Shuffle 数据会在一段时间内被保存；后续再次触发 Action 用到以前的 shuffle 中间结果时，不会从源头重算而是复用中间结果——某种程度上 Shuffle 是一种特殊的缓存，再次触发 Action 会跳过前面的 Stage 直接读 Shuffle 数据，提高执行效率。若因机器宕机或磁盘问题导致部分中间数据丢失、无法访问，Spark 会根据 RDD 的依赖关系（血统）重新生成对应分区的 Task，重新计算丢失的数据。

---

### ⚪ 了解 16：在什么时候 fetch，是 parent stage 中一个 ShuffleMapTask 执行完还是等全部执行完？（原文第 12.1 节）

**【核心结论】**
等 parent stage 的所有 ShuffleMapTasks 结束后再 fetch。理论上一个 ShuffleMapTask 结束就可以 fetch，但为迎合 stage 概念（parent stages 没执行完，自己不能被提交执行），还是等全部执行完再 fetch。因为 fetch 来的 FileSegments 要先在内存做缓冲，一次 fetch 的 FileSegments 总大小不能太大，Spark 规定这个缓冲 buffer 不能超过 `spark.reducer.maxSizeInFlight`（默认 48MB）；一个 buffer 内一般含多个 Segment，若某个 Segment 特别大，一个就能填满甚至超过 buffer 界限。

---

### ⚪ 了解 17：边 fetch 边处理，还是一次性 fetch 完再处理？（原文第 12.2 节）

**【核心结论】**
边 fetch 边处理。本质上 MapReduce shuffle 阶段就是边 fetch 边用 combine() 处理，只是 combine() 处理的是部分数据；MapReduce 为了让进入 reduce() 的 records 有序，必须等全部数据 shuffle-sort 后再开始 reduce()。Spark 不要求 shuffle 后的数据全局有序，因此没必要等全部数据 shuffle 完成后再处理。

---

### ⚪ 了解 18：fetch 来的数据存放到哪里？（原文第 12.3 节）

**【核心结论】**
刚 fetch 来的 FileSegment 存放在 buffer 缓冲区；经过处理后的数据放在内存 + 磁盘上，使用的是 `ExternalAppendOnlyMap`。

---

### ⚪ 了解 19：怎么获得要 fetch 的数据的存放位置？（原文第 12.4 节）

**【核心结论】**
ShuffleMapStage 形成后，会把该 stage 最后一个 RDD 注册到 `MapOutputTrackerMaster.registerShuffle(shuffleId, rdd.partitions.size)`——这一步很重要，因为 shuffle 过程需要 MapOutputTrackerMaster 指示 ShuffleMapTask 输出数据的位置。因此 reducer 在 shuffle 时要向 driver 中的 MapOutputTrackerMaster 询问位置；每个 ShuffleMapTask 完成时会把 Segment 的存储位置信息汇报给 MapOutputTrackerMaster。

---

## ✅ 自测清单

> 进度：0/19（✅ 0 / 🟨 0 / ⬜ 19）｜ 最近复习：— ｜ 待攻克：0

下表按必背 → 熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | Spark 的 Sort Shuffle 和 Hash Shuffle 有什么区别？ | 必背 | ⬜ | — | 未复习 |
| 2 | MapReduce 的 Shuffle 和 Spark 的 Shuffle 有什么区别？ | 必背 | ⬜ | — | 未复习 |
| 3 | Spark Shuffle 相关参数怎么调？四个参数的默认值是多少？ | 必背 | ⬜ | — | 未复习 |
| 4 | 能详细讲讲 Spark Shuffle 的执行过程吗？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | 具体讲讲 Shuffle Write 和 Shuffle Read 的过程？（字节） | 熟悉 | ⬜ | — | 未复习 |
| 6 | 为什么 Spark 放弃了 HashShuffle，选择了 Sorted-Based Shuffle？ | 熟悉 | ⬜ | — | 未复习 |
| 7 | 为什么 Spark 的计算过程需要 Shuffle？如果不发生 Shuffle 行不行？ | 了解 | ⬜ | — | 未复习 |
| 8 | 一般的 shuffle 过程为什么需要文件合并？ | 了解 | ⬜ | — | 未复习 |
| 9 | 一般的 shuffle 过程为什么需要排序？ | 了解 | ⬜ | — | 未复习 |
| 10 | 未经优化的 HashShuffleManager 是怎么执行的？ | 了解 | ⬜ | — | 未复习 |
| 11 | 优化的 HashShuffleManager 改了什么？ | 了解 | ⬜ | — | 未复习 |
| 12 | SortShuffleManager 的执行流程是什么？ | 了解 | ⬜ | — | 未复习 |
| 13 | SortShuffle 的 bypass 运行机制是什么？ | 了解 | ⬜ | — | 未复习 |
| 14 | Spark 的 Shuffle 数据什么时候会被清理？ | 了解 | ⬜ | — | 未复习 |
| 15 | 怎么理解 Spark 的 Shuffle 复用？ | 了解 | ⬜ | — | 未复习 |
| 16 | 在什么时候 fetch，等一个还是一批 ShuffleMapTask？ | 了解 | ⬜ | — | 未复习 |
| 17 | 边 fetch 边处理，还是一次性 fetch 完再处理？ | 了解 | ⬜ | — | 未复习 |
| 18 | fetch 来的数据存放到哪里？ | 了解 | ⬜ | — | 未复习 |
| 19 | 怎么获得要 fetch 的数据的存放位置？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-12 · 线上 Shuffle 参数实际改过的值

我们集群 `spark.shuffle.file.buffer` 实际配的是 ____，改之前在 ____ 的作业上出现过 ____ 次溢写；`spark.reducer.maxSizeInFlight` 我们配 ____。调完之后 Fetch Failed 的报错是 ____，最后定位到 ____。

#### 2026-12-12 · 遇到过的 Shuffle 相关故障

那次故障的现象是 ____（任务卡在 ____ 阶段 / 报 ____），排查路径是看 ____ → ____ → ____，根因是 ____，处理动作是 ____，恢复后用了 ____ 时间。

#### 2026-12-12 · 版本与 ShuffleManager 的对应关系

我实际用过的 Spark 版本是 ____，当时默认的 ShuffleManager 是 ____；我们有没有显式设过 `spark.shuffle.manager=____`，原因是 ____。

**面试回顾**

被问到 Shuffle 那题时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Spark Shuffle 和 ____ 放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- **上游基础**：09-03 Spark Core核心原理-RDD血缘容错与OOM
- **下游深入**：09-04 Spark RDD算子系列-常用算子与Shuffle判断
- **被追问延伸**：10-xx Spark 数据倾斜与 Shuffle 调优实战（待建）
