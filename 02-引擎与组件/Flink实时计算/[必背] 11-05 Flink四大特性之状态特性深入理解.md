# [必背] 11-05 Flink四大特性之状态特性深入理解

## 📌 一句话总览

> 这篇文档把"状态"这条线一次讲透：State 与 Checkpoint 的关系、Managed 与 Raw 的区别、托管状态按作用域分成的 Operator State 与 Keyed State、五类 Keyed State 接口与三类 Operator State 结构、两类状态后端及其选型，最后补上 State TTL 与扩缩容时的状态重分配（KeyGroup）。
>
> 面试里状态是贯穿初级到资深的必考题：Keyed State 与 Operator State 的差别、状态后端怎么选、maxParallelism 的坑，是实时岗二面绕不开的三处深挖点。
>
> 考察频率 ★★★★★ ｜ 必背点数 4/11 ｜ 建议时长 35min

---

## 🗺️ 知识地图

```text
Flink 状态特性深入理解
├── 一、状态的定位
│   ├── State 是什么，和 Checkpoint 什么关系（熟悉）← 高频追问
│   └── 有状态与无状态计算的边界（了解）
├── 二、状态的分类
│   ├── Managed State 与 Raw State 的差异（了解）
│   ├── 托管状态按作用域：Operator State 与 Keyed State（必背）← 高频追问
│   └── maxParallelism 与 KeyGroup（了解）
├── 三、状态的数据结构
│   ├── Keyed State 的五种接口与 StateDescriptor（必背）← 高频追问
│   └── Operator State 的三种结构与重组策略（必背）← 高频追问
├── 四、状态后端
│   ├── 两类状态后端与默认值（必背）← 高频追问
│   └── 选型：内存换吞吐 vs 磁盘换规模（熟悉）← 高频追问
└── 五、状态的治理与伸缩
    ├── State TTL 与过期清理（熟悉）
    └── 扩缩容时的状态重分配（熟悉）← 高频追问
```

---

## 📖 核心内容

### 🔴 必背 1：托管状态（Managed State）怎么分类？Operator State 与 Keyed State 有什么区别？（原文第 4 节）

**【一句话答案】**
Managed State 按是否有 key 分两类：**Operator State**（每个状态与一个并发实例/子任务绑定，流入该子任务的数据都能访问和更新，如 Kafka Connector 用它维护 partition 到 offset 的映射）和 **Keyed State**（只能用在 KeyedStream 上，逻辑上绑定 `<算子并发实例, key>` 二元组，按 **Key Group** 管理，Key Group 是分发 Keyed State 的最小单元、数目等于作业的最大并发数）。

**【展开讲解】**

- **算子状态（operator state）。** 也叫 non-keyed state：每个 operator state 与一个并发实例绑定，流入这个算子子任务的数据可以访问和更新这个状态；Kafka Connector 是典型例子，每个 Kafka 消费者的并发在 Operator State 中维护一个 topic partition 到 offset 的映射。并发改变后 Operator State 会重新分发，分发策略与 Keyed State 不同。
- **键控状态（keyed state）。** 通常与 key 相关，仅可用在 KeyedStream 的方法和算子上，可以看作"分区或共享的 Operator State"：每个 key 只出现在一个分区（由一个 subtask 处理），逻辑上绑定唯一二元组 `<算子并发实例, key>`，因为每个 key 只属于一个并发，简化为 `<算子, key>`。Keyed State 按 Key Group 管理，执行中每个 keyed operator 对应一个或多个 Key Group。
- **key 是什么。** 就是 SQL 中 groupBy / partitionBy 的字段，key 的值是这些字段组成的 Row 的字节数组；每个 key 有自己的 State，key 之间不可见；一个算子子任务可以处理一到多个 key，各自对应自己的状态。
- **访问范围。** Flink 为每个 key 维护一个状态实例，并把相同键的数据都分区到同一个算子任务；任务处理一条数据时会自动把状态访问范围限定为当前数据的 key。因此 Keyed State 很像一个分布式 key-value map，只能用于 keyBy 算子之后。

**【面试追问链】**
- 追问1：BroadcastState 属于哪一类？（它是特殊的 Operator State，不是 Keyed State）
- 追问2：Key Group 是什么？数目由谁决定？（Keyed State 分发的最小单元，数目等于 maxParallelism）
- 追问3：为什么 Keyed State 只能用在 keyBy 之后？（状态访问范围被限定为当前数据的 key，没有 key 就无从取值）

**【易错点】**
- 把 Operator State 说成"每个 key 一份"——它是每个算子子任务一份，与 key 无关。
- 忽略 Keyed State 必须落在 KeyedStream 上，答成"任何算子都能用 Keyed State"。

---

### 🔴 必背 2：Keyed State 有哪几种？分别怎么用？（原文第 6 节）

**【一句话答案】**
Flink 为 KeyedStream 提供五种状态接口：**ValueState**（单值）、**ListState**（列表）、**MapState**（Key-Value map）、**ReducingState**（单元素，add 时用 ReduceFunction 与已有状态合并）、**AggregatingState[IN, OUT]**（单元素，输入输出类型可不同）；使用前必须先创建 **StateDescriptor** 描述状态名与数据结构，五种状态都有 `clear()` 方法清除当前 key 下的状态。

**【展开讲解】**

- **ValueState[T]。** 最基础的单一变量状态，T 可以是 Double、String 或自定义复杂结构。
- **ListState[T]。** 以列表形式组织数据，方法使用方式与一般 List 类似。
- **ReducingState[T]。** 与 ListState 同属 MergingState，但只有一个元素；新元素通过 `add(value: T)` 加入后，与已有状态元素用 ReduceFunction 合并为一个元素并更新到状态里；归约函数在 `ReducingStateDescriptor` 中通过传入 ReduceFunction 定义，所以状态类型与输入数据类型一致。
- **AggregatingState[IN, OUT]。** 同属 MergingState，也只有一个元素，但与 ReducingState 不同的是输入和输出类型可以不一样；与窗口上的 ReduceFunction / AggregateFunction 很像，都是把新元素与已有元素做聚合。
- **MapState[K, V]。** 存储一个 Key-Value map，功能与 Java 的 Map 几乎相同。
- **StateDescriptor 与序列化。** StateDescriptor 描述状态的名字和数据结构：名字用来区分同一算子内的多个状态（各需不同名字）；数据结构必须指定，因为 Flink 要据此序列化/反序列化以支持 Checkpoint 与恢复。对应可创建 ValueStateDescriptor、ListStateDescriptor、AggregatingStateDescriptor、ReducingStateDescriptor、MapStateDescriptor。
- **两个易忘点。** 状态对象仅用于与状态交互，状态本身不一定在内存，也可能在磁盘或其他位置；从状态取到的值取决于输入元素代表的 key，不同 key 调同一接口可能得到不同值。

**【面试追问链】**
- 追问1：ReducingState 与 AggregatingState 的区别？（前者输入输出同类型、用 ReduceFunction；后者 IN/OUT 可不同、用 AggregateFunction）
- 追问2：为什么要 StateDescriptor？（描述状态名与数据结构，Flink 据此序列化以支持 Checkpoint 与恢复；同一算子内多个状态名字必须不同）
- 追问3：`clear()` 清理的是谁的状态？（当前输入元素 key 下的状态）

**【易错点】**
- 以为状态一定在内存里——它取决于状态后端，可能在磁盘或其他位置。
- 忘记状态与 key 绑定，答成"同一接口在所有 key 上取到同一个值"。

---

### 🔴 必背 3：Operator State 有哪几种？扩缩容时怎么重组？（原文第 7 节）

**【一句话答案】**
Operator State 有三种：**ListState**（每个并行子任务一个 list，重组时把所有元素收集成一个大 list 后按**轮询 round-robin 均匀分配**，即 even-split redistribution）、**UnionListState**（重组时把完整大 list **广播**给每个子任务，由用户自行选择用/丢，即 union redistribution）、**BroadcastState**（map 结构，所有子任务状态相同，用于广播流 + 非广播流输入的算子）；自定义 snapshot 与 restore 逻辑要实现 **CheckpointedFunction** 接口。

**【展开讲解】**

- **为什么没有 ValueState。** 算子状态不存在"键组"结构，为了便于重组分配就直接定义成列表；ListState 中每个状态项就是可重新分配的最细粒度、彼此完全独立。
- **ListState 的重组。** 并行度缩放时，各分区的 list 被统一收集成一个大列表，再用"轮询/发牌"方式均匀分给所有并行任务。
- **UnionListState 的重组。** 与 ListState 的差别在缩放时的分配方式：直接广播完整列表，缩放后的子任务拿到联合后的完整大列表，自行选择要用的状态项与要丢弃的；状态项太多时从资源与效率考虑一般不建议用联合重组。
- **BroadcastState 的三点不同。** 具有 map 格式；仅在一些特殊算子中可用（输入为一个广播数据流和一个非广播数据流）；这类算子可以拥有多个不同命名的广播状态。
- **广播的典型用法。** 图形流（Item，含颜色与形状）先按颜色 keyBy 保证同色图形落到同一物理机，规则流（Rule）广播到所有下游 task；下游用 **MapStateDescriptor** 创建并描述 broadcast state 的存储结构，再据规则匹配。
- **snapshot / restore 的两项逻辑。** Checkpoint 时把算子子任务本地内存数据 snapshot 写入存储；初始化或重启时以一定逻辑读回并变成本地内存数据。算子子任务的数据在重启、横向伸缩时不保证百分百一致（某元素不一定会流入同一个子任务），所以这两步逻辑要按业务自己设计。

**【面试追问链】**
- 追问1：ListState 与 UnionListState 缩放时的区别？（前者轮询均分状态项，后者把完整列表广播给每个子任务由用户取舍）
- 追问2：BroadcastState 为什么所有子任务数据一致？（它承载广播流的规则，每个 task 都要看到全量规则才能匹配）
- 追问3：自定义算子怎么接入状态快照？（实现 CheckpointedFunction 接口，自己写 snapshotState / initializeState）

**【易错点】**
- 把 UnionListState 答成"也是平均分配"——它是全量广播后由用户决定。
- 把 BroadcastState 归到 Keyed State，或忘记它只能用 MapStateDescriptor。

---

### 🔴 必背 4：State 的状态后端是什么？有哪些类型？（原文第 8 节）

**【一句话答案】**
状态后端（state backend）是可插拔组件，负责**本地状态管理**与**把 Checkpoint 写入远程持久化存储**；Flink 提供两类：**HashMapStateBackend**（状态以对象形式放在 TaskManager 的 JVM 堆上，底层是 HashMap，是默认值）和 **EmbeddedRocksDBStateBackend**（状态放在 RocksDB、序列化为 ByteArrays，读写需序列化/反序列化）；1.14 起旧的 MemoryStateBackend / FsStateBackend / RocksDBStateBackend 三件套已废弃。

**【展开讲解】**

- **Checkpoint 的协调过程。** JobManager 向所有 TaskManager 发出触发检查点的命令；TaskManager 把当前任务的所有状态快照持久化到远程存储介质，完成后向 JobManager 返回确认；JobManager 收齐所有确认后才认为本次检查点保存成功。这里说的远程存储介质就是指状态后端。
- **HashMapStateBackend。** 把状态当对象直接存在 TaskManager 的 JVM 堆上，普通状态以及窗口中收集的数据和触发器都以键值对形式存储，所以底层是 HashMap；检查点一般放持久化的分布式文件系统，也可通过 CheckpointStorage 另行指定。**优点是读写最快、计算性能最佳，代价是内存占用，不适用于大状态、长窗口、大键值状态的作业，也不适用高可用环境。**
- **EmbeddedRocksDBStateBackend。** RocksDB 是内嵌的 key-value 存储、可持久化到本地硬盘；配置后处理中的数据全部放进 RocksDB，默认存在 TaskManager 的本地数据目录。**状态以序列化字节数组存储，读写需序列化/反序列化，访问性能差一些；key 的比较按字节进行，而不是调 `.hashCode()` 与 `.equals()`。** 检查点同样写入远程持久化文件系统。
- **版本演进。** v1.12~v1.14 期间状态后端发生过变化：老版本是 MemoryStateBackend、FsStateBackend、RocksDBStateBackend，1.14 中已废弃，新版本是 HashMapStateBackend、EmbeddedRocksDBStateBackend。**此更改不影响作业运行时特性，只是 API 变更**，目的是把"本地状态存储"与"容错"分离，作业可升级而不丢失状态。

**【面试追问链】**
- 追问1：默认用哪个状态后端？（HashMapStateBackend，状态存 JVM 堆）
- 追问2：RocksDB 为什么读写慢？（序列化/反序列化 + 可能直接从磁盘读，key 按字节比较）
- 追问3：1.14 的调整影响作业行为吗？（不影响运行时特性，只是 API 变更，作业可平滑升级且不丢状态）

**【易错点】**
- 说默认是 RocksDB——默认是 HashMapStateBackend，RocksDB 是生产大状态的推荐项。
- 把"状态后端"只答成"存 checkpoint 的地方"，漏掉本地状态管理这一半职责。

---

### 🟡 熟悉 5：State 是什么？它和 Checkpoint 什么关系？（原文第 1 节）

**【一句话答案】**
State 是流计算过程中计算节点的中间计算结果或元数据属性（如聚合值、Kafka 的 offset）；我们平时说的 State 一般指**一个 task/operator 的状态**（默认保存在 Java 堆内存），而 **Checkpoint 是一个 Flink Job 在特定时刻的全局状态快照**，包含所有 task/operator 的状态——Checkpoint 是 State 的备份，State 的恢复依赖 Checkpoint。

**【展开讲解】**

- **为什么必须有状态。** 流计算本质上是增量处理（Incremental Processing），需要不断查询状态；为保证 Exactly-once，需要数据能写入状态；而持久化存储能保证整个分布式系统故障时仍做到 Exactly-once，这是状态的另一个价值。
- **State 与 Checkpoint 的分工。** State 可以被记录，失败情况下数据还能恢复；Checkpoint 则类似 Spark 的 checkpoint——把 state 数据持久存储，变成一个 Job 的全局快照。
- **分类一句话带过。** 按管理方式分管托状态（Managed State，Flink 自动管理、恢复和伸缩）与原生状态（Raw State，用户自定义管理）；按作用域分 Keyed State（与特定 Key 绑定，支持 Value、List、Map 等结构）与 Operator State（与算子实例绑定，常用于 Source/Sink 记录 Offset）——两类各自的细节见本篇必背 1。

**【面试追问链】**
- 追问1：State 与 Checkpoint 谁依赖谁？（Checkpoint 是 State 的备份，State 的恢复依赖 Checkpoint）
- 追问2：为什么 Exactly-once 离不开状态？（数据要能写入状态并持久化，故障后才能恢复出准确状态）
- 追问3：State 默认存在哪？（默认在 Java 堆内存，具体由状态后端决定）

---

### 🟡 熟悉 6：如何选择正确的状态后端？（原文第 9 节）

**【一句话答案】**
两者最大的区别是本地状态存哪：HashMap 在内存、RocksDB 在磁盘。HashMapStateBackend 读写非常快，但状态大小受集群可用内存限制，状态随时间增长会耗尽内存；EmbeddedRocksDBStateBackend 可按磁盘扩展、且是**唯一支持增量检查点**的状态后端，适合海量状态，但平均读写性能比 HashMap 慢一个数量级。生产上大状态必须用 RocksDB 并开启增量 Checkpoint。

**【展开讲解】**

- **内存换吞吐 vs 磁盘换规模。** 选型本质是在处理性能与应用扩展性之间做取舍：状态会随时间持续增长时，HashMap 迟早耗尽内存；RocksDB 用序列化与磁盘读换来了可扩展性。
- **成本视角。** 最理想是又快又不限内存，但那需要非常大的内存资源、成本会超出预算；稍慢一点的处理速度或稍小的处理规模往往更容易被接受——所以实际应用就是权衡利弊后的取舍。
- **一条经验红线。** 原文提醒里给出的经验口径是"以 1GB 为界"做状态后端选型（正文未展开该阈值的具体判定方式，待补充）。

**【面试追问链】**
- 追问1：为什么海量状态只能选 RocksDB？（可按磁盘空间扩展，且是唯一支持增量检查点的状态后端）
- 追问2：RocksDB 的代价是什么？（每条状态读写都要序列化/反序列化、可能要读磁盘，平均慢一个数量级）
- 追问3：生产大状态的标配组合？（RocksDB + 开启增量 Checkpoint）

---

### 🟡 熟悉 7：State 的过期时间（TTL）怎么用？清理机制是什么？（原文第 10 节）

**【一句话答案】**
状态随时间增长会耗尽存储，除了在代码里调用 `.clear()` 直接清除，还可以给状态配置生存时间（TTL），超过该时间就把它清除；实现上不给每个状态实时扫描，而是给状态附加"失效时间"（创建时 = 当前时间 + TTL，之后访问或修改时再更新），当清除条件被触发（状态被访问、或每隔一段时间扫描失效状态）时判断是否过期并清除。

**【展开讲解】**

- **为什么要 TTL。** 很多状态随时间推移逐渐增长，不限制最终会耗尽存储空间；但有些业务逻辑要求不能直接 `.clear()`，这时 TTL 就是折中方案。
- **为什么不能一直扫。** 用一个进程不停扫描所有状态是否过期会占用大量资源做无用功；状态的失效其实不需要立即删除，所以采用"失效时间 + 条件触发清理"的惰性方式。
- **三种清理机制。** 原文提醒点名需要掌握"全量快照""增量清理""RocksDB 压缩过滤"三种清理机制的取舍（正文未展开各自细节，待补充）；同样的提醒强调要明确 TTL **基于处理时间**的局限性。

**【面试追问链】**
- 追问1：TTL 到期会立刻删除吗？（不会，惰性：访问时或定期扫描时判断并清除）
- 追问2：TTL 用什么时间基准？（处理时间——这也是它的局限所在）
- 追问3：不配 TTL 还能怎么控制状态？（代码里主动 `clear()`，或从业务上改为可重建状态）

---

### 🟡 熟悉 8：扩缩容时 State 是怎么重新分配的？（原文第 11 节）

**【一句话答案】**
Flink 不支持动态改变并行度，必须先停作业、改并行度、再从 Savepoint 恢复；恢复时有状态数据要经历**状态下载、状态重建**再分给各 subtask——Operator State 按类型分别走"均匀发牌"（ListState）、"全量广播"（UnionListState）、"COPY"（BroadcastState），Keyed State 按 **KeyGroup 连续区间**截取，只有跨界的那个新 task 需要同时拉两段数据，从而把网络 IO 降到最低。

**【展开讲解】**

- **为什么只有跨界 task 要拉数据。** Flink 作业 DAG 在垂直方向有网络 IO，水平方向的 stateful operator 之间没有网络通信，每个算子实例维护并本地保存自己那份 state。以并行度 2 → 3 为例：old Task0 管 `[0,96)`、Task1 管 `[96,192)`；扩到 3 后 New-Task0 `[0,64)` 只与 Task0 交叉、New-Task2 `[128,192)` 只与 Task1 交叉，直接截取即可，只有中间的 New-Task1 `[64,128)` 需要同时拼 Task0 与 Task1 的 checkpoint 数据。
- **Operator State 的三种扩展。** ListState：各并发上的 List 取出合并成大 List，按元素个数均匀分给新 Task；UnionListState：把原 List 拼接起来、不做划分直接交给用户；BroadcastState：每个并发的数据完全一致（如大表 join 小表时小表广播），改并发时 COPY 到新 Task 即可。扩展是基于快照（HDFS）完成的。
- **Keyed State 的扩展。** 因为 KeyedState 体量大，用取模方式会带来较大网络拉取成本，Flink 改用 **KeyGroup**（类似 range 分配）：每个 key-group 包含 N 个 key，是 key state 分配的原子单元，用 **KeyGroupRange** 表示。并行度 2 时 Task0 负责 KG-0~KG-4、Task1 负责 KG-5~KG-9；扩到 3 时按连续区间重新截取：Task0 取 KG-0~KG-3、Task1 取 KG-4~KG-6、Task2 取 KG-7~KG-9。
- **KeyGroup 的两个问题与收益。** 要解决"如何把 KeyGroup 分配给 subtask"与"每条数据的 key 如何确定 KeyGroup"；好处是减少网络 IO、本地化缓存数据，subtask 可以读取连续的 key。
- **一条致命约束。** KeyGroup 的数量等于 maxParallelism，一旦 maxParallelism 变了，KeyGroup 分组完全改变，而 KeyedState 恢复以 KeyGroup 为最小单元，所以任务将无法恢复（Checkpoint 恢复时也会校验新旧 Job 各算子的 maxParallelism）。实践中可把 Flink 系统的 maxParallelism 统一调到一个很大的值，比如 4096。

**【面试追问链】**
- 追问1：为什么缩容/扩容不需要所有 task 重拉状态？（按 KeyGroup 连续区间截取，只有跨界的 task 需要拼接两段）
- 追问2：KeyGroup 最大的收益是什么？（subtask 读连续 key、减少网络 IO、本地化缓存）
- 追问3：能不停作业直接改并行度吗？（不能，必须停作业、改并行度、从 Savepoint 恢复）

---

### ⚪ 了解 9：有状态和无状态怎么区分？（原文第 2 节）

**【核心结论】**
无状态计算只观察每个独立事件、根据最后一条事件输出结果（如温度超过 90 度告警，map / flatMap / filter 都属于此类）；有状态计算则基于多个事件输出结果，例如去重、持续上升这类模式检测、窗口内聚合（1 小时 75/99 分位）、CEP 状态机、在线学习不断更新模型参数、以及流与流/静态表/动态表的关联。可以把状态理解为"某个算子子任务在其当前实例上的一个变量，记录了数据流的历史信息"，状态由算子的子任务创建和管理，新数据流入时结合历史信息计算。

---

### ⚪ 了解 10：状态的分类（Managed State 与 Raw State）（原文第 3 节）

**【核心结论】**
按管理方式分两类：**Managed State** 由 Flink Runtime 托管，自动存储、自动修复、自动伸缩，横向伸缩或改并行度时状态能自动重新分布到多个并行实例；支持 ListState、MapState 等常用数据结构；绝大多数算子通过继承 Rich 函数类即可使用。**Raw State** 由开发者自己管理、需要自己序列化，只支持字节数组（byte[]）这一种形态，Flink 并不知道存的什么结构；用于已有算子和 Managed State 不够用、需要自定义算子的场景。

---

### ⚪ 了解 11：maxParallelism 是什么？不设会有什么坑？（原文第 5 节）

**【核心结论】**
maxParallelism 是算子能设置的最大并行度、也是 KeyGroup 的个数；当算子并行度大于 maxParallelism 时，有些并行度分配不到 KeyGroup，任务就无法从 Checkpoint 恢复。显式设置时源码要求取值介于 1 到 `Short.MAX_VALUE` 之间；不设置时由 `KeyGroupRangeAssignment.computeDefaultMaxParallelism` 按"并行度 × 1.5 向上取整到 2 的 n 次幂、并夹在 128（2^7）到 32768（2^15）之间"计算。**生产天坑**：初期数据量小、并行度小又没主动设置，自动得到 128；业务暴涨后并发调到 128 以上时发现无法从 Checkpoint / Savepoint 恢复（"并发调不上去"），对强依赖状态的作业尤其致命。规范做法是结合业务场景主动为每个 Job 设置合理的 maxParallelism（实践中常统一调大到 4096 这类值）。

---

## ✅ 自测清单

> 进度：0/11（✅ 0 / 🟨 0 / ⬜ 11）｜ 最近复习：— ｜ 待攻克：0

下表按 必背 → 熟悉 → 了解 排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | Managed State 按作用域分哪两类？Operator State 与 Keyed State 的区别与典型用处？ | 必背 | ⬜ | — | 未复习 |
| 2 | Keyed State 有哪五种？StateDescriptor 是干什么的？ | 必背 | ⬜ | — | 未复习 |
| 3 | Operator State 有哪三种？扩缩容时分别怎么重组？ | 必背 | ⬜ | — | 未复习 |
| 4 | 状态后端有哪些类型？默认是哪个？RocksDB 与 HashMap 的差别在哪？ | 必背 | ⬜ | — | 未复习 |
| 5 | State 是什么？它和 Checkpoint 是什么关系？ | 熟悉 | ⬜ | — | 未复习 |
| 6 | 生产上状态后端怎么选？为什么大状态必须 RocksDB？ | 熟悉 | ⬜ | — | 未复习 |
| 7 | State TTL 怎么实现？为什么不能一直扫描？三种清理机制指什么？ | 熟悉 | ⬜ | — | 未复习 |
| 8 | 扩缩容时 Keyed State 与 Operator State 分别怎么重新分配？ | 熟悉 | ⬜ | — | 未复习 |
| 9 | 有状态和无状态计算怎么区分？各举三个例子。 | 了解 | ⬜ | — | 未复习 |
| 10 | Managed State 与 Raw State 在管理方式、数据结构、场景上有什么不同？ | 了解 | ⬜ | — | 未复习 |
| 11 | maxParallelism 是什么？默认值怎么算？不设会有什么坑？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-14 · 我们的状态后端怎么选的

线上配的是 ____（HashMapStateBackend / EmbeddedRocksDBStateBackend），配置位置是 `state.backend: ____` 或代码 `env.setStateBackend(...)`；当时状态量约 ____，选它的原因是 ____。

#### 2026-12-14 · 状态膨胀与 TTL

我们给 ____（哪个状态）配了 TTL，值大约是 ____；上线前状态体积 ____，加 TTL 后降到 ____；没配之前出现过的现象是 ____（Checkpoint 体积暴涨 / TM OOM）。

#### 2026-12-14 · 扩并行度卡住的那次

那次并行度从 ____ 调到 ____，因为 maxParallelism 是 ____，恢复时看到的报错是 ____，最后处置是 ____。

**面试回顾**

被问到"讲讲 Flink 的状态"时，我的开场是 ____，面试官接着追的是 ____，我卡住没答好的点是 ____。

**关联对比**

我容易把 ____ 和 ____ 混为一谈（如 Operator State 与 Keyed State、maxParallelism 与 parallelism），两者的关键差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：11-01 Flink核心原理与高频面试（已建，四大基石里的 State 在此展开）
- **上游基础**：11-04 Flink四大特性之窗口特性深入理解（已建，窗口状态与 ListState 的来处）
- **上游基础**：11-03 Flink四大特性之时间特性深入理解（已建，状态可用于修正乱序）
- **上游基础**：11-02 Flink常见的部署模式深入剖析（已建）
- **库内其余篇目**：Checkpoint、反压调优等见 11-00 Flink 库概览（待建）
