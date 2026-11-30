# [必背] 09-03 Spark Core核心原理-RDD血缘容错与OOM

## 📌 一句话总览

> 本文档解决"RDD 这一层到底怎么工作"这个问题：从 RDD 的设计哲学（五大属性、弹性、血缘容错、Checkpoint 兜底），到执行机制（宽窄依赖决定 Stage 划分、数据本地化、缓存级别、分区器），再到分布式变量（广播/累加器）与生产 OOM 场景。核心是 Lineage 与 Checkpoint 互补的容错体系、宽窄依赖作为 Stage 切分边界，以及 Driver/Executor 两侧的 OOM 清单。
>
> 考察频率 ★★★★★ ｜ 必背点数 11/25 ｜ 建议时长 77min

---

## 🗺️ 知识地图

```
Spark Core 核心原理
├── RDD 本体（是什么）
│   ├── 对 RDD 的理解（必背）← 高频追问
│   ├── "弹性"二字的理解（了解）
│   └── RDD 五大属性（必背）
├── 容错体系（为什么安全）
│   ├── 容错机制总述（必背）
│   ├── Lineage 血缘（必背）← 高频追问
│   │   └── 血缘容错与宽窄依赖重算成本（了解）
│   ├── Checkpoint 机制（必背）
│   └── Cache vs Checkpoint（必背）← 高频追问
├── 执行机制（怎么跑）
│   ├── 宽窄依赖与 Stage 划分（必背）← 高频追问
│   ├── Job/Stage/Task/Executor 关系（了解）
│   │   ├── 是否必须显式 action（了解）
│   │   ├── stage 为何 skipped（了解）
│   │   ├── task 个数依据（了解）
│   │   └── ABCD 四表 join 的 Stage 数（了解）
│   ├── 数据本地化（熟悉）
│   ├── 缓存级别（熟悉）
│   │   └── 存储级别选择因素（熟悉）
│   └── 分区器 Partitioner（熟悉）← 高频追问
├── 分布式变量
│   ├── 广播变量（必背）
│   │   └── 广播变量的特性（必背）
│   ├── 累加器变量（了解）
│   └── 广播 vs 累加器区别（必背）← 高频追问
├── 程序入口
│   ├── SparkContext 功能（了解）
│   └── SparkSession 作用（了解）
└── 生产边界
    └── Spark OOM 场景（必背）← 高频追问
```

---

## 📖 核心内容

### 🔴 必背 1：Spark的核心抽象是 RDD，能谈谈你对 RDD 的理解吗？（原文第 1 节）

**【一句话答案】**
RDD 是弹性分布式数据集：分片实现并发、只读+血缘实现容错、延迟计算优化调度；它是 Spark 的底座，但日常开发首选 DataFrame/SparkSQL。

**【展开讲解】**
- 本质是**分布式的只读数据集**：物理上被切分成很多 Partition 散布在集群并行处理；**不可变**，map/filter 都生成新 RDD，在分布式并发环境下天然线程安全。
- **弹性与容错（血缘机制）**：不像 Hadoop 存 3 副本，RDD 不存数据、只存数据的生成配方（Lineage）；节点挂掉导致 Partition 丢失时，顺血缘往上找、只重算那一小块——拿计算时间换存储空间。
- **延迟计算（Lazy Evaluation）**：严格区分 Transformation 与 Action；写再多的 map/join 都不执行，只记录操作图，直到 count/collect/save 才触发；这让 Spark 能把能捏在一起的操作放进一个 Task 跑完。
- **局限性**：RDD 里装的是不透明的 Java/Scala 对象，引擎不知道字段和类型（Schema），用不了 Catalyst 优化器和 Tungsten 内存引擎；所以生产首选 DataFrame/Dataset，只有底层复杂非结构化清洗才写纯 RDD。
- RDD 五大属性：partitions（数据分片）、partitioner（分片切割规则）、dependencies（RDD 依赖关系）、compute（转换函数）、Locations（数据本地化）。

**【面试追问链】**
- 追问1：RDD 的不可变性为什么能保证分布式并发下的线程安全？
- 追问2：为什么 RDD 用不了 Catalyst 和 Tungsten？DataFrame 为什么能？
- 追问3：延迟计算给 Spark 带来了哪些优化空间？

**【易错点】**
- 说 RDD 像 HDFS 一样存多副本（实际存血缘不存数据副本）。
- 把"弹性"只等同于血缘容错（还包括存储溢写、持久化级别、分区数调整等，见了解 16）。

---

### 🔴 必背 2：Spark RDD的五大属性有了解过吗？（原文第 1.2 节）

**【一句话答案】**
partitions（数据分片）、partitioner（分片切割规则）、dependencies（依赖/血缘）、compute（转换函数）、preferred locations（数据本地化）。

**【展开讲解】**
1. **Partitions**：逻辑切分单位，决定并行计算粒度；一般一个 Partition 对应一个 Task，分区越多并行度越高，但调度开销也越大。
2. **Partitioner**：决定数据如何分布在集群节点上；常见 HashPartitioner 和 RangePartitioner；**只有 Key-Value 类型 RDD 才有**，非 KV 通常为 None。
3. **Dependencies**：记录血缘（Lineage）实现故障容错，分宽依赖和窄依赖。
4. **Compute**：定义 RDD 如何从父 RDD 计算得出（算子逻辑实现），通过 Iterator 模式懒加载，遇到 Action 才触发。
5. **Preferred Locations**：记录 Partition 的存储位置，实现"移动计算不移动数据"；调度时优先把 Task 分到包含该 Partition 数据块的节点（Data Locality），降低网络消耗。
> locationPrefs 是一个 Map：键是 RDD 的分区索引，值是首选执行该分区任务的节点列表；调度时尽量把 task 分配到其 block 的存储位置，减少数据移动和网络延迟。

**【面试追问链】**
- 追问1：为什么只有 KV 类型 RDD 才有 Partitioner？
- 追问2：Partition 数量配得过大或过小分别有什么问题？
- 追问3：Preferred Locations 和 HDFS 块位置是怎么配合调度的？

**【易错点】**
- 漏答 Preferred Locations 这一属性。
- 认为分区越多越好（忽略任务调度开销）。

---

### 🔴 必背 3：能深入聊聊 Spark RDD 的容错机制是怎么做的吗？（原文第 2 节）

**【一句话答案】**
以 Lineage 粗粒度依赖重算为核心，避免中间结果多副本的存储和网络开销；以 Checkpoint 物化落盘为补充，截断过长血缘链、降低失败恢复成本。

**【展开讲解】**
1. 核心容错机制是 **Lineage 血缘重算**：不为每个中间 RDD 做副本，只记录 RDD 之间的依赖关系和转换算子；分区丢失时按血缘从上游重算该分区。
2. Lineage 记录的是**粗粒度依赖**，不是细粒度数据日志：记录"某个 RDD 如何由父 RDD 经算子转换得到"，而非每条数据的变化；相比数据库 Redo Log 元数据开销更低，适合批处理模型。
3. **Checkpoint 解决血缘链过长问题**：复杂 ETL 或迭代计算时单纯靠 Lineage 重算成本太高，对关键 RDD 做 Checkpoint 落 HDFS 等可靠存储并截断之前的血缘链，后续失败直接从 Checkpoint 恢复。

**【面试追问链】**
- 追问1：Lineage 和数据库 Redo Log 的本质区别是什么？
- 追问2：为什么 Spark 不像 HDFS 那样用多副本容错？
- 追问3：什么情况下 Lineage 重算的代价会高到不可接受？

**【易错点】**
- 把 Lineage 说成细粒度数据日志。
- 只答血缘、漏掉 Checkpoint 的截断作用。

---

### 🔴 必背 4：深入谈谈你对 Spark RDD 血缘（Lineage）的理解吗？（原文第 2.1 节）

**【一句话答案】**
血缘是一份数据的生成配方/操作流水账，本质是拿时间换空间；窄依赖让它跑得快，宽依赖是优化重点，Checkpoint 是长血缘的救命稻草。

**【展开讲解】**
- 不存数据副本，而是把"从哪读的数据、做过哪些 map/filter"全部记录下来形成 DAG 图；Executor 宕机导致 Partition 丢失时，顺血缘链往上找，只重算丢失的小分支。
- 血缘链条里最关注**窄依赖与宽依赖**：父子一对一的窄依赖（如 map）可以流水线式塞在一个线程里跑、绝不跨节点；groupByKey 这类宽依赖会引发耗时的 Shuffle 落盘，且故障后重算代价大（依赖上游多个父分区），写代码时尽量避免不必要的宽依赖。
- 血缘不是万能的：机器学习迭代算法或几百行数仓大 SQL 会把血缘拉得极长，最后一步挂掉时顺几百步配方重算成本惨痛；此时在关键节点手动 `checkpoint()`，把数据写进 HDFS 并斩断前面的血缘链，相当于"存档点"。

**【面试追问链】**
- 追问1：宽依赖和窄依赖分别如何影响血缘重算的成本？
- 追问2：Lineage 和 DAG 是什么关系？
- 追问3：血缘链过长除了重算慢，还有什么风险？

**【易错点】**
- 把血缘只当容错机制，漏掉它对 Stage 划分和调优的意义。
- 认为 Checkpoint 之后血缘仍然保留（实际被斩断）。

---

### 🔴 必背 5：详细聊聊 Spark 的 Checkpoint 机制（原文第 3 节）

**【一句话答案】**
Checkpoint 把 RDD 当前状态实打实落盘到 HDFS 并斩断之前所有血缘，是重量级物化兜底；线上只用两种场景：DAG 血缘过长、建在宽依赖（Shuffle）之后。

**【展开讲解】**
- 与 Lineage 互补：血缘是轻量粗粒度操作日志，Checkpoint 走传统数据冗余备份路线，把 RDD 当前状态计算出来落盘到 HDFS 这种高可用存储，并彻底斩断前面的血缘链。
- 场景一：**DAG 血缘链条太长**（PageRank 等迭代算法、漫长数仓 ETL），不存档则最后挂了重算开销甚至 StackOverflow 风险不可接受，必须强行截断。
- 场景二：**建在宽依赖（Shuffle）之后**——持久化有磁盘 I/O 成本，把 Checkpoint 紧跟宽依赖算子之后收益最大：把刚经过繁重 Shuffle 的数据物化落盘，避免昂贵的宽依赖冗余重算。
- 架构根基：**RDD 的只读性（不可变性）**。数据不可变，所以不需要分布式锁、事务隔离、一致性校验，内存管理极其简单，才敢用纯 Lineage + 定点 Checkpoint 把并发性能推到极致。

**【面试追问链】**
- 追问1：为什么 Checkpoint 之后可以斩断血缘？
- 追问2：为什么 Checkpoint 放在宽依赖之后最划算？
- 追问3：RDD 的不可变性和容错体系设计有什么关系？

**【易错点】**
- 不加区分地"觉得重要就加 Checkpoint"（忽略磁盘 I/O 成本）。
- 漏掉"checkpoint 前先 cache"的最佳实践（见必背 6）。

---

### 🔴 必背 6：Cache 和 Checkpoint 它们的区别以及在什么场景下使用吗？（原文第 3.1 节）

**【一句话答案】**
Cache 在 Executor 内存、不截断血缘、随应用结束消失；Checkpoint 落 HDFS、斩断血缘、不受应用生命周期控制；线上最佳实践是先 cache 再 checkpoint 避免重复计算。

**【展开讲解】**
- **存储介质与生命周期**：cache()/persist 数据默认放 Executor 内存（受 BlockManager 管理），生命周期跟 Spark 应用绑定，跑批结束内存释放即消失；checkpoint() 把数据落盘到 HDFS，任务挂了或结束后数据依然存在。
- **容错级别与血缘处理（最核心区别）**：Cache 是临时优化手段，内存不安全，Spark **绝对不会截断**血缘，Cache 丢了顺原血缘重算；Checkpoint 数据已在 HDFS 绝对安全，Spark 会果断**斩断**之前所有血缘链，之后直接从 HDFS 读档。
- **底层机制的坑与最佳实践**：只 Checkpoint 时，触发 Action 会额外启动一个完全独立的 Job 专门把数据写 HDFS，导致前面的数据被计算两次。所以线上标准做法是 **Checkpoint 之前先 Cache**，让写 HDFS 的 Job 直接从内存拿热数据落盘，避免重复计算。

**【面试追问链】**
- 追问1：为什么 Checkpoint 之前要先 Cache？不先 Cache 会发生什么？
- 追问2：Executor 节点 OOM 挂掉时，Cache 的数据怎么办？
- 追问3：什么场景下两者要结合使用？

**【易错点】**
- 说 Cache 也会截断血缘。
- 不知道"只 Checkpoint 会触发独立 Job 导致重复计算"这个坑。

---

### 🔴 必背 7：能简述一下 Spark 中的宽窄依赖吗？它们是怎么影响作业执行的？（原文第 4 节）

**【一句话答案】**
看父 RDD 一个分区的数据流向子 RDD 几个分区：一对一/多对一是窄依赖（同 Stage 流水线），一对多是宽依赖（触发 Shuffle、成为 Stage 切分边界）。

**【展开讲解】**
- **窄依赖**（一对一或多对一，如 map、filter）：数据不跨网络，本地内存顺滑转换；底层把连续窄依赖算子捏合在一个 Stage 里，像内存流水线（Pipeline）一条龙执行到底。
- **宽依赖**（一对多，如 reduceByKey、各种 join）：数据必须跨网络去其他 Executor 节点，即 Shuffle（洗牌）。
- **决定 Stage 划分**：Action 触发计算时，DAGScheduler 拿着依赖图从后往前逆向回溯；遇到窄依赖打包进当前 Stage，**一旦撞上宽依赖（Shuffle）就咔嚓一刀切断，划分出新 Stage**。
- 两个特例（面试可重点阐述）：① "一对多是宽依赖"有特例——**cartesian 算子**是一对多但属于窄依赖算子；② **reduceByKey 是"墙头草"算子**，一般算宽依赖，但面试官感兴趣可展开。

**【面试追问链】**
- 追问1：为什么 cartesian 是窄依赖？
- 追问2：reduceByKey 为什么说它是"墙头草"？
- 追问3：宽依赖除了影响 Stage 划分，还影响什么（容错重算成本）？

**【易错点】**
- 把"一对多一定是宽依赖"说死，漏掉 cartesian 特例。
- 混淆 Stage 划分依据（Shuffle/宽依赖）与 Job 划分依据（Action）。

---

### 🔴 必背 8：谈谈你对Spark中广播变量的看法（原文第 9 节）

**【一句话答案】**
Driver 端定义并广播只读数据，每个 Executor 内存存一份、其上所有 Task 共享，减少网络传输；但广播数据要先拉到 Driver，大表会撑爆 Driver。

**【展开讲解】**
广播变量由 Driver 端发送数据，所有 Executor 接收并保存，用于每个 Executor 上的计算。执行流程：
1. Driver 把待执行代码封装在 Task 中发往 Executor，同时把需要广播的数据写到本地（Driver）的 BlockManager 上；
2. Task 执行需要数据集时，先从本地广播缓存查找，找不到从 Task 所属 Executor 上查找；
3. 还找不到就向 Driver（或有该数据的 Executor）的 BlockManager 请求 fetch；
4. fetch 完先写本地广播缓存，再写 Task 所属 Executor 的 BlockManager；
5. 该 Executor 的其他 Task 再需要时重复上述流程。

**【面试追问链】**
- 追问1：为什么是每个 Executor 一份而不是每个 Task 一份？
- 追问2：广播的表过大时会发生什么？OOM 发生在哪一端？
- 追问3：能直接把 RDD 广播出去吗？为什么？

**【易错点】**
- 说 Executor 端可以修改广播变量（只读）。
- 说广播变量过大会导致 Executor OOM（实际是 Driver OOM，见必背 11 的误区）。

---

### 🔴 必背 9：广播变量的特性（原文第 9.1 节）

**【一句话答案】**
不能广播 RDD 本身只能广播其 collect 结果；Executor 级一份共享；只能 Driver 端定义且只读；多 Stage 复用同一数据时收益最大。

**【展开讲解】**
1. **不能将 RDD 用做变量广播**，因为 RDD 不存储数据；但可以将 RDD 的结果广播出去。源码有校验：
```scala
require(!classOf[RDD[_]].isAssignableFrom(classTag[T].runtimeClass),
  "Can not directly broadcast RDDs; instead, call collect() and broadcast the result.")
```
2. **Executor 级别**：保存在 Executor 内存（JVM）中，每个 Executor 一份；一个 Executor 上的多个 Task 共享一份。原因：每个 task 是一个线程、同在一个进程运行、同属一个 Executor 管理，每节点放一份即可共享。
3. **只能 Driver 端定义、只读**：Executor 端只能读不能改。原因是一致性问题——若可更新，一旦某节点更新，其他节点要不要同步更新？多节点同时更新的顺序和同步怎么做？还涉及 fault-tolerance。为避免维护数据一致性，Spark 只支持只读广播变量。
4. **多个 Executor 需要同一份数据时用广播**；尤其该数据在多个 Stage 中使用时，一次性广播的方案执行性能明显优于"需要时再发送"的多次发送方案。

**【面试追问链】**
- 追问1：为什么广播变量必须设计成只读？
- 追问2：广播变量保存在什么级别？为什么不是 Task 级？
- 追问3：广播 RDD 会怎样？正确写法是什么？

**【易错点】**
- 写出 `sc.broadcast(rdd)`（必须先 collect 再广播结果）。
- 认为每个 Task 各持有一份广播数据（实际 Executor 级共享）。

---

### 🔴 必背 10：能聊聊广播变量和累加器变量的区别（原文第 10.1 节）

**【一句话答案】**
广播是一发多收的只读字典（Driver→Executor），累加器是多发一收的全局计数器（Executor→Driver）；累加器只能写在 Action 算子里，否则重试重算会导致重复累加。

**【展开讲解】**
- **广播变量（Broadcast）**：数仓 ETL 大表 Join 小表场景，把小维度表（如几十兆的 dim_product_promotion_info_df）Broadcast 出去，避免默认 Shuffle 关联；数据以类似 P2P 方式发到每个 Executor 内存，**每个 Executor 只有一份**。实战坑：广播数据必须先全部拉取到 Driver 再分发，字典表超过几个 G 时 Driver 当场 OOM，所以前提是数据量严格可控。
- **累加器（Accumulator）**：用于数据质量监控和错误数据兜底统计。如 DolphinScheduler 调度的离线任务解析到脏数据（JSON 格式破损），不想让任务挂掉但要统计条数：所有 Task 并行处理时遇脏数据就 `add(1)`；**Executor 角度累加器只写不可读**，Job 跑完只有 Driver 能读最终汇总值（如触发企微机器人报异常数量）。致命陷阱：**绝对不能把累加器放在 Transformation 里**——Spark 有重试机制和血缘重算，Task 失败重跑会让累加器被重复多加、统计虚高；线上规定累加器只能在 Action 算子（比如 foreach）里使用。

**【面试追问链】**
- 追问1：为什么累加器不能放在 Transformation 里？
- 追问2：广播变量和累加器的数据流向分别是什么？
- 追问3：广播大表时 OOM 发生在哪一端？怎么避免？

**【易错点】**
- 把累加器放在 map 等转换算子里导致数值虚高。
- 说累加器在 Executor 端可读（只写不可读）。

---

### 🔴 必背 11：Spark OOM的场景有哪些（原文第 12 节）

**【一句话答案】**
OOM 主要在 Driver（广播过大、collect、复杂 SQL 计划、海量 task、shuffle 元数据）和 Executor（倾斜、分区过少、超大字段、Shuffle Hash Join、mapPartition 误用、超大文件）两处；本质是一次性往内存塞大量数据，判断要看有无 spill。

**【展开讲解】**
Spark on YARN：一个应用 = 1 个 Driver + N 个 Executor（task）。
**Driver 端 OOM 五场景**：
1. 广播变量过大（广播 join 小表过大）：Driver 需完整加载整张表、构建全量哈希映射，直接撑爆内存；
2. collect() / take(n) 拉回 Driver 的数据过大；
3. 复杂 SQL、多层嵌套 join 导致 DAG 过于复杂：Catalyst 在 AST 解析、逻辑/物理计划生成时产生海量中间树节点对象；
4. 任务海量分区/task（上万）信息导致 Driver 维护调度信息压力大；
5. 过于复杂任务产生非常多 shuffle 元数据，维护在 Driver 内存中。
**Executor 端 OOM 六场景**（Executor 的 OOM + task 的 OOM）：
1. shuffle 导致的数据倾斜（最常见）：单个/少部分 task 处理数据量过大，如 join、group by；
2. 任务分区数过少/task 处理数据量过大；
3. 特殊企业场景：单个字段过大（几百兆 JSON 串或复杂 struct），map 算子解析序列化导致 OOM；
4. Shuffle Hash Join 构建侧过大；
5. mapPartition 使用不当破坏其内部 iterator 模型；
6. 不可分割的文件过大，读取时造成 OOM。
**两个"看似会 OOM 实则不会"的误区**：
1. 广播变量过大不会导致 Executor 端 OOM，因为广播变量存储级别是 MEMORY_AND_DISK；
2. RDD cache 默认存储级别 MEMORY_ONLY，内存放不下只会缓存失效，不会 OOM。
**判断三点**：① 抓住本质——一次性往内存塞大量数据才会 OOM（讨论必须框定数据大小，常规情况下 map 不会 OOM，但单条数据 10G 也会）；② 看有无溢写（spill）——如窗口函数底层 WindowExec 内部有 spill，一般不 OOM；③ Driver 作为大脑存很多元数据（如 shuffle 文件位置），流程复杂就有 OOM 风险。

**【面试追问链】**
- 追问1：Driver OOM 和 Executor OOM 的排查思路分别是什么？
- 追问2：为什么 cache 默认 MEMORY_ONLY 内存不足也不会 OOM？
- 追问3：窗口函数会不会 OOM？怎么判断？

**【易错点】**
- 说广播变量过大会导致 Executor OOM（实际 Driver OOM）。
- 说 cache 内存放不下会内存溢出（实际只是缓存失效、回源重算）。
- 不框定数据大小就断言 map 不会 OOM。

---

### 🟡 熟悉 12：详细阐述一下Spark中的数据本地化（原文第 6 节）

**【一句话答案】**
移动计算而非移动数据；五个本地化级别 PROCESS_LOCAL > NODE_LOCAL > NO_PREF > RACK_LOCAL > ANY，调度按 spark.locality.wait（默认 3s）分阶段等待后逐级降级。

**【展开讲解】**
根本原则：将计算任务调度到数据所在节点执行，最大限度减少网络传输。
| 本地化级别 | 描述 | 性能影响 |
| --- | --- | --- |
| PROCESS_LOCAL | 数据和 Task 在同一个 Executor JVM 中（RDD 数据已被缓存），最好的 locality | 最优，无网络传输 |
| NODE_LOCAL | 数据在同一节点但不在同一 JVM（如同节点另一 Executor，或 HDFS 块在当前节点） | 很好，走本地磁盘或共享内存 |
| NO_PREF | 数据从哪访问都一样，如 MySQL、MongoDB 等数据源 | 中等，取决于数据源性能 |
| RACK_LOCAL | 数据在同一机架的其它节点，需网络传输 | 较慢，通常同机房 |
| ANY | 数据在更远网络、甚至不同机架；一般不会出现，出现需排查异常 | 最差，跨网络开销大 |

调度与等待：TaskScheduler 发 task 时本地化级别最开始都是 PROCESS_LOCAL；task 首先在 worker 的 Executor 中等待 3s（`spark.locality.wait`），超时重试 4 次（`spark.task.maxFailures`）；仍无法执行则认为该 Executor 计算资源已满，降低级别到 NODE_LOCAL，重复此过程。task 分配完成后通过 BlockManager 取数据；BlockManager 没有数据时调用 `getRemote()`，经 ConnectionManager 建连、通过 TransferService 网络传输回本节点（性能大幅下降）。除 `spark.locality.wait` 外，还可按级别分别指定等待时长：`spark.locality.wait.process`、`spark.locality.wait.node`、`spark.locality.wait.rack`，默认值都是 3s。

---

### 🟡 熟悉 13：常见的Spark的缓存级别有哪些，以及他们使用场景（原文第 7 节）

**【一句话答案】**
默认 MEMORY_ONLY（内存放不下直接丢弃不溢写不 OOM）；企业用得最多是 MEMORY_AND_DISK；_SER 后缀序列化省内存降 GC 但耗 CPU；OFF_HEAP 堆外减 GC；_2 表示两节点副本。

**【展开讲解】**
存储级别决定 block 数据块在内存/磁盘的存储方式及是否序列化，用于 cache()/persist()：
- **MEMORY_ONLY（默认）**：未序列化 Java 对象存内存；内存不足按 LRU 丢弃部分 block（不写磁盘、不会 OOM），下次操作时未缓存分区从源头重算（可能造成部分分区缓存、部分没缓存）。适用：内存充足、计算密集型。
- **MEMORY_AND_DISK（企业用得最多）**：内存优先，不够写磁盘，下次读磁盘。适用：内存不足但仍希望尽量用内存。
- **MEMORY_ONLY_SER**：同 MEMORY_ONLY，但每个 partition 序列化成字节数组；省内存、避免频繁 GC，代价是反序列化 CPU 开销。适用：内存有限、访问速度要求不高。
- **MEMORY_AND_DISK_SER**：同 MEMORY_AND_DISK + 序列化。适用：内存有限且需溢出到磁盘。
- **DISK_ONLY**：序列化全部写磁盘。适用：内存非常有限或数据量极大。
- **MEMORY_ONLY_2 / MEMORY_AND_DISK_2**：功能同上，但每个分区在两个节点建副本。
- **OFF_HEAP**：不占堆内内存，序列化二进制直接存操作系统管理的内存（JDK Unsafe API），脱离 JVM 堆管理。适用：减少 GC 开销。

---

### 🟡 熟悉 14：选择存储级别时需要考虑以下因素（原文第 7.1 节）

**【一句话答案】**
看数据量、内存资源、访问频率、性能需求、GC 开销五因素；推荐顺序 MEMORY_ONLY → MEMORY_ONLY_SER → MEMORY_AND_DISK_SER → MEMORY_AND_DISK；默认级别：RDD 是 MEMORY_ONLY，DataFrame/SQL 和广播变量是 MEMORY_AND_DISK。

**【展开讲解】**
- **数据量大小**：量小且内存充足选 MEMORY_ONLY；量大且内存不足选 MEMORY_AND_DISK。
- **内存资源**：内存有限选序列化级别（MEMORY_ONLY_SER / MEMORY_AND_DISK_SER）减少占用。
- **数据访问频率**：频繁访问优先内存级别；偶尔访问可选 DISK_ONLY。
- **性能需求**：要求高尽量内存存储；要求低可选磁盘。
- **GC 开销**：GC 开销大考虑 OFF_HEAP。
- 备注：通常不建议使用 DISK_ONLY 和后缀为 _2 的级别。
- **面试加分记忆**：Spark RDD 默认存储级别是 MEMORY_ONLY；Spark DataFrame/SQL 默认是 MEMORY_AND_DISK；广播变量默认是 MEMORY_AND_DISK。

---

### 🟡 熟悉 15：能聊聊 Spark 里的分区器（Partitioner）吗？你们平时在处理数据时是怎么考虑分区的？（原文第 8 节）

**【一句话答案】**
只有 KV 类型 RDD 有分区器；HashPartitioner 取模快但爆款 key 易倾斜打爆 Executor；RangePartitioner 抽样划边界、分区间天然有序；自定义分区器必须重写 equals()，否则平白多跑全局 Shuffle。

**【展开讲解】**
分区器决定 Shuffle 时每条数据去哪个节点、进哪个 Task 的调度规则。前提：只有 Key-Value 类型 RDD 才有具体分区器，普通单值 RDD 的 Partitioner 属性是 None。三种分区场景：
- **HashPartitioner（默认）**：groupByKey/reduceByKey 默认使用；拿 Key 的 hashCode 对分区总数取模（负数加分区数补正）；算得极快，但硬伤是极易数据倾斜——爆款商品 Key 取模后全涌进一个分区，对应 Executor 当场 OOM 挂掉、任务卡死。
- **RangePartitioner**：为分布不均和排序需求而生；先对整个 RDD 抽样（Sample）摸清分布，划定边界线（rangeBounds），各分区数据量尽量抹平，且**分区之间天然有序**；限制是 Key 必须可排序。
- **自定义 Partitioner**：继承 Partitioner 类，重写 numPartitions（共几个分区）和 getPartition(key)（按业务规则把特定 Key 路由到特定 ID）。
- **实战坑**：自定义分区器**必须重写 equals()**——Spark 判断父子 RDD 要不要 Shuffle 的核心依据就是 equals 比较分区器对象是否同一个；忘了写则每次都被认为新分区器，平白多跑一次全局大 Shuffle，线上是灾难性性能倒退。

---

### ⚪ 了解 16：RDD 全称是弹性分布式数据集，你怎么理解里面的弹性这两个字？（原文第 1.1 节）

**核心结论**：弹性是框架级别的自适应能力，不止血缘容错：① 存储层面——内存吃紧自动溢写磁盘，可灵活选 persist 多级别或 checkpoint 落 HDFS 兜底；② 计算与容错层面——Task 失败自动重试、丢失分片精准重算而非全部重算；③ 分片层面——分区数可通过 repartition/coalesce 弹性调整。统一内存模型的存储/执行内存相互抢占、DRA 的 Executor 动态增减、AQE 的自动分区合并与倾斜打散也都是弹性的体现。

---

### ⚪ 了解 17：说明一下 Spark 的 Lineage（血缘）机制吗？它是怎么做容错的？（原文第 2.2 节）

**核心结论**：Lineage 记录的是计算依赖而不是数据修改，相比 Redo Log 的细粒度日志开销小得多；分区丢失时按需重算——窄依赖只需重算对应的少量父分区、恢复范围小、成本低；宽依赖涉及 Shuffle 数据，Shuffle 文件丢失时需回溯重算多个上游 Map 分区，恢复链路更长、成本更高。

---

### ⚪ 了解 18：Spark中的Job、Stage和Task，Executor的关系如何？（原文第 5 节）

**核心结论**：一个 Action 算子就是一个 Job；Stage 的分割线是是否发生 Shuffle（宽依赖）；一个 Stage 中一个 partition 对应一个 Task，Task 是 Executor 进程中的一个线程、运行最小单位；理论最大并行度 = 分区数（Task 数），实际取决于 executor core 总数，超出的 Task 排队等待。SparkSQL 的 Job 数 = Action 数 + 内部隐式 Job 数（广播 join 的 broadcast exchange、子查询、insert overwrite 写入、AQE 场景都可能触发额外 Job），Stage 划分则明确按 Shuffle 边界。

---

### ⚪ 了解 19：一定要显示的调用action才能触发job吗？（原文第 5.1 节）

**核心结论**：代码中没有显式调用 action，但只要使用了 RangePartitioner 分区器也会产生 job；究其原因是底层调用了 action 算子。

---

### ⚪ 了解 20：为什么有的stage会跳过（skip）（原文第 5.2 节）

**核心结论**：skipped 是正常现象——出现 skipped 的 stage 数据已缓存到内存、没有必要重复计算；对结果没有影响；要复现 skipped stage 现象，一个 job 至少要有一个 stage。

---

### ⚪ 了解 21：spark的task个数是依据什么确定？（原文第 5.3 节）

**核心结论**：Task 总数 = 所有 Stage 的分区数之和（每个 Partition 对应一个 Task）。分区数三种来源：① 输入源——HDFS 由文件 Block 大小决定（小文件多时文件数与 Task 数不一一对应）、Kafka 等于 Topic 分区数、JDBC 由 numPartitions 决定；② Shuffle——开启 AQE 后按实际数据量（spark.sql.adaptive.advisoryPartitionSizeInBytes，默认 64MB）动态合并相邻小分区，所以设 200 个分区实际可能只看到 3~4 个 task；③ 手动 repartition/coalesce 指定。

---

### ⚪ 了解 22：ABCD 四张表 join，A/B/D 同一个 join key，B/C 另一个 join key，有几个 stage？（原文第 5.4 节）

**核心结论**：没有任何表提前分区、都是 Shuffle Join 时产生 **6 个 Stage**，且与 Join Key 有关——Key 变化是导致新增 Shuffle（从而新增 Stage）的核心原因：连续 Join 的 Key 相同则 Catalyst 让多表在同一 Stage 内链式完成；Key 变了则必须重新 Shuffle 重分区。按"先 A、B、D 按 key1 join，最后和 C 按 key2 join"的执行顺序：Stage 1/2/3 分别读 A/B/D 并按 key1 Shuffle Write，Stage 4 读 C 按 key2 Shuffle Write，Stage 5 Shuffle Read 后流水线完成 A join B join D 并在末尾按 key2 Shuffle Write，Stage 6 完成与 C 的最终 Join 并输出（原文附 Spark UI 计划图说明：Stage 16/17/18 三个 LocalTableScan 分支 Exchange 后，Stage 19 完成 A、B、D 按 join_key_1 的 Join 并再次 Exchange，Stage 20 读 C 后 Exchange，Stage 21 完成按 join_key_2 的 Join 输出；并给出禁用 Broadcast Join、强制 Sort Merge Join、关闭 AQE 与动态分区裁剪的复现 SQL）。

---

### ⚪ 了解 23：谈谈你对Spark中累加器变量的看法（原文第 10 节）

**核心结论**：累加器由 MapReduce"全局计数器"演化而来，提供可写的分布式变量：Driver 端定义，Task 在算子中调用 add 累加，结果序列化回 Driver 合并，Job 结束后 Driver 调用 value 取全局计数。内置三种：longAccumulator（整型）、doubleAccumulator（浮点型，也可累加整型）、collectionAccumulator（元素入集合）；自定义继承 AccumulatorV2 实现抽象函数即可。场景：并行计算全局计数/求和、迭代算法统计、分布式机器学习模型参数更新。

---

### ⚪ 了解 24：聊聊 SparkContext（Driver）的功能有哪些（原文第 11 节）

**核心结论**：SparkContext 是 Spark 应用程序所有功能的主要入口，隐藏网络通信、分布式部署、存储体系等底层逻辑；负责初始化 DAGScheduler、TaskScheduler、SchedulerBackend 并向 Master 注册程序；**把初始化 SparkContext 的线程称为 Driver 线程**。常见功能：① 创建初始 RDD（makeRDD、parallelize、textFile）；② 创建广播变量（broadcast）和累加器变量（xxxAccumulator）；③ 初始化 SparkConf 和 SparkEnv；④ 初始化调度四大核心类中的三个（DAGScheduler、TaskScheduler、SchedulerBackend，第四个 ExecutorBackend 不在其中）；⑤ DRA 管理器初始化。

---

### ⚪ 了解 25：补充：SparkSession的作用详解（原文第 11.1 节）

**核心结论**：Spark 2.0 之前用 SQLContext/HiveContext 创建 DataFrame、执行 SQL 和操作 Hive 表；2.0 之后用 SparkSession 替代并封装了二者全部功能，同时可通过 SparkSession 获取 SparkContext。理解上可把 SparkSession 当成"SparkSQL 版的 SparkContext"。

---

## ✅ 自测清单

> 进度：0/25（✅ 0 / 🟨 0 / ⬜ 25）｜ 最近复习：— ｜ 待攻克：0

复习完本文档后，盖住上面内容，逐条口述自测，然后更新下表的状态列。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
|---|---|---|---|---|---|
| 1 | Spark的核心抽象是 RDD，能谈谈你对 RDD 的理解吗？ | 必背 | ⬜ | — | 未复习 |
| 2 | Spark RDD的五大属性有了解过吗？ | 必背 | ⬜ | — | 未复习 |
| 3 | 能深入聊聊 Spark RDD 的容错机制是怎么做的吗？ | 必背 | ⬜ | — | 未复习 |
| 4 | 深入谈谈你对 Spark RDD 血缘（Lineage）的理解吗？ | 必背 | ⬜ | — | 未复习 |
| 5 | 详细聊聊 Spark 的 Checkpoint 机制 | 必背 | ⬜ | — | 未复习 |
| 6 | Cache 和 Checkpoint 它们的区别以及在什么场景下使用吗？ | 必背 | ⬜ | — | 未复习 |
| 7 | 能简述一下 Spark 中的宽窄依赖吗？它们是怎么影响作业执行的？ | 必背 | ⬜ | — | 未复习 |
| 8 | 谈谈你对Spark中广播变量的看法 | 必背 | ⬜ | — | 未复习 |
| 9 | 广播变量的特性 | 必背 | ⬜ | — | 未复习 |
| 10 | 能聊聊广播变量和累加器变量的区别 | 必背 | ⬜ | — | 未复习 |
| 11 | Spark OOM的场景有哪些 | 必背 | ⬜ | — | 未复习 |
| 12 | 详细阐述一下Spark中的数据本地化 | 熟悉 | ⬜ | — | 未复习 |
| 13 | 常见的Spark的缓存级别有哪些，以及他们使用场景 | 熟悉 | ⬜ | — | 未复习 |
| 14 | 选择存储级别时需要考虑以下因素 | 熟悉 | ⬜ | — | 未复习 |
| 15 | 能聊聊 Spark 里的分区器（Partitioner）吗？你们平时在处理数据时是怎么考虑分区的？ | 熟悉 | ⬜ | — | 未复习 |
| 16 | RDD 全称是弹性分布式数据集，你怎么理解里面的弹性这两个字？ | 了解 | ⬜ | — | 未复习 |
| 17 | 说明一下 Spark 的 Lineage（血缘）机制吗？它是怎么做容错的？ | 了解 | ⬜ | — | 未复习 |
| 18 | Spark中的Job、Stage和Task，Executor的关系如何？ | 了解 | ⬜ | — | 未复习 |
| 19 | 一定要显示的调用action才能触发job吗？ | 了解 | ⬜ | — | 未复习 |
| 20 | 为什么有的stage会跳过（skip） | 了解 | ⬜ | — | 未复习 |
| 21 | spark的task个数是依据什么确定？ | 了解 | ⬜ | — | 未复习 |
| 22 | ABCD 四张表 join，A/B/D 同 key、B/C 另一个 key，有几个 stage？ | 了解 | ⬜ | — | 未复习 |
| 23 | 谈谈你对Spark中累加器变量的看法 | 了解 | ⬜ | — | 未复习 |
| 24 | 聊聊 SparkContext（Driver）的功能有哪些 | 了解 | ⬜ | — | 未复习 |
| 25 | 补充：SparkSession的作用详解 | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：盖住上方内容逐条口述，讲完回头看，把 ⬜ 替换成 🟨 或 ✅。
> ② 今天该复习什么：只看「状态不是 ✅ 且 最近复习超过 7 天」的行——这就是间隔重复。
> ③ 第二轮不要重置：只改状态 / 最近复习 / 卡在哪三列，不删行、不重排、**不加列**；**「卡在哪」列一定要留着**，那是上一轮的战果，面试前 10 分钟你只能看这一列。
> ④ 错题本：凡标成 🟨 或 ⬜ 的必背点（1~11 号），抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说「统计本文档自测清单里三种符号各多少个，更新进度快照行」即可。

---

## 📝 我的笔记

> 这一节只写**只有你写得出来**的东西：你线上的参数、你踩过的坑、你被追问卡壳的地方。技术原理谁都能背，项目细节编不出来。

#### 2026-11-24 · OOM 复盘

我出过的 OOM 在____（Driver/Executor），场景是____（广播表过大/collect 拉回/数据倾斜/分区过少/超大字段），报错原文是____；最后调的是____（executor 内存/并行度/广播阈值/分区数），调整前后耗时或成功率变化是____。

#### 2026-11-24 · Checkpoint 与 Cache 实战

我项目里用过 checkpoint() 的作业是____，当时血缘链有____长；我是否遵守了"先 cache 再 checkpoint"：____；被 checkpoint 物化的 Shuffle 后数据量是____，收益体现在____。

#### 2026-11-24 · 数据本地化与等待参数

我集群的 spark.locality.wait 配的是____（默认 3s），spark.task.maxFailures 是____（默认 4）；我在 Spark UI 上看到最多的本地化级别是____；是否出现过降级到 RACK_LOCAL/ANY 的慢 task：____，当时定位手段是____。

#### 2026-11-24 · 广播 join 的边界

我线上广播过最大的字典表是____（表名/量级），超过几个 G 时 Driver OOM 我遇到过吗：____；我判断"能不能广播"的依据是____；没用广播而改走 Shuffle Join 或 AQE 的场景是____。

#### 面试回顾

这个主题被面试官问过吗？____；我当时的回答____；卡壳在____。

#### 关联对比

本知识库里可以和本篇对照的文档是____（如 09-02 执行流程与 Stage 划分 ↔ 本篇宽窄依赖；09-05 Shuffle ↔ 本篇分区器与数据倾斜；09-06 内存模型 ↔ 本篇 OOM 与存储级别）。

---

## 🔗 关联文档

- 上游基础：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- 下游深入：待补充（09-05 Spark-Shuffle，待建）
- 被追问延伸：09-06 Spark内存模型（待建）、09-08 Spark参数调优（待建）

