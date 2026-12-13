# [必背] 09-07 SparkSQL核心原理-Catalyst优化器与Join策略

## 📌 一句话总览

> 本文档是 SparkSQL 模块的核心原理专题：从 Spark SQL 与 Spark Core 的分工讲起，串起 Catalyst 五阶段执行过程、Tungsten 代码生成、AQE 与 DPP 两类运行时优化，再把七种 Join 类型、五种 Join 策略与选择顺序、大表 Join 的实战优化和小文件治理一次讲透。
>
> 面试里这章问法集中在"SQL 是怎么变成 RDD 的""BHJ/SHJ/SMJ 怎么选、参数是什么""大表 join 大表怎么优化"，被追问时往往落到 `spark.sql.autoBroadcastJoinThreshold` 与 AQE 一组参数上。
>
> 考察频率 ★★★★★ ｜ 必背点数 2/14 ｜ 建议时长 34min

---

## 🗺️ 知识地图

```text
SparkSQL 核心原理
├── 一、优化引擎主线：从 SQL 到 RDD
│   ├── Spark SQL 与 Spark Core 的分工（了解）
│   ├── 内部调优的两大支柱：Catalyst 与 Tungsten（了解）
│   ├── Catalyst 五阶段执行过程（熟悉）← 高频追问
│   └── Tungsten 代码生成三部分（了解）
├── 二、运行时自适应优化
│   ├── AQE 三大机制与参数调优（熟悉）← 高频追问
│   └── DPP 动态分区裁剪（熟悉）
├── 三、Join 全景：类型、策略与选择
│   ├── 七种 Join 类型（了解）
│   ├── 五种 Join 策略及其条件（熟悉）← 高频追问
│   ├── Join 策略的自动选择顺序（了解）← 高频追问
│   └── 表 Join 的实战优化思路（必背）← 高频追问
└── 四、写入治理与 API 选型
    ├── 小文件的成因与治理（必背）← 高频追问
    ├── DataSet 与 DataFrame 的取舍（熟悉）
    ├── HiveSQL 与 SparkSQL 的选型话术（熟悉）
    └── Scala 自定义 UDF 的注册流程（了解）
```

---

## 📖 核心内容

### 🔴 必背 1：使用 spark sql 如何减少小文件？（原文第 12 节）

**【一句话答案】**
小文件的危害是元数据压力、读取 I/O 与 Task 数膨胀；治理手段四条——合并输入小文件（`coalesce`/`repartition`、写入时 `DISTRIBUTE BY` 控制输出文件数）、慎用桶表、启用 AQE 做分区合并、必要时用 `spark.sql.files.maxRecordsPerFile` 控制单文件行数；同时要从成因端避开动态分区、大表深度过滤后直接写出、频繁小批量插入。

**【展开讲解】**

小文件过多的三个问题：**元数据压力**（HDFS 或对象存储如 S3 的 NameNode / 元数据服务压力增大）、**性能下降**（读大量小文件 I/O 开销增加、任务启动时间变长）、**资源浪费**（每个小文件生成一个 Task）。

减少小文件的四种方法：

1. **合并输入小文件**：数据源本身是小文件时，读取后合并。
   - `coalesce`：合并分区、减少分区数，但不会触发 Shuffle。
   - `repartition`：重新分区，可增可减，会触发 Shuffle；**一般生产推荐使用 repartition**。
   - 写入时控制文件数：通过 `INSERT INTO` 或 `INSERT OVERWRITE` 控制输出文件数，`DISTRIBUTE BY <分区字段>;` 按分区字段重新分布数据。
2. **如果是桶表**：产生文件个数 = 最后一个 Job/Stage Task 的个数 × 桶的个数。桶数设置不合理或最后 Job/Stage Task 数不合理都会让文件数激增，因此实际生产中**不建议使用桶表**。
3. **启用 AQE，做分区合并**。
4. **使用参数 `spark.sql.files.maxRecordsPerFile` 控制单个文件的行数**，但一般生产不建议修改该参数，了解即可。

衍生问题（原文 12.1）——SparkSQL 产生小文件的原因：

- i、**分桶**：每个 Task 产生的文件个数翻了桶数倍。
- ii、**动态分区**：默认没有对数据预排序，一个 Task 处理的数据可能包含属于各个分区（dt）的数据；一个 Task 向多个目录写数据时会在每个目录下都生成一个文件。最坏情况总文件数 = 写数据的 Task 数量 × 动态分区的数量。
- iii、**大表深度过滤**：从成百上千个分区的大表读取，经严格 WHERE 过滤后直接写出；数据量从 1TB 降到 10MB，但 DataFrame 底层的分区数量并没有减少，带着几千个空分区或几行数据的分区去写，自然产生大量几 KB 的小文件。
- iv、**频繁的小批量插入**：HDFS 等文件系统不支持修改、只能追加，每个小批次插入都会生成一批全新的文件。
- v、**错误地设置了 `spark.sql.files.maxRecordsPerFile`**：一条数据只有几个字节却把最大行数限得很死（比如设为 1000），单 Task 写入时不断"截断"文件，人为制造碎片。

**【面试追问链】**
- 追问1：为什么生产更推荐 `repartition` 而不是 `coalesce`？（`repartition` 会 Shuffle，能把数据重新打散、可增可减分区，输出文件更均匀；`coalesce` 不 Shuffle，只能减少分区，上游分区数过多时仍可能留下大量文件）
- 追问2：桶表的文件数怎么算？（= 最后一个 Job/Stage Task 的个数 × 桶的个数，所以桶数或 Task 数任一不合理都会让文件数激增）
- 追问3：不做 `repartition` 也能减少文件吗？（可以，开 AQE 做分区合并，或用 `DISTRIBUTE BY` 在写入时控制输出文件数）

**【易错点】**
- 把 `coalesce` 说成"能增能减"——它只能减少分区且不 Shuffle；能增能减的是 `repartition`。
- 只答"用 repartition 合并"而漏掉成因侧（动态分区、大表深度过滤、小批量插入），面试官往往会追问"你的小文件是怎么产生的"。

---

### 🔴 必背 2：Spark 中表 Join 的优化（原文第 14 节）

**【一句话答案】**
与其优化 Join 策略，不如一开始就不 Join、或在 Join 之前把数据量降到最低（where 过滤、group by 提前聚合）；大表 join 小表优先 BHJ、卡阈值就过滤小表或用 Hint 走 SHJ 并防 OOM；大表 join 大表用"分而治之"把内表均匀拆成多个子表转成多次 Broadcast Join，或建桶数一致、分桶字段等于 Join 字段的桶表走 Bucket Join。

**【展开讲解】**

通用思想：**降低数据量**——从 SQL 语法角度有两种方式，**where 过滤**或者 **group by 提前聚合**。

**14.1 大表 join 小表**

- 定义：不看绝对值，而是**大表与小表尺寸相差 3 倍以上**，就归类为大表 Join 小表场景。原文举例：参数 `spark.sql.autoBroadcastJoinThreshold` 是 100M、小表 110M，改成 200M 后又会遇到 210M 的小表，如此循环，靠调阈值追不上。
- 优先考虑 **BHJ**，它是 Spark 支持的 5 种 Join 策略中执行效率最高的。**前提条件是广播变量能够容纳小表的全量数据，所以可以过滤小表，让其满足广播的要求**。
- 实在满足不了阈值就退而求其次用 **SHJ**；为防止不确定因素，可以用 **Hint** 的方式指定 SHJ，但**注意防止 OOM**。

**14.2 大表 join 大表**

- 定义：参与 Join 的两张体量较大的事实表，**尺寸相差在 3 倍以内，且全部无法放进广播变量**；一般也不使用 SHJ，因为可能 OOM。
- **思路一：分而治之**——把"大表 Join 大表"降级为"大表 Join 小表"，先拆成多个简单任务再合并结果。核心是**通过均匀拆分内表**，要求每一个子表尺寸相对均匀，把一个复杂庞大的 Shuffle Join 转化为多个 Broadcast Joins，消除两张大表引入的海量数据分发，削减磁盘与网络开销；反之若内表拆分不满足条件就"白忙活"了。做法：人为在内表上加过滤条件，把内表划分为多个不重复的完整子集；外表依次与这些子集关联得到部分结果；最后用 `Union` 合并成完整结果，即端到端的关联计算。
- **思路二：桶表（Bucket Join）**——建表时指定桶表，两张参与 join 的桶表需满足：i、两张表桶数完全一样；ii、分桶字段 = Join 字段；iii、显示地使用 `USING` 声明存储格式。核心是两表按相同键做相同规则的分片/分桶且对应分片存同一节点，join 时本地完成、完全避免 shuffle。
- 注意：走 Bucket Join 要求比较严苛，生产中关联条件可能不止按桶 key 关联，**适用于 JOIN 键固定且频繁重复 JOIN**（如每天按 `user_id` 做 JOIN、每小时按 `session_id` 分析），分桶一次后续任务都不用 Shuffle；除此之外一般生产中不太建议使用桶表，因为会造成大量的小文件。

**【面试追问链】**
- 追问1：为什么不能靠不断调大 `spark.sql.autoBroadcastJoinThreshold` 来解决？（阈值追不上数据增长，100M→110M→200M→210M 会无限循环；而且小表一旦过大，广播本身会带来网络与内存风险）
- 追问2："分而治之"失效的条件是什么？（内表拆分后各子表尺寸不均匀、或子表仍无法被广播，Shuffle Join 没被真正消除，等于白做）
- 追问3：Bucket Join 的三个硬约束是什么？（两表桶数完全一样；分桶字段 = Join 字段；显示使用 `USING` 声明存储格式）

**【易错点】**
- 把"大表 join 小表"理解成绝对数据量——原文的定义是**两表尺寸相差 3 倍以上**。
- 只说桶表能免 Shuffle，漏掉"桶数一致 + 分桶字段等于 Join 字段 + `USING`"三条约束，也漏掉桶表会带来小文件的副作用。

---

### 🟡 熟悉 3：SparkSQL 的执行过程：Catalyst 优化器详解（原文第 3 节）

**【一句话答案】**
一条 SQL/DataFrame 依次经过 parser（Antlr）生成 Unresolved LogicalPlan → Analyzer 用 Rule 与 SessionCatalog 绑定成 Analyzed LogicalPlan → Optimizer 基于 RBO 规则优化 → 物理计划阶段用 strategy 生成多个 SparkPlan 再由 Cost Model 选出最优（CBO）→ `prepareForExecution` 生成最终可执行的 RDD 代码。

**【展开讲解】**

**3.1 SQL 解析阶段**：Spark 2.x 之后引入 **Antlr** 解析 SQL 语句，它是一款强大的语法生成器工具，Hive、Cassandra、Phoenix、Pig 以及 Presto 等大数据 SQL 解析都用到了它；目前最新版本的 Spark 使用的是 **ANTLR4**，通过它对 SQL 做词法分析并构建语法树。

**3.2 绑定逻辑计划 Analyzer**：parse 阶段生成了很多 unresolved alias、UnresolvedRelation 等未解析关键字，都属于 Unresolved LogicalPlan 的部分。**Unresolved LogicalPlan 仅仅是一种数据结构，不包含任何数据信息**，例如不知道数据源、数据类型、不同的列来自哪张表。Analyzer 阶段使用事先定义好的 Rule 以及 SessionCatalog 等信息对其进行 transform；SessionCatalog 统一管理各种函数资源信息和元数据信息（数据库、数据表、数据视图、数据分区与函数等），而 **Rule 是定义在 Analyzer 里面**的。

**3.3 逻辑优化阶段 Optimizer**：Analyzed Logical Plan 已可直接转成 Physical Plan 执行，但很多低效写法会带来效率问题，于是需要 Optimizer 得到更优的逻辑算子树。该阶段优化器主要是**基于规则的（Rule-based Optimizer，RBO）**，绝大部分规则是启发式规则，例如：

- i、列裁剪（过滤掉查询不需要使用到的列）
- ii、谓词下推（将过滤尽可能地下沉到数据源端）
- iii、常量累加（比如 1 + 2 这种事先计算好）
- iv、常量替换（比如 `SELECT * FROM table WHERE i = 5 AND j = i + 3` 可以转换成 `SELECT * FROM table WHERE i = 5 AND j = 8`）

**3.4 物理计划阶段 Physical Plan**：这一阶段使用**策略 strategy**。前面逻辑计划绑定与 Transformations 之后树的类型并没有改变（Expression 经过 Transformations 之后还是 Transformations，Logical Plan 还是 Logical Plan）；到这一阶段树的类型改变了，由 Logical Plan 转换成 Physical Plan。一个逻辑计划经过一系列策略处理得到多个物理计划（Spark 中由 SparkPlan 实现），再经过**代价模型（Cost Model）**得到选择后的物理计划；Cost Model 主要根据过去的性能统计数据选择最佳物理执行计划，这个过程就是 **CBO（基于代价优化）**。

**3.5 代码生成阶段**：物理执行计划标明代码层面的执行过程、最终的数据字段与字段类型、数据源的位置，但要执行还得生成完整代码、底层基于 Spark RDD 处理。Spark 最后还会有些 Rule 对物理执行计划进行处理，这个过程就是 **prepareForExecution**，这些 rule 定义在 `org.apache.spark.sql.execution.QueryExecution` 这个类当中的这个方法里面。

**【面试追问链】**
- 追问1：SQL 解析用的是什么工具？（Antlr，当前 Spark 用 ANTLR4，做词法分析并构建语法树）
- 追问2：Unresolved 和 Analyzed 逻辑计划的区别？（Unresolved 只是数据结构、不含任何数据信息；Analyzed 经 Analyzer 用 Rule + SessionCatalog 绑定后，知道数据源、类型、列来自哪张表）
- 追问3：RBO 和 CBO 分别在哪一步？（RBO 在 Optimizer 逻辑优化阶段用启发式规则；CBO 在物理计划阶段用 Cost Model 按统计信息选计划）

---

### 🟡 熟悉 4：Spark SQL 中常见的 join 策略有哪些？（原文第 6 节）

**【一句话答案】**
五种：Broadcast Hash Join（广播小表、不产生 Shuffle）、Shuffle Hash Join（按 join key 重分区后分区内建哈希表）、Sort Merge Join（Spark 默认，先排序后归并）、Cartesian Join（无 ON 条件时的笛卡尔积）、Broadcast Nested Loop Join（兜底策略，可能 OOM）。

**【展开讲解】**

**6.1 Broadcast Hash Join（BHJ）**，也称 Map 端 JOIN。一张表较小时使用，避免 Shuffle 开销，典型是事实表 join 维表。执行步骤（面试必备）：① 识别并选定小表——按数据量或用户 hint 自动确定，阈值由 `spark.sql.autoBroadcastJoinThreshold` 决定；② 将小表数据 collect 汇聚到 Driver 端；③ Driver 把小表封装成广播变量分发到所有大表所在 Executor；④ 各 Executor 本地依据 join key 构建哈希表；⑤ 大表数据"躺平"不动，**不会产生 shuffle**；⑥ 本地化 join，遍历大表分区逐条查哈希表并合并输出。
适用场景：i、仅支持等值 join，参加 join 的字段不要求排序；ii、支持除全外连接（full outer）之外的所有 join 类型，但左外关联、右外关联时小表不能作为主表、不生效；iii、被广播的小表数据量要小于 `spark.sql.autoBroadcastJoinThreshold` 值，**默认是 10MB**。
优点：减少网络传输开销、避免 Shuffle、适合小表对大表。缺点：小表较大时广播消耗大量网络带宽、每个 Executor 需存完整小表副本增加内存消耗、小表过大会内存不足或性能下降。

**6.2 Shuffle Hash Join（SHJ）**：两张表都太大无法广播、但其中一张表分区后每个分区小到能塞进内存时使用。步骤：① 用相同分区函数按 join key 对两表重分区；② 接收节点选较小的一张表作**构建侧**，把该分区数据读入内存构建哈希表（key 为 Join Key、value 为整行数据），**这一步是关键瓶颈，分区数据超内存会直接报 OOM，源码上并不会溢写而是直接报错**；③ 遍历**探测侧**数据按 join key 查哈希表，命中则合并输出。
适用场景：i、仅支持等值连接，join key 不要求排序；ii、支持所有 join 类型；iii、构建表（小表）大小的 factor 倍必须小于等于大表大小，factor 由 `spark.sql.shuffledHashJoinFactor` 决定、默认是 3，另外小表要小于 `spark.sql.autoBroadcastJoinThreshold * spark.sql.shuffle.partitions`（默认是 200）；iv、将 `spark.sql.join.preferSortMergeJoin`（default true）置为 false。
优点：相同 Join 键落同一分区、减少 Hash 冲突，比 Broadcast Join 更适合稍大的小表，并行度高。缺点：需 Shuffle 增加网络开销、Join 键不当会数据倾斜、内存使用较多可能 OOM。

**6.3 Sort Merge Join（SMJ）**：Spark 默认 Join 类型，适用两张大表，可通过 `spark.sql.join.preferSortMergeJoin` 配置、默认 true。核心是"先排序，后归并"，不会先加载所有数据到内存。阶段：① Shuffle 与分区——按 Join Key 重分区，保证相同 key 到同一 Executor；② 排序——每个 Executor 内对两个数据块分别按 join key 排序；③ 归并连接——两个有序流各维护一个"指针"比较 join key，相等则输出结果，不等则键值较小的指针后移一位，直到任一方遍历完，**由于已预排序，整个合并只需线性扫描一次**；④ 重复键处理——键匹配时还要缓存两个流中紧随其后拥有相同键的所有记录，对这些重复键记录计算笛卡尔积，处理完指针跳过这一整批。
条件与特点：i、仅支持等值连接；ii、支持所有 join 类型；iii、**因为需要排序，要求 Join Keys 可排序，但并不要求两个表是排好序的**；iv、内存不足以存储一张完整的表。优点：不需要将一侧数据全部加载到内存、即用即丢，适合两张大表、内存使用相对较少。缺点：排序增加计算开销、Join 键分布不均会性能下降、不支持非等值 join。

**6.4 Cartesian Join（Shuffle-and-replicate nested loop join）**：两表**没指定 join key（ON 条件）**时产生笛卡尔积，结果行数是两表行数的乘积。条件：i、仅支持内连接；ii、支持等值和不等值连接；iii、开启参数 `spark.sql.crossJoin.enabled=true`。

**6.5 Broadcast Nested Loop Join（BNLJ）**：没有合适的 JOIN 机制可供选择时的最终选择。Cartesian 与 BNLJ 之间：内连接或非等值连接优先选 Cartesian Join；非等值连接且一张表可被广播时选 Broadcast Nested Loop。**该 Join 类型可能会造成 OOM**。条件与特点：i、支持等值和非等值连接；ii、支持所有 JOIN 类型，优化点：a、右外连接时要广播左表；b、左外连接时要广播右表；c、内连接时要广播左右两张表。

**【面试追问链】**
- 追问1：BHJ 和 SHJ 的本质区别？（BHJ 广播小表、不产生 Shuffle；SHJ 两表都按 join key 重分区、在分区内建哈希表，必然有 Shuffle）
- 追问2：SHJ 分区数据超标会溢写吗？（不会，源码上直接报 OOM，所谓"溢写"是误传）
- 追问3：SMJ 为什么要求 Join Key 可排序，却不要求两表已排好序？（排序是执行计划自己做的阶段，只要求类型可比较、可排序）

---

### 🟡 熟悉 5：描述一下你对 Spark AQE 的理解（原文第 9 节）

**【一句话答案】**
AQE（Adaptive Query Execution）是 Spark 3.0 引入的特性，核心思想是基于运行时统计信息（数据大小、分区情况）动态调整执行计划，通过动态合并 Shuffle 分区、动态切换 Join 策略、动态优化数据倾斜三种机制，弥补静态 Catalyst 优化器只能依赖计划阶段统计与假设的不足。

**【展开讲解】**

Spark 3.0 之前查询优化主要依赖**静态的 Catalyst 优化器**，其优化（如谓词下推、列裁剪）基于静态统计信息与假设，无法在运行时按实际数据调整；AQE 在查询执行过程中动态调整执行计划。

三种机制：① **动态合并 Shuffle 分区**——Shuffle（join、groupBy 等）会生成大量小分区，AQE 在运行时按实际 Shuffle 数据量动态合并小分区，降低任务调度与数据传输开销；② **动态调整 Join 策略**——计划阶段基于静态统计选出的 Join 策略可能与实际不符，AQE 在运行时按实际数据大小调整，例如发现某张表比预期小就转为 Broadcast Join；③ **动态优化数据倾斜**——检测倾斜并把倾斜分区拆成多个子分区，均衡任务负载。

工作步骤：查询计划生成（Catalyst 生成初始物理计划）→ 执行阶段在 Shuffle 阶段收集运行时统计信息 → 动态优化执行计划 → 继续执行。

**9.1 动态合并 shuffle 分区参数**：

- i、`spark.sql.adaptive.coalescePartitions.enabled`：分区合并开关，默认 true。
- ii、`spark.sql.adaptive.advisoryPartitionSizeInBytes`：自适应优化期间 Shuffle 分区的大小（字节），默认值与老参数 `spark.sql.adaptive.targetPostShuffleInputSize` 保持一致，**默认是 64MB**；它是**最重要的配置参数**，定义合并过小分区或拆分倾斜分区时所追求的目标分区大小——Shuffle 后存在大量远小于该值的分区时按顺序扫描、把连续小分区合并到接近但不超过目标大小，远大于该值的倾斜分区则拆成多个更小的分区。
- iii、`spark.sql.adaptive.coalescePartitions.minPartitionSize`：合并后 Shuffle 分区的最小大小，默认 1MB。
- iv、`spark.sql.adaptive.coalescePartitions.initialPartitionNum`：合并前 Shuffle 分区的初始数量，未设置则等于 `spark.sql.shuffle.partitions`，即 200。
- v、`spark.sql.adaptive.coalescePartitions.minPartitionNum`：合并后建议的（不保证的）最小 shuffle 分区数，未设置则默认值为 Spark 集群的默认并行度。
- vi、`spark.sql.adaptive.coalescePartitions.parallelismFirst`：默认 true；为 true 时合并相邻 shuffle 分区不遵循 `advisoryPartitionSizeInBytes` 指定的目标大小，而是按集群默认并行度自适应计算、结果通常小于配置目标值，目的是最大化并行度并避免性能回归。**建议将此配置设置为 false 并遵循配置的目标大小。**

**9.2 动态优化倾斜参数**：

- i、`spark.sql.adaptive.skewJoin.enabled`：默认 true，通过拆分倾斜分区动态处理 join 倾斜。
- ii、`spark.sql.adaptive.skewJoin.skewedPartitionFactor`：默认 5.0，分区大小大于此系数乘分区大小中位数**并且**大于 `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`，才认为该分区倾斜。
- iii、`spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`：默认 256MB，分区大小大于此阈值**并且**大于 factor 乘分区大小中位数，则认为倾斜；理想情况下应设置为大于 `spark.sql.adaptive.advisoryPartitionSizeInBytes`。

生产上重点对 `spark.sql.adaptive.skewJoin.skewedPartitionFactor` 调优：**宽松设置（5.0-10.0）**用于轻度倾斜或拆分开销敏感场景；**保守设置（3.0-5.0）**用于数据倾斜明显场景；**激进设置（2.0-3.0）**用于对倾斜极度敏感、愿接受更多拆分开销的场景。

**9.3 动态 join 类型转换参数**：

- i、`spark.sql.adaptive.autoBroadcastJoinThreshold`：配置执行 join 时广播到所有 Executor 上的表的最大大小，设为 -1 可禁用广播；默认值与 `spark.sql.autoBroadcastJoinThreshold` 相同，**默认 10M**；两个参数都配置时，AQE 启动情况下前者优先级更高。
- ii、`spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin`：非空分区百分比低于该配置项（默认 0.2）时，AQE 可避免将此类 SMJ 转为 BHJ，因为一侧为空时许多任务立即完成、shuffle join 更快。

**9.4 局限性**：AQE 的本质是在每个 Shuffle 边界（Stage 划分处）停下来收集统计信息并重新划分任务，再按真实统计修改下一步执行计划——**没有 Shuffle，AQE 就完全是个摆设**。另外统计信息（尤其相关表大小）是磁盘上压缩后 + 序列化后的物理大小；分区合并的唯一依据是 Shuffle 落地磁盘的字节数，完全不考虑下游算子有多重多复杂，可能降低下游并行度。精简版：① 原理是利用 Shuffle 产生的中间统计信息（MapStatus），是压缩 + 序列化后的物理大小，存在 Driver 端；② 按真实统计动态合并分区、切换 Join 策略、优化倾斜 Join；③ Map 数量极多时 Driver 为防止内存撑爆会用高度压缩的数据结构（HighlyCompressedMapStatus）存储统计值，导致分区大小是粗略的平均估算值而非绝对精确值，可能让倾斜优化、分区合并出现不合理的判断。

**【面试追问链】**
- 追问1：AQE 在什么时机介入？（每个 Shuffle 边界/Stage 划分处停下来收集统计信息，再修改下一步执行计划；没有 Shuffle 就没有发挥空间）
- 追问2：`spark.sql.adaptive.autoBroadcastJoinThreshold` 和 `spark.sql.autoBroadcastJoinThreshold` 谁优先？（AQE 开启时前者优先，默认都是 10M，设 -1 可禁用广播）
- 追问3：为什么 AQE 判断倾斜会不准？（MapStatus 用 HighlyCompressedMapStatus 压缩存储，得到的是粗略平均估算值，不是精确分区大小）

---

### 🟡 熟悉 6：描述一下你对 Spark DPP 的理解（原文第 10 节）

**【一句话答案】**
DPP（Dynamic Partition Pruning，动态分区裁剪）是 Spark 3.0 引入的特性，主要处理涉及分区表的查询：通过子查询在运行时先拿到分区键值，再动态裁剪需要扫描的分区，解决静态分区裁剪在过滤条件依赖动态值（如子查询结果）时无法生效的问题。

**【展开讲解】**

背景：数据表通常按日期、地区等维度分区以提高可管理性与查询效率。传统分区裁剪（Partition Pruning）的条件往往在计划生成阶段静态确定，如果过滤条件包含动态值（如子查询结果），就无法在计划生成时确定分区范围，导致性能低下；DPP 允许在运行时动态裁剪分区，更精准地减少扫描数据量。

工作原理：① **子查询与分区裁剪条件**——DPP 核心思想是通过子查询动态生成分区裁剪条件，过滤条件基于子查询结果时，运行时先执行子查询获取具体分区键值，再据此动态裁剪分区；② **运行时裁剪**——与静态分区裁剪不同，裁剪在查询执行阶段动态进行，按实际运行时数据精准确定要访问的分区；③ **优化器支持**——Catalyst 优化器识别可应用 DPP 的查询场景，在逻辑计划中插入动态分区裁剪规则，物理计划执行阶段具体化为实际的分区裁剪操作。

优势：**减少数据扫描量**（避免扫描无关分区，减少 I/O 与计算消耗）、**适应动态查询场景**（过滤条件依赖子查询结果时静态裁剪无法发挥作用）、**灵活性**（不需要在查询编写时就明确指定分区键的具体值）。

适用场景：**子查询过滤**（如查询某日期范围内的数据，日期范围由另一个查询动态获取）、**动态数据范围查询**（数据范围不确定时动态裁剪）、**复杂的多表关联查询**（涉及多个分区表的关联，减少不必要的数据扫描与关联操作）。

**【面试追问链】**
- 追问1：DPP 和静态分区裁剪的区别？（静态在计划生成阶段按常量条件确定分区；DPP 在运行时先跑子查询拿到分区键值再裁剪）
- 追问2：DPP 靠什么实现？（Catalyst 识别可应用场景并在逻辑计划插入裁剪规则，物理执行阶段具体化）
- 追问3：什么场景 DPP 用不上？（过滤条件不含可推导的分区键、没有子查询驱动的动态值、非分区表）

---

### 🟡 熟悉 7：你们数仓用的是 HiveSQL 还是 SparkSQL，你平常怎么选择？（原文第 11 节）

**【一句话答案】**
这是开放题、没有对错，选哪边都能自圆其说：选 HiveSQL 就讲它适合数据仓库/ETL/报表、SQL 语法上手快、数据抽象与扩展性好，再点 SparkSQL 内存消耗大与学习曲线陡的缺点；选 SparkSQL 就讲它适合实时分析、复杂数据处理与交互式查询，高性能、多语言、支持流式与 UDF，再点 Hive 查询延迟高、HiveQL 表达力有限的缺点。

**【展开讲解】**

**如果选 HiveSQL：**
- 适用场景：**数据仓库**——Hive 本身就是数据仓库工具，适合存储管理大规模结构化数据并提供 SQL 接口，可定义表结构与分区，企业已有 Hive 数仓时它是首选；**ETL 流程**——抽取、转换、加载中用于数据预处理与清洗；**报表生成**——固定报表需求可用 HiveSQL 编写，查询速度相对较慢但非实时报表可接受。
- 优点：**SQL 语法**——HiveQL 类似 SQL，熟悉 SQL 的人快速上手、学习成本低；**数据抽象**——不必关心数据在 Hadoop 集群中的存储位置与格式，专注逻辑结构；**扩展性**——可处理大规模数据集，与 Hadoop 生态集成良好。
- SparkSQL 的缺点：**内存消耗**——数据缓存在内存中，大规模数据集需要大量内存，不足会性能下降或程序崩溃；**学习曲线**——相对 Hive 更陡，需要一定编程与开发能力。

**如果选 SparkSQL：**
- 适用场景：**实时数据分析**——支持流式数据处理，如实时监控传感器数据、实时分析用户行为；**复杂数据处理**——机器学习、图计算等场景，API 与函数库丰富；**交互式查询**——可在 Spark shell 或 Jupyter Notebook 中直接写 SparkSQL 做数据探索。
- 优点：**高性能**——数据缓存在内存中，减少查询与计算延迟，处理大规模数据集通常比 Hive 快；**灵活性**——支持 Scala、Java、Python、R 多种语言，支持自定义函数与 UDF；**实时处理**——支持流式数据处理，满足实时性要求高的场景。
- HiveSQL 的缺点：**查询速度**——Hive 把 SQL 查询转换为 MapReduce 任务执行，每次查询都要作业调度与数据读取，延迟较高，不适合实时性要求高的场景；**灵活性**——HiveQL 表达能力相对有限，不支持复杂数据处理与计算，高级分析需求可能无法满足。

**【面试追问链】**
- 追问1：这题怎样答才不空洞？（先给结论再给场景与优缺点对照，最后落到自己团队的选择理由与一个具体约束，如延迟要求或内存资源）
- 追问2：为什么说 SparkSQL 更快？（数据缓存在内存中、减少查询与计算延迟；而 Hive 把 SQL 转成 MapReduce 任务，每次都有作业调度与数据读取开销）
- 追问3：SparkSQL 的代价是什么？（内存消耗大，内存不足会性能下降甚至程序崩溃；学习曲线比 Hive 陡）

---

### 🟡 熟悉 8：为什么建议使用 DataSet，而不建议使用 DataFrame？（原文第 13 节）

**【一句话答案】**
因为 DataFrame 在编译期缺少类型安全检查、只能运行时出错，而 DataSet 保存了类型信息、是强类型的、提供编译时类型检查；且 Spark 2.0 起两者统一为 DataFrame = DataSet[Row]，DataSet 是 DataFrame 的超集，后期版本中 DataSet 会逐步取代 RDD 与 DataFrame。

**【展开讲解】**

SparkSQL 提供 DataFrame 和 DataSet 两个抽象；同样的数据给到 RDD、DataFrame、DataSet 三个结构，经过系统计算逻辑都得到相同结果，不同的是执行效率与执行方式。后期 Spark 版本中 DataSet 会逐步取代 RDD 和 DataFrame 成为唯一的 API 接口，因此后续生产中建议使用 DataSet。

**DataFrame**：前身是 SchemaRDD，Spark 1.3 更名为 DataFrame；不继承 RDD，自己实现了 RDD 的大部分功能。与 RDD 类似也是分布式数据集，可看做分布式 Row 对象的集合，提供了由列组成的详细 Schema 信息使其可以得到优化；不仅有比 RDD 更多的算子，还可进行执行计划的优化。它更像传统数据库的二维表格，除数据外还记录结构信息即 schema，支持嵌套数据类型（struct、array 和 map）；API 提供的是高层关系操作，比函数式 RDD API 更友好、门槛更低。**劣势在于编译期缺少类型安全检查，导致运行时出错**，所以后续逐渐被 DataSet 取代。

**DataSet**：Spark 1.6 添加的新接口；与 RDD 相比保存了更多描述信息，概念上等同于关系型数据库中的二维表；**与 DataFrame 相比保存了类型信息，是强类型的，提供编译时类型检查**。调用 Dataset 的方法会先生成逻辑计划，再由 Spark 优化器优化、生成物理计划，最后提交集群运行。DataSet 包含了 DataFrame 的功能，Spark 2.0 中两者统一：**DataFrame 表示为 DataSet[Row]，即 DataSet 的子集。**

**【面试追问链】**
- 追问1：DataFrame 和 DataSet 最关键的区别？（DataFrame 编译期无类型检查、只能运行时出错；DataSet 强类型、有编译时类型检查）
- 追问2：Spark 2.0 之后两者的关系？（统一为 DataFrame = DataSet[Row]，DataFrame 是 DataSet 的子集）
- 追问3：DataSet 的执行还走优化器吗？（走，调用方法先生成逻辑计划，再经优化器优化生成物理计划后提交集群）

---

### ⚪ 了解 9：你知道 Spark SQL 和 Spark Core 的关系是什么呢？（原文第 1 节）

**【核心结论】**
Spark Core 特指 Spark 底层执行引擎（Execution Engine），包括调度系统、存储系统、内存管理、Shuffle 管理等核心功能模块；Spark SQL 凌驾于 Spark Core 之上，是一层独立的优化引擎（Optimization Engine）。Spark Core 负责执行、Spark SQL 负责解析优化，**Spark SQL 优化过后的代码依然要交付 Spark Core 来做执行**，链路为 SQL 语句 → Catalyst → RDD → Cluster。

---

### ⚪ 了解 10：Spark SQL 内部调优主要有哪些部分吗？ ⚠️（原文第 2 节）

**【核心结论】**
两块：**Catalyst 优化器**，负责创建并优化执行计划，包含创建语法树并生成执行计划、逻辑阶段优化、物理阶段优化 3 个功能模块，地位极其重要；**Tungsten**，用于衔接 Catalyst 执行计划与底层 Spark Core 执行引擎，主要负责优化数据结构与可执行代码。

---

### ⚪ 了解 11：Tungsten 代码生成分为哪几部分？每部分都做了哪些事情？（原文第 4 节）

**【核心结论】**
Tungsten 主要在数据结构和执行代码两方面优化：数据结构优化指 Unsafe Row——本质是字节数组，以极紧凑格式存储 DataFrame 每条记录，替代默认的 `org.apache.spark.sql.Row` 对象封装以削减存储开销；执行代码优化指全阶段代码生成，动态生成高效字节码替代解释执行。代码生成分三部分：① 表达式代码生成（Expression Codegen）——把表达式转成直接操作二进制数据的 JVM 字节码，消除虚函数调用、做内联优化；② 全阶段代码生成（Whole-Stage Code Generation，WSCG）——把 Filter + Project + HashAggregate 等连续算子融合成单个循环，避免中间结果物化，并做循环展开与向量化；③ 排序与聚合代码生成（Sort/Aggregate Codegen）——生成定制化排序器直接比较原始类型、聚合器直接更新中间状态而不用 HashMap 等通用容器。

---

### ⚪ 了解 12：Spark SQL 中常见的 join 类型有哪些？（原文第 5 节）

**【核心结论】**
Apache Spark 3.x 支持七种：INNER JOIN（未指定时的默认类型，只返回满足 join condition 的数据）、CROSS JOIN（笛卡尔积，结果行数 m\*n，生产尽量不用）、LEFT OUTER JOIN（等价 LEFT JOIN，右表未关联处补 null）、RIGHT OUTER JOIN（等价 RIGHT JOIN，左表未关联处补 null）、FULL OUTER JOIN（左右表所有匹配与不匹配数据都返回）、LEFT SEMI JOIN（只返回匹配右表的左表数据，可用 IN/EXISTS 改写）、LEFT ANTI JOIN（只返回没匹配到右表的左表数据，可用 NOT IN 改写，hive 没有 anti join）。

---

### ⚪ 了解 13：Spark 是如何选择 Join 策略的？（原文第 7 节）

**【核心结论】**
有 join 提示（hints）时，在支持的情况下提示啥就用啥。无 hints 时逐条对照：**等值连接**——① join 类型支持且一张表可被广播（`spark.sql.autoBroadcastJoinThreshold`，默认 10MB）则选 broadcast hash join；② `spark.sql.join.preferSortMergeJoin` 为 false 且一张表足够小（可构建 hash map）则选 shuffle hash join；③ join keys 是排序的则选 sort-merge join；④ 是内连接则选 cartesian join；⑤ 没有可选策略时最终选 broadcast nested loop join，即使可能 OOM。**非等值连接**——① 一张表足够小可广播则选 broadcast nested loop join；② 内连接则选 cartesian product join；③ 可能 OOM 或没有可选策略则最终选 broadcast nested loop join。

---

### ⚪ 了解 14：Spark 如何自定义 UDF，使用 scala 编写 ⚠️（原文第 8 节）

**【核心结论】**
在 Spark 中用 Scala 编写自定义 UDF（User Defined Function）并应用于 DataFrame 的列，有 Spark DSL 与 Spark SQL 两种用法，一般流程三步：① 定义 UDF 函数——先定义一个普通 Scala 函数作为 UDF 逻辑；② 注册 UDF——用 `org.apache.spark.sql.functions.udf` 方法把 Scala 函数注册为 UDF；③ 在 DataFrame 中使用 UDF——把注册好的 UDF 应用到 DataFrame 的列上。

---

## ✅ 自测清单

> 进度：0/14（✅ 0 / 🟨 0 / ⬜ 14）｜ 最近复习：— ｜ 待攻克：0

下表按必背 → 熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 使用 spark sql 如何减少小文件？ | 必背 | ⬜ | — | 未复习 |
| 2 | Spark 中表 Join 的优化（大表 join 小表 / 大表 join 大表）？ | 必背 | ⬜ | — | 未复习 |
| 3 | SparkSQL 的执行过程：Catalyst 优化器详解 | 熟悉 | ⬜ | — | 未复习 |
| 4 | Spark SQL 中常见的 join 策略有哪些？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | 描述一下你对 Spark AQE 的理解 | 熟悉 | ⬜ | — | 未复习 |
| 6 | 描述一下你对 Spark DPP 的理解 | 熟悉 | ⬜ | — | 未复习 |
| 7 | 你们数仓用的是 HiveSQL 还是 SparkSQL，你平常怎么选择？ | 熟悉 | ⬜ | — | 未复习 |
| 8 | 为什么建议使用 DataSet，而不建议使用 DataFrame？ | 熟悉 | ⬜ | — | 未复习 |
| 9 | 你知道 Spark SQL 和 Spark Core 的关系是什么呢？ | 了解 | ⬜ | — | 未复习 |
| 10 | Spark SQL 内部调优主要有哪些部分吗？ | 了解 | ⬜ | — | 未复习 |
| 11 | Tungsten 代码生成分为哪几部分？每部分都做了哪些事情？ | 了解 | ⬜ | — | 未复习 |
| 12 | Spark SQL 中常见的 join 类型有哪些？ | 了解 | ⬜ | — | 未复习 |
| 13 | Spark 是如何选择 Join 策略的？ | 了解 | ⬜ | — | 未复习 |
| 14 | Spark 如何自定义 UDF，使用 scala 编写 | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · 线上 Join 策略与广播阈值

我们 `spark.sql.autoBroadcastJoinThreshold` 实际配的是 ____（默认 10MB），`spark.sql.join.preferSortMergeJoin` 是 ____。那次大表 join 小表报的是 ____，最后是用 ____（Hint / 过滤小表 / 拆分内表）解决的，作业时长从 ____ 降到 ____。踩过的坑是 ____。

#### 2026-12-13 · AQE 的开关与实际参数

我们集群 `spark.sql.adaptive.enabled` 是 ____，`spark.sql.adaptive.advisoryPartitionSizeInBytes` 配的是 ____（默认 64MB），`spark.sql.adaptive.coalescePartitions.parallelismFirst` 有没有改成 false 是 ____。出现过的问题现象是 ____，排查路径是先看 ____ 再看 ____，根因是 ____。

#### 2026-12-13 · 小文件治理的实际动作

我们在 ____ 库/表上做的小文件治理动作是 ____（`repartition` / `DISTRIBUTE BY` / AQE 分区合并 / 调 `spark.sql.files.maxRecordsPerFile`），治理前单分区文件数约 ____，治理后约 ____。我确认过的一个成因是 ____（动态分区 / 分桶 / 大表深度过滤后直接写出）。

**面试回顾**

被问到 SparkSQL 那题时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 SparkSQL 的 ____ 和 ____ 放在一起对比，最关键的一条差异我记成 ____。

---

## 🔗 关联文档

- **上游基础**：09-02 Spark基础架构与执行流程-YARN组件与作业调度
- **上游基础**：09-03 Spark Core核心原理-RDD血缘容错与OOM
- **下游深入**：09-05 Spark Shuffle机制-四类ShuffleManager与调优
- **下游深入**：09-06 Spark内存模型-统一内存管理与BlockManager
- **被追问延伸**：09-04 Spark RDD算子系列-常用算子与Shuffle判断
- **被追问延伸**：10-xx Spark 数据倾斜与 Join 调优实战（待建）
