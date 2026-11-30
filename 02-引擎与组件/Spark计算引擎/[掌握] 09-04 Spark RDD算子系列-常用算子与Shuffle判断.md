# [掌握] 09-04 Spark RDD算子系列-常用算子与Shuffle判断

## 📌 一句话总览

> 本文档是 Spark Core 的算子专题：按"谁是 Action / 谁是 Transformation、谁触发 Shuffle、易混算子怎么选"三条线，把 collect / groupByKey / reduceByKey / mapPartitions / coalesce 等常考算子的功能、区别与选型讲清，最后落到创建 RDD 与手写 wordcount。
>
> 原资料自评"题目偏简单，社招三年以上问的概率非常低"，因此本篇没有必背点，定位是 09-02 / 09-03 的补充查漏：算子题常被顺着追问落盘开销与数据倾斜。
>
> 考察频率 ★★★ ｜ 必背点数 0/12 ｜ 建议时长 22min

---

## 🗺️ 知识地图

```text
Spark RDD算子系列
├── 一、算子分类：谁触发执行
│   ├── Action 与 Transformation 的区别（熟悉）← 高频追问
│   ├── Action 算子清单与功能（熟悉）
│   └── Transformation 算子清单与功能（熟悉）
├── 二、Shuffle 判断：谁要落盘
│   ├── 会引起 Shuffle 的算子（了解）
│   ├── 不会引起 Shuffle 的算子（了解）
│   └── Repartition 与 Coalesce（了解）
├── 三、易混算子对比
│   ├── map 与 mapPartitions（了解）
│   ├── groupByKey 与 reduceByKey（熟悉）← 高频追问
│   ├── 四种聚合类算子（了解）
│   └── foreach 与 foreachPartition（熟悉）
└── 四、手写与入门
    ├── 创建 RDD 的两种方式（了解）
    └── 用 RDD 实现 wordcount（了解）
```

---

## 📖 核心内容

### 🟡 熟悉 1：Spark 的 Action 算子和 Transformation 算子的区别？（原文第 1 节）

**【一句话答案】**
Transformation 对已有 RDD 创建新 RDD 且惰性记录、不触发执行；Action 是最后的触发操作，返回非分布式结果并触发一个 Job，连带执行它之前所有 Transformation。

**【展开讲解】**
- **Transformation**：对已有 RDD 创建一个新的 RDD，特点是 lazy——如果一个应用里只定义了 transformation 操作，即使执行该应用，这些操作也不会跑。它们只记录对 RDD 做了哪些操作，不会自发执行；只有当后面接了一个 action，所有 transformation 才会执行。Spark 通过这种 lazy 特性做底层的应用执行优化，避免产生过多中间结果。
- **Action**：对 RDD 进行最后的操作，或称为触发操作，比如遍历、reduce、保存到文件等，并可以把结果返回给 Driver 程序。action 执行会触发一个 Spark Job 的运行，从而触发这个 action 之前所有 transformation 的执行。
- **三个判断维度**：① 返回值类型——Transformation 返回一个新的 RDD，Action 返回一个非分布式的结果（通常是 Scala 集合或基本数据类型）；② 惰性执行——Transformation 通常惰性执行，只有描述转换、不立即触发计算；③ 操作触发时机——Transformation 只在数据集上定义一系列转换，遇到 Action 时 Spark 才按依赖关系图（DAG）执行之前定义的 Transformation 并把结果返回 Driver。

**【面试追问链】**
- 追问1：只写了 transformation 的 Spark 应用会执行吗？（不会，lazy 只记录操作，等 action 触发）
- 追问2：现场怎么判断一个算子的类型？（看返回值：返回 RDD 是 Transformation，返回非分布式结果是 Action）
- 追问3：lazy 特性给 Spark 带来了什么好处？（底层可做应用执行优化，避免产生过多中间结果）

**【易错点】**
- 把"Transformation 不立即执行"说成"Transformation 不参与计算"——它们最终会在 action 触发后执行，只是延迟到那一刻才跑。

---

### 🟡 熟悉 2：请列举 Spark 的 Action 算子，并简述功能（原文第 2 节）

**【一句话答案】**
判据是返回值不是 RDD；记住 collect / foreach / count / reduce / saveAsTextFile 五个的功能，就够应付这一题。

**【展开讲解】**
是否为 Action 算子，看返回值是不是返回了一个 RDD：是则转换算子，否则就是行动算子。
1. **collect**：将 RDD 的所有元素收集为一个单节点数组，并返回给 Driver。
2. **foreach**：对 RDD 的每个元素都执行一次无参函数 f。
3. **count**：返回 RDD 的元素总个数到 Driver。
4. **reduce**：对 RDD 的所有元素进行聚合，先分区内聚合、后分区间聚合，聚合结果返回给 Driver。
5. **saveAsTextFile**：将 RDD 的所有元素存储为指定文件系统上的普通文本。

**说明：慎用 collect**——它会从远程集群拉取数据到 driver 端，最后把大量数据汇集到 driver 节点上、用数组存放、占用 JVM 堆内存，非常容易造成内存溢出，只用作小型数据的观察。

**面试小技巧**：千万不要只是简单罗列，一定要对每一个算子做简单的功能说明。

**【面试追问链】**
- 追问1：为什么生产上慎用 collect？（数据全量拉回 Driver 堆内存，容易 OOM，只适合小数据观察）
- 追问2：reduce 的聚合是分区内先做还是直接全局做？（先分区内聚合，后分区间聚合）
- 追问3：如果面试官只让你报三个，报哪三个？（collect / foreach / count 即可，但要各补一句功能）

---

### 🟡 熟悉 3：请列举 Spark 的 Transformation 算子，并简述功能（原文第 2.1 节）

**【一句话答案】**
九个常用转换算子按"一对一 / 一对多 / 过滤 / 分区内 / 分组聚合 / 合并 / 关联 / 重分区"记功能，其中 groupByKey 最该少用、reduceByKey 生产首选。

**【展开讲解】**
1. **map**：一对一转换，将每条记录映射为新记录。
2. **flatMap**：一对多转换，先 map 再 flatten（打平），常用于切分单词。
3. **filter**：过滤，保留返回 true 的记录。
4. **mapPartitions**：性能优化利器，以分区为单位进行转换（避免重复创建对象），比 map 更高效。
5. **groupByKey**：按 Key 分组，数据全部 Shuffle 到磁盘，慎用（易引发数据倾斜）。
6. **reduceByKey**：生产首选，在 Map 端先进行局部聚合（预聚合），极大减少 Shuffle 数据量。
7. **union**：合并两个 RDD / DataFrame，不去重。
8. **join**：关联查询，底层通常是 Sort Merge Join。
9. **repartition(n) / coalesce(n)**：重分区。repartition 会引发全量 Shuffle；coalesce 仅用于减少分区，默认情况下不产生 Shuffle。

**【面试追问链】**
- 追问1：flatMap 和 map 差在哪？（map 一对一，flatMap 先 map 再打平，常用于切词）
- 追问2：哪个转换算子生产上最该避开？（groupByKey——全量 Shuffle 落盘且易倾斜，能用 reduceByKey 就用 reduceByKey）
- 追问3：join 底层一般是什么 Join？（Sort Merge Join）

---

### ⚪ 了解 4：请列举会引起 Shuffle 过程的 Spark 算子，并简述功能（原文第 3 节）

**【核心结论】**
五类：① 去重 `distinct`（全局去重，所有分区放一起都没有重复数据）；② 聚合 `groupByKey`、`reduceByKey`、`aggregateByKey`、`combineByKey`、`countByKey`、`countByValue`；③ 排序 `sortByKey`、`sortBy`；④ 双 RDD `join`（两个 RDD 中 key 相同的连接在一起）、`cogroup`（先把分区内的元素按 key 聚合，再把分区之间按 key 聚合）、`intersection`（交集）、`subtract`（差集）；⑤ 重分区 `repartition`。
⚠️ 重点说明：面试中可以体现，大多数看似 shuffle 算子其实是"墙头草"算子，真正的纯 shuffle 算子并不多，一般来说只有 `sortByKey`、`sortBy`、`repartition`。

---

### ⚪ 了解 5：不会引起 Shuffle 过程的常见 Spark 算子有哪些？（原文第 3.1 节）

**【核心结论】**
- `map(func)`：将每条输入记录转换成另一条输出记录（1:1）。
- `mapValues(func)`：仅针对 KV 类型，只对 Value 进行转换，Key 保持不变。
- `flatMap(func)`：将每条记录转换成多条记录并打平，常用于处理集合或拆分字符串（1:N）。
- `filter(func)`：按条件保留满足的记录，剔除不满足的。
- `mapPartitions(func)`：以分区为单位进行转换，适合在函数内初始化资源（如数据库连接），比 map 高效。
- `glom()`：将每个分区内的记录合并为一个数组，将 RDD 变为嵌套结构（分区 → 数组）。
- `union(other)`：合并两个 RDD，简单叠加，不去重。
- `sample(withReplacement, fraction)`：按比例随机抽样数据，常用于数据预处理或倾斜诊断。

---

### ⚪ 了解 6：Repartition 和 Coalesce 的关系与区别？（原文第 4 节）

**【核心结论】**
关系：两者都用来改变 RDD 的 partition 数量，repartition 底层调用的就是 coalesce 方法——`coalesce(numPartitions, shuffle = true)`，利用 HashPartitioner 重新分区。
区别：① repartition 一定会发生 shuffle，coalesce 根据传入参数判断是否发生 shuffle；② coalesce 只有分区变小才会生效，repartition 不管分区变大变小都会生效；③ 一般需要 shuffle 的情况用 `repartition()`，不需要 shuffle 的情况用 `coalesce()`。
⚠️ 切记：coalesce 算子合并的是分区的 iterator，因此 **coalesce 并不会产生 OOM**。

---

### ⚪ 了解 7：map 和 mapPartitions 的区别？（原文第 5 节）

**【核心结论】**
- 数据处理角度：map 是分区内一个数据一个数据地执行，类似串行；mapPartitions 以分区为单位做批处理操作。
- 功能角度：map 只做转换、不增减数据；mapPartitions 传入一个迭代器、返回一个迭代器，不要求元素个数不变，所以可以增加或减少数据。
- 性能角度：可以把 map 看成 mapPartitions 的高级封装、mapPartitions 是 map 的底层算子；在不破坏 iterator 原则的情况下，两者性能是一样的。
- 举例：对一个含 100 条 log 数据的分区，map 要执行 100 次函数，mapPartitions 一个 task 只执行一次 function、一次接收整个 partition 的数据；若函数里要建 redis / jdbc 连接，map 要为每个元素建一次连接，mapPartitions 每个 partition 只建一次——这也是生产上写库要用 mapPartitions 的原因，能大幅降低数据库压力。

---

### 🟡 熟悉 8：聊一聊 groupByKey 和 reduceByKey 哪个性能更佳？（原文第 6 节）

**【一句话答案】**
一般 reduceByKey 性能更高：它在 Shuffle 前对分区内相同 key 做预聚合（combine），大幅减少 shuffle writer 落盘量与 reader 拉取量；但若所有 key 都不相同，预聚合失效，此时 groupByKey 反而更好。

**【展开讲解】**
- **groupByKey**：作用在 PairRDD 或（k, v）RDD 上，返回一个 `(k, Iterable<v>)`，主要作用是把相同 key 的所有键值对分组到一个集合序列中，顺序不确定。
- **reduceByKey**：按相同 Key 对 Value 做聚合，对相同 key 的数据进行处理，最终每个 key 只保留一条记录。
- **从预聚合角度**：两者都可能存在 shuffle，但 reduceByKey 可以在 shuffle 前对分区内相同 key 的数据做预聚合（combine），保证每个分区里每个 key 只有一条数据，大大减少 shuffle writer 落盘的数据量，也减少 shuffle reader 拉取的数据量；groupByKey 只是分组、不存在数据量减少的问题，所以一般 reduceByKey 性能更高。
- **例外**：之所以说"一般"，是因为如果数据集中所有 key 都不同，预聚合就会失效，两者经过 shuffle 的数据量一样，而 reduceByKey 的功能比 groupByKey 多一项，所以此时 groupByKey 的性能更高。
- **从功能角度**：reduceByKey 其实包含分组 + 聚合两个功能，groupByKey 只能分组不能聚合；分组聚合场合推荐 reduceByKey，只需分组不需要聚合时只能用 groupByKey。

**【面试追问链】**
- 追问1：什么情况下 groupByKey 反而更快？（所有 key 都不同，预聚合失效，两者 shuffle 数据量相同，而 reduceByKey 多一层聚合逻辑）
- 追问2：reduceByKey 的预聚合发生在哪一步？（shuffle 之前、分区内，即 Map 端）
- 追问3：只分组不聚合该用哪个？（groupByKey）

**【易错点】**
- 把"reduceByKey 一定更快"说死，漏掉"所有 key 唯一时预聚合失效"这个例外。

---

### ⚪ 了解 9：常见的聚合类算子 reduceByKey、foldByKey、aggregateByKey、combineByKey 区别？（原文第 7 节）

**【核心结论】**
- **reduceByKey**：相同 key 的第一个数据不进行任何计算，分区内和分区间计算规则相同。
- **aggregateByKey**：相同 key 的第一个数据和初始值进行分区内计算，分区内和分区间计算规则可以不相同。
- **foldByKey**：相同 key 的第一个数据和初始值进行分区内计算，分区内和分区间计算规则相同。
- **combineByKey**：计算时发现数据结构不满足要求，可以让第一个数据转换结构；分区内和分区间计算规则可以不相同。

---

### 🟡 熟悉 10：foreach 和 foreachPartition 的区别？（原文第 8 节）

**【一句话答案】**
foreach 逐条调用、可能每条都建一次连接；foreachPartition 一个分区只拿一次 iterator、只建一次连接并批量插入，所以生产上写库推荐 foreachPartition——但用坏 iterator 的懒加载会 OOM。

**【展开讲解】**
- foreachPartition 可以提高效率：比如用 foreach 把 RDD 中所有数据写 Mongo，就会一条数据一条数据地写，每次函数调用可能就会创建一个数据库连接，频繁创建和销毁连接，性能非常低下；换成 foreachPartition 一次拿到一个分区的 iterator，那么每个 partition 只要创建一个数据库连接即可，然后执行批量插入操作，性能比较高。
- 因此生产环境一般都建议使用 foreachPartition 完成数据库操作。
- 风险：与 mapPartitions 类似，foreachPartition 如果使用不当、损坏了 iterator 的懒加载，那么当一个分区的数据量特别大时，可能造成 OOM。

**【面试追问链】**
- 追问1：为什么生产环境建议用 foreachPartition 写库？（一个分区只建一次连接 + 批量插入，降低数据库压力）
- 追问2：foreachPartition 的风险是什么？（破坏 iterator 懒加载 + 单分区数据量过大 → OOM）
- 追问3：用 foreach 写 Mongo 会怎样？（一条数据一次函数调用，可能每次建连接，频繁创建销毁，性能低下）

**【易错点】**
- 只答"一个按条、一个按分区"，漏掉"连接创建次数"这个真正的性能差异点。

---

### ⚪ 了解 11：如何创建一个 RDD，有几种方式，举例说明（原文第 9 节）

**【核心结论】**
开始 Spark 核心编程时第一件事就是创建初始 RDD（所有 RDD 的祖先），它通常代表 Spark 应用程序的输入数据；只有初始 RDD 由 SparkContext 创建，其他 RDD 都只能由另外的 RDD 转换而来。两种方式：① 使用程序中的集合创建，主要用于测试——集合元素类型就是 RDD 的泛型类型，Spark 主要提供 `parallelize` 和 `makeRDD` 两个函数；② 使用 `textFile` 读取本地文件或 HDFS 上的文件。

---

### ⚪ 了解 12：使用 Spark RDD 实现 wordcount 的程序，并做相应解释（原文第 10 节）

**【核心结论】**
流程就是四步：`flatMap` 按空格切词并打平 → `map` 映射成 `(word, 1)` → `reduceByKey` 对相同 key 累加 → `collect` 把结果拉回 Driver 打印。原文代码：

```scala
import org.apache.spark.{SparkConf, SparkContext}

object WordCount {
  def main(args: Array[String]): Unit = {
    // 初始化 SparkConf 和 SparkContext
    val conf = new SparkConf().setAppName("WordCountApp").setMaster("local")
    val sc = new SparkContext(conf)

    // 读取文本文件并创建 RDD
    val textFile = sc.textFile("path/to/your/textfile.txt")

    // 对每一行进行分词，并将单词映射为 (word, 1) 的键值对
    val words = textFile.flatMap(line => line.split(" "))

    // 将每个单词映射为 (word, 1) 的键值对
    val wordCounts = words.map(word => (word, 1))

    // 对相同的单词进行计数
    val counts = wordCounts.reduceByKey((a, b) => a + b)

    // 收集结果并打印
    val output = counts.collect()
    output.foreach { case (word, count) =>
      println(s"$word: $count")
    }

    // 停止 SparkContext
    sc.stop()
  }
}
```

原文的七步解释：① 初始化 SparkConf（setAppName 设应用名、setMaster("local") 本地模式）与 SparkContext（Spark 与集群交互的核心入口）；② `sc.textFile(...)` 读取文本文件，每一行是 RDD 的一个元素；③ `flatMap(line => line.split(" "))` 把每行拆成单词并展平为一个 RDD；④ `map(word => (word, 1))` 把每个单词映射成键值对；⑤ `reduceByKey((a, b) => a + b)` 对相同 key 的值累加，得到每个单词的总出现次数；⑥ `collect()` 把元素收集到 Driver 返回数组，再用 foreach 遍历打印；⑦ `sc.stop()` 停止 SparkContext、释放资源。

---

## ✅ 自测清单

> 进度：0/12（✅ 0 / 🟨 0 / ⬜ 12）｜ 最近复习：— ｜ 待攻克：0

复习完本文档后，盖住上面内容，逐条口述自测，然后更新下表的状态列。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
|---|---|---|---|---|---|
| 1 | Action 算子和 Transformation 算子的区别？ | 熟悉 | ⬜ | — | 未复习 |
| 2 | 请列举 Spark 的 Action 算子并简述功能 | 熟悉 | ⬜ | — | 未复习 |
| 3 | 请列举 Spark 的 Transformation 算子并简述功能 | 熟悉 | ⬜ | — | 未复习 |
| 4 | 哪些算子会引起 Shuffle？哪些是"纯 shuffle"算子？ | 了解 | ⬜ | — | 未复习 |
| 5 | 哪些常见算子不会引起 Shuffle？ | 了解 | ⬜ | — | 未复习 |
| 6 | Repartition 和 Coalesce 的关系与区别？会不会 OOM？ | 了解 | ⬜ | — | 未复习 |
| 7 | map 和 mapPartitions 的区别？为什么写库要用 mapPartitions？ | 了解 | ⬜ | — | 未复习 |
| 8 | groupByKey 和 reduceByKey 哪个性能更佳？什么情况下反过来？ | 熟悉 | ⬜ | — | 未复习 |
| 9 | reduceByKey、foldByKey、aggregateByKey、combineByKey 的区别？ | 了解 | ⬜ | — | 未复习 |
| 10 | foreach 和 foreachPartition 的区别？各自风险？ | 熟悉 | ⬜ | — | 未复习 |
| 11 | 如何创建一个 RDD，有几种方式？ | 了解 | ⬜ | — | 未复习 |
| 12 | 用 RDD 手写 wordcount 并解释每一步 | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：逐条盖住答案口述，讲完回头看，把 ⬜ 替换成 🟨 或 ✅；「最近复习」填当天日期，「卡在哪」只写半句话（如"忘了 coalesce 只减不加"）。
> ② 今天该复习什么：只看「状态不是 ✅ 且 最近复习超过 7 天」的行——这就是间隔重复。
> ③ 第二轮不要重置：只改状态 / 最近复习 / 卡在哪三列，不删行、不重排、**不加列**；**「卡在哪」列一定要留着**，那是上一轮的战果，面试前 10 分钟你只能看这一列。
> ④ 错题本：本篇无必背点，凡标成 🟨 的**熟悉**条目（1~3、8、10 号），抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说「统计本文档自测清单里三种符号各多少个，更新进度快照行」即可。

---

## 📝 我的笔记

> 这一节只写**只有你写得出来**的东西：你线上的参数、你踩过的坑、你被追问卡壳的地方。技术原理谁都能背，项目细节编不出来。

#### 2026-11-30 · groupByKey 与 reduceByKey 的线上取舍

我线上用 groupByKey 的作业是____，数据量级____，有没有出现倾斜（某个 task 特别慢/Executor OOM）：____；后来我换成____（reduceByKey / aggregateByKey / 保持 groupByKey），换完耗时从____变成____。

#### 2026-11-30 · mapPartitions / foreachPartition 写库实战

我写库用的是____（mapPartitions / foreachPartition / 其他），目标库是____；单批处理条数配的是____，连接池大小____；我有没有因为分区数据量过大把 Executor 打 OOM：____，当时的报错是____。

#### 2026-11-30 · coalesce / repartition 与小文件

我合并小文件用的是____（coalesce / repartition），分区数从____降到____；有没有因为用错算子触发多余 Shuffle：____；写 Hive 表后单文件大小大概是____。

#### 2026-11-30 · 算子调试习惯

我本地跑 wordcount 这类小逻辑时用的 master 是____；排查算子是否触发 Shuffle 我看的地方是____（Spark UI 的 Stage / DAG 图 / explain）；被追问"这个算子会不会 shuffle"时我卡在过____。

#### 面试回顾

这个主题被面试官问过吗？____；我当时的回答____；卡壳在____。

#### 关联对比

本知识库里可以和本文对照的文档是____（如 09-02 的 Job/Stage/Task 拆解 ↔ 本文的 Action 触发 Job；09-03 的宽窄依赖 ↔ 本文的 Shuffle 算子判断；09-03 的 mapPartition 误用 OOM ↔ 本文的 foreachPartition 风险）。

---

## 🔗 关联文档

- 上游基础：09-02 Spark基础架构与执行流程-YARN组件与作业调度；09-03 Spark Core核心原理-RDD血缘容错与OOM
- 下游深入：待补充（09-05 Spark-Shuffle，待建）
- 被追问延伸：09-03 Spark Core核心原理-RDD血缘容错与OOM（宽窄依赖与 OOM 场景）、09-08 Spark参数调优（待建）
