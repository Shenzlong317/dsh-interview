# [必背] 10-01 Kafka核心架构与原理

## 📌 一句话总览

> 本文档覆盖 Kafka 核心架构与原理的 14 个面试题：从"Kafka 是什么、和四大主流 MQ 怎么比"的定位题，到核心架构概念（Broker / Topic / Partition / Replica / Consumer Group）、Controller 选举与脑裂、四类内部 topic、日志目录结构与稀疏索引、指定 offset 如何定位消息、底层存储的 Page Cache 与零拷贝，最后落到分区数选择与增减、ISR/AR 伸缩、HW/LEO/LSO/LW 这些一致性与运维细节。
>
> 原文开头的 `## 目录` 只是 14 道题的题目索引，不算知识点，本篇已按必背 → 熟悉 → 了解跨档重排为 1..14。面试里这章最容易被连续追问，问法集中在"架构里每个角色干什么""内部 topic 有哪几个""offset 怎么这么快找到""ISR 和 HW 到底怎么算"，被追问时往往顺手写到 LogSegment、稀疏索引与 Page Cache。
>
> 考察频率 ★★★★★ ｜ 必背点数 2/14 ｜ 建议时长 26min

---

## 🗺️ 知识地图

```text
Kafka 核心架构与原理
├── 一、定位与选型
│   ├── Kafka 是什么、作用与适用场景（了解）
│   ├── 四大主流 MQ 的优缺点对比（了解）
│   └── 推还是拉：pull 模式与 timeout（了解）
├── 二、架构与一致性
│   ├── Kafka 核心架构及概念理解（必背）← 高频追问
│   ├── Controller 选举、职责与脑裂（了解）
│   ├── ISR / AR 与 ISR 的伸缩（了解）← 高频追问
│   └── HW / LEO / LSO / LW 的区别（了解）← 高频追问
├── 三、存储与读写
│   ├── 四类内部 topic 及各自作用（必背）
│   ├── 日志目录结构与索引文件（熟悉）← 高频追问
│   ├── 指定 offset 如何定位消息（了解）← 高频追问
│   └── 对 Kafka 底层存储的理解（了解）
└── 四、分区与运维
    ├── 创建 topic 时如何选择分区数（熟悉）
    ├── kafka-topics.sh 建删 topic 背后的逻辑（了解）
    └── 分区数能不能增减（了解）
```

---

## 📖 核心内容

### 🔴 必背 1：Kafka 核心架构及概念理解（原文第 3 节）

**【一句话答案】**
Kafka 集群由一个或多个 Broker 组成；消息按 Topic 逻辑归类、按 Partition 物理切分并追加写入，Partition 是最小存储单元；每个 Partition 有多个 Replica，其中有且仅有一个 Leader 负责数据读写、Follower 只从 Leader 复制；Producer 与 Consumer 都只跟 Leader 交互，Consumer 以 Consumer Group 为单位消费、组内一个 Partition 只能被一个 Consumer 消费；消费进度叫 offset，meta 数据存放在 ZooKeeper 上（0.9 版本之前 offset 也存在 ZK），Kafka 3.x 之前没有 ZK 就无法运行 Kafka。

**【展开讲解】**

**Kafka 核心架构图（对应原图，未包含 KRaft，KRaft 是 Kafka 3.x 之后的新特性）**

```
生产者生产消息                                                    消费者消费消息
┌────────────┐           ╔══════════════════════════════════════════════════╗           ┌──────────────────┐
│ Producer A │──────────▶║ Kafka Cluster                                    ║──────────▶│  Consumer Group  │
└────────────┘           ║                                                  ║           │  ┌────────────┐  │
                         ║  ┌────────────────────────────┐                  ║           │  │ Consumer A │  │
                         ║  │          Broker1           │                  ║           │  └────────────┘  │
                         ║  │ ┌──────────────┬──────────┐│                  ║           │  ┌────────────┐  │
                         ║  │ │ Topic A      │ Topic A  ││◀─────────────────────────── │  │ Consumer B │  │
                         ║  │ │ Partition 0  │Partition1││                  ║           │  └────────────┘  │
                         ║  │ │   leader     │ follower ││                  ║           └──────────────────┘
                         ║  │ └──────────────┴──────────┘│                  ║                     ▲
                         ║  └────────────────────────────┘                  ║                     │
                         ║        │ 复制      ▲ 复制                          ║                     │
                         ║        │Replication│ Replication                     ║                     │
                         ║        ▼ A/0      │ A/1                            ║                     │
                         ║  ┌────────────────────────────┐                  ║                     │
                         ║  │          Broker2           │                  ║                     │
                         ║  │ ┌──────────────┬──────────┐│                  ║                     │
                         ║  │ │ Topic A      │ Topic A  ││◀─────── 消费 ────────────────────────┘
                         ║  │ │ Partition 0  │Partition1││                  ║                     ▲
                         ║  │ │   follower   │  leader  ││                  ║                     │
                         ║  │ └──────────────┴──────────┘│                  ║                     │
                         ║  └────────────────────────────┘                  ║                     │
                         ║  ┌────────────────────────────┐                  ║        ┌──────────────────┐
                         ║  │          Broker3           │                  ║───────▶│    Consumer C    │
                         ║  │ ┌──────────────────────────┐│                  ║        └──────────────────┘
                         ║  │ │ Topic B                  ││                  ║
                         ║  │ │ Partition 0              ││                  ║
                         ║  │ └──────────────────────────┘│                  ║
                         ║  └────────────────────────────┘                  ║
                         ╚══════════════════════════════════════════════════╝
┌────────────┐                       │                              │
│ Producer B │───────────────────────┘  （集群管理消息 / 元数据）    │
└────────────┘                       ▼                              ▼
                              ┌─────────────────────────────────────────┐
                              │              ZooKeeper                  │
                              └─────────────────────────────────────────┘
                                 0.9 版本之前 offset 存储在 ZK
                                 0.9 版本之后 offset 存储在 Kafka
```

> ⚠ 重点是对上图的理解，并且上图没有加上 KRaft，因为这个是 Kafka 3.x 之后的新特性

- Kafka 集群包含一个或多个服务器，服务器节点称为 **Broker**，是物理概念；
- **Producer** 就是负责向 Kafka 服务端写入数据的程序；
- **Topic** 是一个逻辑概念，可以看做是一个消息类别的名称，同类消息发送到同一个 Topic 下面，比如订单消息，就只发送到订单 Topic 下面，即 **kafka 是面向 topic 的**；物理上不同的 topic 对应的消息是分开存储的。topic 就好比是数据库的表，尤其是分库分表之后的逻辑表。
- **Partition** 是物理上的概念，每个 topic 包含一个或多个 partition，因此 partition 是最小的存储单元，存储着一个 topic 的部分数据。每个 partition 都是一个单独的 log 文件，每条记录都以 **追加** 的形式写入。当生产者产生数据的时候，根据分配策略，选择分区，然后将消息追加到指定的分区的末尾（队列），而消费者消费的时候又是从头开始消费的，这也是 Kafka 为什么被称为 MQ 的原因所在。
- **Replica** 是 partition 的副本，保障 partition 的高可用。副本集中主要有两个角色：
  - i. **leader**：replica 中的一个角色，producer 和 consumer 只跟 leader 交互。
  - ii. **follower**：replica 中的一个角色，从 leader 中复制数据。

**replica 的分配有三个目标：**

- i. 在 brokers 之间**均分** replicas
- ii. partition 与它的其他 replicas **不在同一个 broker** 上
- iii. 如果 broker 有 rack 信息，则 partition 的 replicas 尽量分配在不同 rack 上面

**总结**：每个 partition 有多个副本，其中有且仅有一个作为 Leader，**Leader 是当前负责数据的读写的 partition**。

```
Consumer Group（逻辑概念）
┌─────────────────────────────────────────────────────────────────────┐
│  Consumer Group G1                      Consumer Group G2           │
│  ┌──────────────┐  ┌──────────────┐     ┌──────────────┐            │
│  │ Consumer A   │  │ Consumer B   │     │ Consumer C   │            │
│  └──────┬───────┘  └──────┬───────┘     └──────┬───────┘            │
│         │                 │                    │                    │
└─────────┼─────────────────┼────────────────────┼────────────────────┘
          ▼                 ▼                    ▼
    ┌───────────┐     ┌───────────┐        ┌───────────┐
    │ Topic X   │     │ Topic X   │        │ Topic X   │
    │Partition 0│     │Partition 1│        │ P0 + P1   │
    └───────────┘     └───────────┘        └───────────┘
    同组内一个 partition 只能被一个 consumer 消费；不同组可重复消费同一 partition
```

- **Consumer** 是从 kafka 集群中消费消息的终端或服务；
- 每个 Consumer 都属于一个 **Consumer Group**，是逻辑上的概念，同一个 topic 里的数据，可以由不同的 consumer group 里的 consumer 进行消费；但是同一个 group 里的不同 consumer 只能消费不同的 partition。consumer 的数量通常不超过 partition 的数量，且二者最好保持整数倍关系，因为 Kafka 在设计时假定了一个 partition 只能被同一个 group 内的一个 consumer 消费。如果 consumer group 中的 consumer 线程数量比 partition 少，那么有的线程将会收到多个消息。由于 kafka 只能保证在一个 partition 上数据是有序的，那么如果一个 consumer 消费一个 topic 的多个分区，那么就会出现数据乱序；

因此理解 consumer group 记住下面这三个特性就好了：

- i. consumer group 下可以有一个或多个 consumer 实例，consumer 实例可以是一个进程，也可以是一个线程
- ii. group.id 是一个字符串，唯一标识一个 consumer group，也就是说每个消费者只要声明 group.id 是一样的，就被认为是一个 consumer group 里的，在实际的生产中，**一定要给 group.id 设置一个业务唯一的名字，防止业务错乱**
- iii. consumer group 下订阅的 topic 下的每个分区只能分配给某个 group 下的一个 consumer（当然该分区还可以被分配给其他 group）

- 消费者在消费的过程中需要记录自己消费了多少数据，即消费位置信息，在 Kafka 中这个位置信息有个专门的术语：**位移（offset）**。offset 表明了某个 Consumer Group 在不同 Topic Partition 上面的消费偏移量（也可以理解为消费进度），它记录了 Consumer 要消费的下一条消息的位移。
- **Kafka 把它的 meta 数据都存储在 ZooKeeper 上**，所以说 ZK 是目前 kafka 的重要的依赖，在 Kafka 3.x 之前，没有 ZK 没法运行 Kafka；在老版本（0.8.1 以前）里面消费端（consumer）也是依赖 ZK 的，在 0.8.1 之后的版本中移除了客户端对 ZK 的依赖，但是 broker 依然依赖于 ZK。

**【面试追问链】**
- 追问1：Topic 和 Partition 谁是逻辑概念、谁是物理概念？（Topic 是逻辑概念，像分库分表后的逻辑表；Partition 是物理概念、最小存储单元，每个 partition 是一个单独的 log 文件、追加写入）
- 追问2：副本分配的三个目标是什么？（brokers 之间均分 replicas；同一 partition 的 replicas 不在同一个 broker；有 rack 信息时尽量分在不同 rack）
- 追问3：consumer 数量为什么建议不超过分区数？（一个 partition 只能被同组一个 consumer 消费，多出的 consumer 会空转；一个 consumer 消费多个分区又会破坏分区级有序性）

**【易错点】**
- 把 Topic 和 Partition 的逻辑/物理属性说反，或漏掉"有且仅有一个 Leader 负责读写"。
- 忘记 offset 存哪随版本变化：0.9 版本之前 offset 存储在 ZK，0.9 版本之后 offset 存储在 Kafka；老版本 0.8.1 之前 consumer 也依赖 ZK，0.8.1 之后移除了客户端对 ZK 的依赖，但 broker 依然依赖 ZK。

---

### 🔴 必背 2：Kafka 有哪些内部 topic，特征与作用分别是什么？（原文第 6 节）

**【一句话答案】**
截止到 Kafka 最新的 4.3 版本，内部 topic 主要有四类：`__consumer_offsets` 保存消费位点与 Group 元数据，`__transaction_state` 保存事务状态，`__cluster_metadata` 是 KRaft 模式下 Raft 的 metadata log，`__share_group_state` 保存 Share Group 的消费/交付/确认/重试状态。

**【展开讲解】**

**1、`__consumer_offsets`**：这是最常见的 Kafka 内部 Topic。它的核心作用是：**保存消费者组的消费进度和 Group 元数据**。例如某个消费者组 groupA 消费 topicA-0 到了 offset 1000，那么这个提交位点就会写入 `__consumer_offsets`。Kafka 的 Group Coordinator 会使用这个内部 Topic 跟踪 Consumer Group 的元数据。`__consumer_offsets` 不是简单地只存 offset，它里面大致有两类数据：

```
OffsetCommit 记录：
(groupId, topic, partition) -> committedOffset

GroupMetadata 记录：
groupId -> members、protocol、generation、assignment 等
```

所以它既负责 "我消费到哪了"，也负责 "这个消费组当前有哪些成员、分区怎么分配"。

**2、`__transaction_state`**：这是 Kafka 支持事务和 Exactly-Once 语义时使用的内部 Topic。**它的核心作用是：保存事务状态**。当 Producer 开启事务，例如使用 transactionalId，Kafka 会通过 Transaction Coordinator 管理事务生命周期，并把事务状态写入 `__transaction_state`。Kafka 事务机制依赖该内部 Topic 管理活跃事务生命周期。它里面主要保存：

```
transactional.id -> producerId
transactional.id -> producerEpoch
transactional.id -> transaction timeout
transactional.id -> transaction status
transactional.id -> involved topic partitions
```

事务状态大概会经历：

```
Empty
 -> Ongoing
 -> PrepareCommit / PrepareAbort
 -> CompleteCommit / CompleteAbort
```

**3、`__cluster_metadata`**：这是 KRaft 模式下非常关键的内部 Topic。在 KRaft 模式中，Kafka 使用 Raft 协议管理元数据，核心元数据日志就是 `__cluster_metadata`。它存储 broker、topic、partition、副本、ISR、leader、配置、ACL 等集群状态。它和普通 Topic 不太一样，虽然名字像 Topic，但它**本质上是 Kafka KRaft 的 metadata log**。里面会记录类似这些事件：

```
创建 Topic
删除 Topic
Broker 注册/下线
Partition Leader 变化
ISR 变化
配置变更
ACL 变更
副本迁移
```

**4、`__share_group_state`**：这是 Kafka 新的 Share Group / Queue for Kafka 机制相关的内部 Topic。Share Group 是 Kafka 4.x 引入的一个重要方向，目的是让 Kafka 支持更接近传统队列的消费模型：同一个分区中的消息可以被同一个 Share Group 里的多个消费者并发处理，而不再严格受限于 "一个分区同一时刻只能分配给一个消费者"。核心作用是：保存 Share Group 的消费状态、消息交付状态、确认状态、重试状态等。

```
┌───────────────────────────────────────────────────────────────────────────────┐
│  Kafka 内部 Topic 一览（截至 4.3）                                             │
├───────────────────────────┬───────────────────────────────────────────────────┤
│ __consumer_offsets        │ 消费位点 + Group 元数据（Coordinator 使用）         │
│ __transaction_state       │ 事务状态（Transactional Producer / EOS 使用）       │
│ __cluster_metadata        │ KRaft 的 metadata log（Raft 存储集群元数据）        │
│ __share_group_state       │ Share Group 消费/交付/确认/重试状态（4.x 队列语义） │
└───────────────────────────┴───────────────────────────────────────────────────┘
```

**【面试追问链】**
- 追问1：`__consumer_offsets` 只存 offset 吗？（不止，还有 GroupMetadata：groupId 对应的 members、protocol、generation、assignment，由 Group Coordinator 使用）
- 追问2：`__cluster_metadata` 和普通 topic 什么区别？（名字像 Topic，本质是 KRaft 的 metadata log，Raft 存 broker/topic/partition/副本/ISR/leader/配置/ACL 等集群状态）
- 追问3：为什么 4.x 要新增 `__share_group_state`？（Share Group 让同一分区的消息可被同组多个消费者并发处理，需要额外保存交付状态、确认状态、重试状态）

**【易错点】**
- 版本口径记错：原文是"截止到 Kafka 最新的 4.3 版本"共四类，`__share_group_state` 是 4.x 才有的，别漏。
- 把 `__cluster_metadata` 当普通业务 topic 说成"存消息"——它是 KRaft 的元数据日志。

---

### 🟡 熟悉 3：简述 Kafka 的日志目录结构（原文第 7 节）

**【一句话答案】**
一个 Topic 分为多个 Partition，一个分区对应一个 Log（物理上只是一个文件夹）；Log 又被切成多个 LogSegment，每个 LogSegment 对应磁盘上一个 `.log` 日志文件和两个索引文件 `.index`、`.timeindex`，以及可能的其他文件（如 `.txnindex` 事务索引文件）。

**【展开讲解】**

**重点是对下面这张图的理解：**

```
   Topic 0            Topic 1                   Kafka 集群
┌────────────┐      ┌────────────┐     ┌──────────┬──────────┬──────────┬──────────┐
│Partition 0 │      │Partition 0 │     │ broker 0 │ broker 1 │ broker 2 │ broker 3 │
│Partition 1 │      │Partition 1 │ ───▶│ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │
│Partition 2 │      │Partition 2 │ 分布 │ │P0-R0 │ │ │P0-R1 │ │ │P0-R2 │ │ │P1-R2 │ │
│    ...     │      │    ...     │ 策略 │ └──────┘ │ └──────┘ │ └──────┘ │ └──────┘ │
│Partition 5 │      │Partition 5 │     │ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │
└────────────┘      └─────┬──────┘     │ │P2-R2 │ │ │P1-R0 │ │ │P1-R1 │ │ │P2-R1 │ │
                          │            │ └──────┘ │ └──────┘ │ └──────┘ │ └──────┘ │
        ┌────────┬────────┴──────┐     │ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │ ┌──────┐ │
        ▼        ▼               ▼     │ │P3-R1 │ │ │P3-R2 │ │ │P2-R0 │ │ │P3-R0 │ │
  ┌───────────┐┌───────────┐┌────────┐ │ └──────┘ │ └──────┘ │ └──────┘ │ └──────┘ │
  │ Replica 0 ││ Replica 1 ││Replica2│ │    ⋮     │    ⋮     │    ⋮     │    ⋮     │
  │  leader   ││  follower ││follower│ └──────────┴──────────┴──────────┴──────────┘
  └─────┬─────┘└───────────┘└────────┘      Px-Ry = Partition x 的 Replica y
        │
        ▼
  ┌──────────┬──────────┬──────────┐
  │ segment  │ segment  │ segment  │   ← Log（一个分区 = 一个 Log 文件夹）
  └────┬─────┴──────────┴──────────┘
       │            ┌──────┐ ┌──────┐
       └────────────┤ log  │ │index │ │timeindex│   ← LogSegment
                    └──────┘ └──────┘ └─────────┘
```

Kafka 中的消息是以 topic 为基本单位进行归类的，各个 topic 在逻辑上相互独立。每个 topic 又可以分为一个或多个分区。不考虑多副本的情况，一个分区对应一个日志（Log）。为了防止 Log 过大，Kafka 又引入了日志分段（**LogSegment**）的概念，将 Log 切分为多个 LogSegment，相当于一个巨型文件被平均分配为多个相对较小的文件。

Log 和 LogSegment 也不是纯粹物理意义上的概念，**Log 在物理上只以文件夹的形式存储**，而每个 LogSegment 对应于磁盘上的**一个日志文件和两个索引文件**，以及可能的其他文件（比如以 ".txnindex" 为后缀的事务索引文件）

**7.1 Kafka 日志中有哪些索引文件？**

每个日志 Segment 文件对应了两个索引文件，主要用来提高查找消息的效率。

1. **偏移量索引（index）** 文件用来建立消息偏移量（offset）到物理地址之间的映射关系，方便快速定位消息所在的物理文件位置
2. **时间戳索引文件（timeindex）** 则根据指定的时间戳（timestamp）来查找对应的偏移量信息。**index 文件和 timeindex 文件是一一对应的**

```bash
[whujian8888@ds-bigdata-002 test-logs-0]$ ls -alh
total 24K
drwxr-xr-x   2 kafka kafka  4.0K Feb 25 18:52 .
drwxr-xr-x 132 kafka kafka   12K Feb 25 19:27 ..
-rw-r--r--   1 kafka kafka   10M Feb 25 18:52 00000000000000000000.index
-rw-r--r--   1 kafka kafka   85  Feb 25 18:52 00000000000000000000.log
-rw-r--r--   1 kafka kafka   10M Feb 25 18:52 00000000000000000000.timeindex
-rw-r--r--   1 kafka kafka   8   Feb 25 18:52 leader-epoch-checkpoint

 一个 Segment（同名 baseOffset = 0）：
 ┌──────────────────────────────┐
 │ 00000000000000000000.log      │  消息本体（追加写）
 │ 00000000000000000000.index    │  偏移量 → 物理位置（稀疏）
 │ 00000000000000000000.timeindex│  时间戳 → 偏移量（稀疏）
 │ leader-epoch-checkpoint       │  Leader epoch → startOffset
 └──────────────────────────────┘
```

**7.2 Kafka 日志的清理策略？**

Kafka 中默认的日志保存时间为 **7 天**，可以通过调整如下参数修改保存时间

```
log.retention.hours：最低优先级小时，默认 7 天。
log.retention.minutes：最高优先级分钟
log.retention.ms：最高优先级毫秒
log.retention.check.interval.ms：负责设置检查周期，默认 5 分钟。
```

那么日志一旦超过了设置的时间，Kafka 提供的日志清理策略有 **delete** 和 **compact** 两种：

**1、delete 日志删除**：将过期数据删除，对应的参数是 `log.cleanup.policy=delete`

1. 基于时间：默认打开，以 segment 中所有记录中的最大时间戳作为该文件时间戳
2. 基于大小：默认关闭，超过设置的所有日志总大小，删除最早的 segment。`log.retention.bytes` 默认等于 -1，表示无穷大。

**2、Compact 日志压缩**：对于相同的 key 的不同 value 值，只保留最后一个版本，对应的参数是 `log.cleanup.policy=compact`。压缩后的 offset 可能是不连续的，因此这种策略只适合特殊场景，比如消息的 key 是用户 ID，value 是用户的资料，通过这种压缩策略，整个消息集就保存了所有用户最新的资料。

```
delete（按时间/大小删除整段）
 segment-1        segment-2        segment-3        segment-4
 [已过期 ✘]       [已过期 ✘]       [保留 ✔]         [保留 ✔]
 ───────────────────────────────────────────────────▶ 时间

compact（按 key 保留最新版本，offset 可能不连续）
 原始:  k1:old  k2:a  k1:new  k3:x  k2:b
 压缩后:            k1:new        k3:x  k2:b
        （只保留每个 key 的最后一次写入）
```

**【面试追问链】**
- 追问1：Log 和 LogSegment 是纯物理概念吗？（Log 在物理上只以文件夹形式存储；每个 LogSegment 对应磁盘上一个日志文件 + 两个索引文件，外加可能的 `.txnindex`）
- 追问2：index 和 timeindex 什么关系？（一一对应；index 建 offset 到物理地址的映射，timeindex 按时间戳查偏移量）
- 追问3：delete 和 compact 的区别？（delete 按时间/大小整段删除过期 segment，对应 `log.cleanup.policy=delete`，基于时间默认打开、基于大小默认关闭且 `log.retention.bytes` 默认 -1；compact 按 key 只留最后版本，offset 可能不连续）

---

### 🟡 熟悉 4：创建 topic 时如何选择合适的分区数？（原文第 12 节）

**【一句话答案】**
先用 `kafka-producer-perf-test.sh` 与 `kafka-consumer-perf-test.sh` 在同款硬件上压测出吞吐量阈值区间再定：分区太少并发不足，超过阈值后吞吐量不升反降，分区太多还会放大 broker 宕机时的 leader 切换时间、拖慢启停与日志清理。

**【展开讲解】**

在 Kafka 中，性能与分区数有着必然的关系，在设定分区数时一般也需要考虑性能的因素。对不同的硬件而言，其对应的性能也会不太一样。可以使用 Kafka 本身提供的用于生产者性能测试的 `kafka-producer-perf-test.sh` 和用于消费者性能测试的 `kafka-consumer-perf-test.sh` 来进行测试。

增加合适的分区数可以在一定程度上提升整体吞吐量，但超过对应的阈值之后吞吐量不升反降。如果应用对吞吐量有一定程度上的要求，则建议在投入生产环境之前对同款硬件资源做一个完备的吞吐量相关的测试，以找到合适的分区数阈值区间。

分区数的多少还会影响系统的可用性。如果分区数非常多，如果集群中的某个 broker 节点宕机，那么就会有大量的分区需要同时进行 leader 角色切换，这个切换的过程会耗费一笔可观的时间，并且在这个时间窗口内这些分区也会变得不可用。

分区数越多也会让 Kafka 的正常启动和关闭的耗时变得越长，与此同时，主题的分区数越多不仅会增加日志清理的耗时，而且在被删除时也会耗费更多的时间。

```
 吞吐量
   ▲
   │            ╭─────╮  ← 阈值附近达到最佳
   │        ╭───╯     ╰──╮
   │    ╭───╯            ╰──╮
   │╭───╯                   ╰──╮
   ││                          ╰──── 超过阈值后吞吐量不升反降
   └┴──────────────────────────────▶ 分区数
     │ 太少：并发不足     │ 适中：最佳阈值区间 │ 太多：leader 切换/清理/启停变慢
```

**【面试追问链】**
- 追问1：分区数越多吞吐量越高吗？（不是，超过阈值后不升反降，投产前要用同款硬件压测找阈值区间）
- 追问2：分区数太多的副作用有哪些？（broker 宕机时大量分区同时切换 leader 且窗口内不可用；正常启停耗时变长；日志清理与被删除耗时变多）
- 追问3：用什么工具压测？（`kafka-producer-perf-test.sh` 测生产性能、`kafka-consumer-perf-test.sh` 测消费性能）

---

### ⚪ 了解 5：简单介绍一下 Kafka，它的作用与适用场景？（原文第 1 节）

**【核心结论】**
Kafka 是一种分布式、高吞吐量的发布订阅消息系统，以文件方式持久化消息流，主要应用于大数据实时处理领域；它的三大作用是发布订阅消息流、以容错方式记录消息流、在消息发布时进行处理，三大使用场景是消息系统、存储系统与流式处理平台，优势为高吞吐低延迟（每秒几十万条、延迟最低几毫秒）、可扩展（支持热扩展）、持久性可靠性（副本数为 n 时允许 n-1 个节点故障）、高并发（支持数千客户端同时读写）。

---

### ⚪ 了解 6：四大主流 MQ 各自的优缺点？（原文第 2 节）

**【核心结论】**
四者均为开源且成熟度较高，但取向不同：RabbitMQ 用 Erlang、多协议支持（AMQP/XMPP/SMTP/STOMP）、单机吞吐万级、HA 为 master/slave 且 slave 仅作备份、可保证数据不丢；ActiveMQ 用 Java、单机吞吐最差（万级）、HA 基于 ZooKeeper + LevelDB 的 Master-Slave、支持事务；RocketMQ 用 Java、单机吞吐最高（十万级），支持多 Master、多 Master 多 Slave、异步复制与同步双写等多种部署；Kafka 用 Scala&Java、自有协议、单机吞吐十万级、Pull 模式、靠 replica 机制容错容灾、磁盘文件可做到无限消息堆积、不支持事务但可通过 Low Level API 保证仅消费一次。

---

### ⚪ 了解 7：谈谈 Kafka 里的 Controller：选举、职责与脑裂？（原文第 4 节）

**【核心结论】**
Kafka 各 broker 间不存在主从、主备关系，但会在 broker 之间选出一个 Controller（整个集群只有一个）来做 broker 上下线管理、副本 Leader 选举与分区重分配，所有与 ZooKeeper 相交互的工作都由 Controller 完成；选举很简单——每个 broker 启动时与 ZK 交互，第一个成功创建 `/controller` 目录的节点即被选为 Controller，其余只能做普通 broker；会话失效（网络波动、长时间 GC）恢复后旧 Controller 仍自认为 Controller 会引发脑裂，Kafka 用单调递增的 epoch number 解决：每次 Controller 选举都加 1 并由 ZK 回调通知其他 broker，命令中 epoch 小于当前值的会被 broker 忽略。3.x 起的 KRaft 模式用三个 KRaft controller 节点替代三个 ZooKeeper 节点，controller 与 broker 进程分离、controller 由配置文件规定而非动态选举、broker 从 controller Leader 拉取元数据更新，配置项 `process.roles` 可取 broker / controller / broker,controller，未设置则假定运行在 ZooKeeper 模式。

---

### ⚪ 了解 8：用 kafka-topics.sh 创建（删除）topic 之后，Kafka 背后会执行什么逻辑？（原文第 5 节）

**【核心结论】**
执行 `kafka-topics.sh --create` 之后，Controller 处理创建请求并计算"分区→副本"的分配方案，在 ZooKeeper 的 `/brokers/topics/` 目录下创建同名实节点记录该主题的分区副本分配方案（示例 `{"version":1,"partitions":{"2":[1,2],"1":[0,1],"3":[2,1],"0":[2,0]}}`），随后各 broker 在 `log.dirs` 参数所配置的目录（默认情况下为 `/tmp/kafka-logs`）下创建对应的分区目录，例如 `/tmp/kafka-logs/topic-create-0/ … topic-create-3/`。

---

### ⚪ 了解 9：如果我指定了一个 offset，Kafka 怎么查找到对应的消息？（原文第 8 节）

**【核心结论】**
offset 是 Partition 级别递增的逻辑位移，必须和 topic + partition 一起才有意义，所以本质上是"指定 Topic 的指定 Partition 内定位"，不是全局查找：先按 `baseOffset <= 目标 offset 的最大 Segment` 定位到对应 LogSegment，再通过 `.index` 稀疏索引找到接近该 offset 的物理位置，最后到 `.log` 文件中顺序扫描找到目标消息并返回。`.index` 之所以是稀疏索引（相对 offset 每若干条才建一项），是为了让索引文件更小、能更多利用 Page Cache，因此整体是"二分查找 Segment + 二分查找稀疏索引 + 少量顺序扫描 log"；若 offset 对应的数据已被日志保留策略清理（earliest offset 前移），会出现 **offset out of range**，按时间戳查则用 `offsetsForTimes()` 走 `.timeindex` 找到 offset 再 seek 消费。

---

### ⚪ 了解 10：聊一聊你对 Kafka 底层存储的理解（原文第 9 节）

**【核心结论】**
Kafka 底层是基于磁盘顺序追加的日志系统，写入时顺序追加到 Partition 当前活跃的 LogSegment，读取靠操作系统 Page Cache（写入先成脏页再异步刷盘，读命中内存就直接返回），并用 Linux 的 `sendfile()` 零拷贝把数据从 Page Cache 直接发送到 Socket（普通传输需 4 次拷贝、4 次上下文切换，零拷贝只需 2 次拷贝、不经用户态），定位消息再靠稀疏 `.index` 取物理位置后顺序扫描少量消息。不把大量消息缓存在 JVM 堆内而交给 Page Cache 的原因有四点：避免 Java 对象头、引用、对齐填充带来的额外内存开销；减少 JVM GC 压力、让延迟更可控；Page Cache 由操作系统统一管理，Kafka 进程重启后只要机器没重启缓存仍可能有效；文件与缓存一致性由操作系统负责，实现更简单稳定。

---

### ⚪ 了解 11：Kafka 读取消息是推还是拉的模式？有什么好处？（原文第 10 节）

**【核心结论】**
Kafka 消费端采用 **pull（拉）** 模式从 broker 读取数据：push（推）模式下消息发送速率由 broker 决定，无法适应消费速率不同的消费者，容易让 consumer 来不及处理，典型表现是拒绝服务与网络拥塞；pull 模式让 consumer 按自己的消费能力以适当速率消费，不足之处是无数据时可能陷入一直返回空数据的循环，Kafka 用 `poll(timeout)` 的 timeout 参数解决——没有数据时 consumer 等待一段时间再返回。

---

### ⚪ 了解 12：topic 的分区数可不可以增加？可不可以减少？（原文第 11 节）

**【核心结论】**
分区数**可以增加**，用 kafka-topics 脚本结合 `--alter` 参数：`bin/kafka-topics.sh --bootstrap-server broker_host:port --alter --topic <topic_name> --partitions <新分区数>`，但增加分区数会触发订阅该主题的所有 Group 开启 **Rebalance**，而 Rebalance 期间所有 Consumer 实例停止消费、设计上是所有实例全部重新分配所有分区、且过程很慢。分区数**不支持减少**，因为被删除分区中的消息不好处理：直接存到现有分区尾部会让时间戳不再递增，影响 Spark、Flink 这类依赖事件时间的组件；分散插入现有分区则在消息量大时内部数据复制占用大量资源、复制期间可用性无保障，同时还要面对顺序性、事务性与分区和副本状态机切换等问题。

---

### ⚪ 了解 13：Kafka 中的 ISR、AR 代表什么？ISR 的伸缩指什么？（原文第 13 节）

**【核心结论】**
分区中的所有副本统称为 **AR**（Assigned Replicas），与 leader 副本保持一定程度同步的副本（包括 leader 在内）组成 **ISR**（In-Sync Replicas），同步延迟过多的副本被放入 **OSR**（Out Sync Replicas），因此 **AR = ISR + OSR**；ISR 的伸缩指 leader 负责维护跟踪 ISR 中所有 follower 的滞后状态，follower 落后太多或失效就把它从 ISR 剔除、追上后再从 OSR 移回 ISR，默认只有 ISR 集合中的副本才有资格在 leader 故障时被选举为新 leader。两个核心参数：`replica.lag.time.max.ms`（follower 副本能落后 leader 副本的最长时间间隔，当前默认值 10 秒）与 `unclean.leader.election.enable`（是否允许 Unclean 领导者选举，开启可能造成数据丢失，但能让分区 Leader 一直存在、不至停止对外服务，提升高可用性）。

---

### ⚪ 了解 14：Kafka 中的 HW、LEO、LSO、LW 分别代表什么？（原文第 14 节）

**【核心结论】**
**HW**（High Watermark，高水位）标识一个特定的消息消费偏移量 offset，消费者只能拉取到这个 offset **之前**的消息；**LEO**（Log End Offset）标识当前日志文件中下一条待写入消息的 offset（等于分区最后一条消息 offset 加 1），ISR 集合中的每个副本都会维护自身的 LEO，而 ISR 中最小的 LEO 即为分区的 HW。**LSO**（LogStartOffset，日志起始偏移量）一般情况下等于第一个日志分段的 baseOffset 但不绝对，可通过 DeleteRecordsRequest（如 KafkaAdminClient 的 `deleteRecords()`、`kafka-delete-records.sh`）、日志清理和截断等操作修改；**LW**（Low Watermark，低水位）代表 AR 集合中最小的 logStartOffset 值，副本的拉取请求（FetchRequest，可能触发新建日志分段而旧的被清理，进而导致 logStartOffset 增加）和删除消息请求（DeleteRecordRequest）都可能促使 LW 增长。

---

## ✅ 自测清单

> 进度：0/14（✅ 0 / 🟨 0 / ⬜ 14）｜ 最近复习：— ｜ 待攻克：0

下表按必背 → 熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | Kafka 核心架构及概念理解（Broker / Topic / Partition / Replica / Consumer Group） | 必背 | ⬜ | — | 未复习 |
| 2 | Kafka 有哪些内部 topic，特征与作用分别是什么？ | 必背 | ⬜ | — | 未复习 |
| 3 | 简述 Kafka 的日志目录结构与索引文件？ | 熟悉 | ⬜ | — | 未复习 |
| 4 | 创建 topic 时如何选择合适的分区数？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | 简单介绍一下 Kafka，它的作用与适用场景？ | 了解 | ⬜ | — | 未复习 |
| 6 | 四大主流 MQ（Kafka、ActiveMQ、RabbitMQ、RocketMQ）各自的优缺点？ | 了解 | ⬜ | — | 未复习 |
| 7 | 谈谈 Kafka 里的 Controller：选举？职责？还有脑裂？ | 了解 | ⬜ | — | 未复习 |
| 8 | 用 kafka-topics.sh 创建（删除）topic 之后，Kafka 背后执行什么逻辑？ | 了解 | ⬜ | — | 未复习 |
| 9 | 指定了一个 offset，Kafka 怎么查找到对应的消息？ | 了解 | ⬜ | — | 未复习 |
| 10 | 聊一聊你对 Kafka 底层存储的理解？ | 了解 | ⬜ | — | 未复习 |
| 11 | Kafka 读取消息是推还是拉的模式？有什么好处？ | 了解 | ⬜ | — | 未复习 |
| 12 | topic 的分区数可不可以增加？可不可以减少？ | 了解 | ⬜ | — | 未复习 |
| 13 | Kafka 中的 ISR、AR 代表什么？ISR 的伸缩又指什么？ | 了解 | ⬜ | — | 未复习 |
| 14 | Kafka 中的 HW、LEO、LSO、LW 分别代表什么？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · `__consumer_offsets` 与 group.id 的真实用法

我们集群里 group.id 的命名规则是 ____，`__consumer_offsets` 的分区数是 ____、副本数是 ____。那次消费进度对不上的现象是 ____，最后定位到 ____，处理动作是 ____。

#### 2026-12-13 · `log.dirs` 与日志目录的真实布局

我们 broker 的 `log.dirs` 配的是 ____，进到一个分区目录里实际能看到的文件有 ____、____、____；`log.retention.hours` 我们设的是 ____，`log.cleanup.policy` 用的是 ____。

#### 2026-12-13 · 遇到过的 offset 问题

那次的现象是 ____（报 offset out of range / 重复消费 / 消费卡住），当时的 earliest offset 是 ____、提交位点是 ____，排查路径是看 ____ → ____，根因是 ____，处理动作是 ____。

**面试回顾**

被问到 Kafka 核心架构那题时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Kafka 和 ____（RocketMQ / RabbitMQ / Flume）放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：（待建）10-00 Kafka 消息队列学习地图与术语表
- **下游深入**：（待建）10-02 Kafka 高可用与副本同步
- **下游深入**：（待建）10-03 Kafka 性能调优
- **被追问延伸**：（待建）10-04 Kafka 事务与 Exactly-Once 语义
- **被追问延伸**：（待建）10-05 Kafka Controller 与 KRaft 模式
