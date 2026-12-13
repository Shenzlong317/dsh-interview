# [必背] 10-03 Kafka Consumer消费者核心机制

## 📌 一句话总览

> 本文档覆盖 Kafka Consumer 消费者核心机制的 8 个面试题：从「消费者组机制」这一核心原理题出发，讲 Partition 分配策略与四种 Assignor、消费者重分配（Rebalance）与 Coordinator、offset 的自动/手动提交方式、`auto.offset.reset` 三个取值的位点语义，再到 Consumer 的非线程安全性、旧版 Scala 消费者客户端的缺陷，以及线上很常见的数据积压排查。
>
> 原文开头的 `## 目录` 只是 8 道题的题目索引，不算知识点，本篇已按必背 → 熟悉 → 了解跨档重排为 1..8。面试里的问法集中在"消费者组怎么分摊分区""分区分配策略怎么选""Rebalance 是怎么被通知到的""没有提交 offset 时从哪开始消费"。
>
> 考察频率 ★★★★☆ ｜ 必背点数 2/8 ｜ 建议时长 22min

---

## 🗺️ 知识地图

```text
Kafka Consumer 消费者核心机制
├── 一、消费者组与分配
│   ├── Consumer Group 消费者组机制（必背）← 高频追问
│   └── Partition 分配策略与四种 Assignor（了解）← 高频追问
├── 二、重分配与位点
│   ├── Consumer Rebalance 机制与通知（熟悉）← 高频追问
│   ├── offset 的提交方式（了解）
│   └── auto.offset.reset 参数（必背）← 高频追问
├── 三、客户端演进与安全
│   ├── Consumer 的安全性问题（熟悉）
│   └── 旧版 scala 消费者客户端的缺陷（了解）
└── 四、线上问题
    └── 数据积压问题（熟悉）← 高频追问
```

---

## 📖 核心内容

### 🔴 必背 1：聊聊你对 Kafka 中消费者组机制的理解（原文第 1 节）

**【一句话答案】**
Consumer Group 是 Kafka 提供的可扩展且具有容错性的消费者机制：组内的多个 Consumer 分摊订阅 Topic 的分区，Topic 的每个 Partition 只能分配给组内的某个 Consumer（一个消费者可以消费一个或多个分区），而 Group 之间彼此独立、互不干涉，能订阅相同的一组 topic 各自全量消费；每个 Consumer 必然属于某一个 Consumer Group，每个组拥有一个公共且唯一的 Group ID。

**【展开讲解】**

传统点对点模型（又称点对点/队列模型）的缺陷在于消息一旦被消费就会从队列中被删除，而且只能被下游的一个 Consumer 消费；严格来说这不算缺陷，只是它的特性，但这种模型的**伸缩性（scalability）很差**，因为下游的多个 Consumer 都要"抢"这个共享消息队列的消息。发布/订阅模型允许消息被多个 Consumer 消费，问题同样是伸缩性不高，因为每个消息订阅者都必须订阅 topic 的所有分区、各自为政、互不干扰，这种全量订阅的方式既不灵活，也会影响消息的真实投递效果。

```
 点对点模型（Queue）                             发布/订阅模型（Pub/Sub）
┌──────────────────────┐                     ┌──────────────────────────────────┐
│  Producer            │                     │  Topic                           │
│     │                │                     │  ┌────────┬────────┬────────┐    │
│     ▼                │                     │  │ P0     │ P1     │ P2     │    │
│  ┌──────────┐        │                     │  └───┬────┴───┬────┴───┬────┘    │
│  │  Queue   │        │                     │      │        │        │         │
│  └────┬─────┘        │                     │      ▼        ▼        ▼         │
│       ├──▶ Consumer1 │ 消息抢占，伸缩性差   │  SubscriberA （必须订阅全部分区）   │
│       └──▶ Consumer2 │                     │  SubscriberB （也要全量订阅）      │
└──────────────────────┘                     └──────────────────────────────────┘

 Consumer Group：同一个 Group 内分摊分区，Group 之间互不干涉
┌──────────────────────────────────────────────────────────────────────────────┐
│  Topic: T1（P0, P1, P2, P3）                                                 │
│      │                                                                       │
│      ├──▶ Group A ── C1 收 P0,P1     C2 收 P2,P3   （组内分摊，水平扩展）      │
│      └──▶ Group B ── C3 收 P0~P3                   （组间独立，均可全量消费）  │
└──────────────────────────────────────────────────────────────────────────────┘
```

Kafka 是一款高吞吐量、低延迟、高并发、高可扩展性的消息队列产品，如果某个 Topic 拥有数百到数千万的数据量，仅依靠单个 Consumer 进程消费，消费速度可想而知，所以需要一个扩展性较好的机制来保障消费进度，这个时候 **Consumer Group 应运而生**。

Kafka Consumer Group 特点如下（面试经常考到）：

1. 每个 Consumer Group 有一个或者多个 Consumer，而**每个 Consumer 必然是属于某一个 Consumer Group**
2. 每个 Consumer Group 拥有一个公共且唯一的 **Group ID**
3. Consumer Group 在消费 Topic 的时候，Topic 的每个 Partition 只能分配给组内的某个 Consumer，即 **topic 的某个分区只能被某个消费者组内的一个消费者消费，但是一个消费者组内的一个消费者可以消费一个或者多个分区。**

**【面试追问链】**
- 追问1：消费组比点对点、发布订阅两种模型好在哪？（点对点是下游多个 Consumer 抢同一个共享队列、伸缩性差；发布订阅要求每个订阅者订阅 topic 的所有分区、各自为政；消费组改成组内分摊分区、组间独立互不干涉，水平扩展且不影响投递）
- 追问2：一个分区能被同组的多个 Consumer 消费吗？（不能，Topic 的每个 Partition 只能分配给组内的某个 Consumer；一个 Consumer 可以拿多个分区）
- 追问3：Group ID 的作用是什么？（唯一标识一个消费者组，同一个组共用一个 Group ID；组与组之间订阅相同 topic 也互不干涉）

**【易错点】**
- 把"一个分区只能被一个消费者消费"说成绝对结论，漏掉"同一个消费组内"这个限定——不同 Group 可以各自全量消费同一分区。
- 把点对点/发布订阅模型的局限说成"技术缺陷"——原文口径是它们的特性导致**伸缩性差**，不是 bug。
- 漏掉"每个 Consumer 必然属于某一个 Consumer Group"，把消费组说成可选。

---

### 🔴 必背 2：auto.offset.reset 参数的理解（原文第 5 节）

**【一句话答案】**
`auto.offset.reset` 决定的是"没有已提交 offset 时从哪开始消费"：`earliest` 无提交 offset 时从头开始消费；`latest`（默认值）无提交 offset 时只消费新产生的该分区数据，旧数据直接读不到；`none` 只要有一个分区不存在已提交 offset 就抛出异常。已经提交过 offset 时，`none`、`latest`、`earliest` 没有区别，都从最近一次提交的 offset 继续。

**【展开讲解】**

可以通过参数 **auto.offset.reset** 指定 Offset 消费，主要有以下几个取值：

- **earliest**：当各分区下有已提交的 offset 时，从**最近一次提交的 offset** 开始消费；**无提交的 offset 时，从头开始消费**
- **latest**：当各分区下有已提交的 offset 时，从**最近一次提交的 offset** 开始消费；**无提交的 offset 时，消费新产生的该分区下的数据**，默认值
- **none**：当各分区都存在已提交的 offset 时，从最近一次提交的 offset 后开始消费；只要有一个分区不存在已提交的 offset，则抛出异常

对于已经提交 offset，**none、latest 和 earliest 没有区别**，但是在没有提交 offset 情况下，**latest 直接会导致无法读取旧数据**。因此只要不更改 group.id，每次重新消费 Kafka，都是**从上次消费结束的地方继续开始**，不论 `auto.offset.reset` 属性设置的是什么。

```
                      auto.offset.reset 行为分支
                         （是否有已提交 offset？）
                    ┌────────────────────┴────────────────────┐
                 有已提交 offset                         无已提交 offset
                    │                                         │
          从最近一次提交的 offset 开始             ┌───────────┼───────────┐
          （earliest / latest / none 三者一致）  earliest      latest      none
                                                 从头开始     只消费新数据   抛异常
                                                 （消费旧数据） （旧数据读不到）
```

**【面试追问链】**
- 追问1：earliest 和 latest 到底差在哪？（只差在"没有已提交 offset"的分支：earliest 从头消费旧数据，latest 只消费新产生的数据、旧数据读不到；有已提交 offset 时三者一致）
- 追问2：为什么换个 group.id 后"历史数据读不到了"？（新消费组没有已提交 offset，默认 latest 只消费新数据；要读存量数据得配 earliest）
- 追问3：none 有什么使用价值？（不允许静默丢数据或静默从头消费，只要有一个分区无已提交 offset 就直接抛异常，把配置问题暴露出来）

**【易错点】**
- 说成"每次启动都由 auto.offset.reset 决定起始位点"——只要不改 group.id，每次都是从上次消费结束的地方继续开始。
- 记错默认值：默认是 latest，而 latest 会导致旧数据读不到。
- 把 none 说成"从头开始"——它是抛异常，不是回退到某个位置。

---

### 🟡 熟悉 3：消费者重分配机制的理解（原文第 3 节）

**【一句话答案】**
Consumer Group 中 Consumer 列表的变化必定引起 Partition 重新分配，这个过程叫 **Consumer Rebalance**，需要借助 Broker 端的 **GroupCoordinator** 与 Consumer 端的 **ConsumerCoordinator** 配合完成：Consumer 启动后按 group.id 向任意 Broker 发 **findCoordinator** 请求拿到负责本组的 Coordinator，之后靠心跳线程（`heartbeat.interval.ms` 默认 3s）与 Coordinator 通信，Coordinator 决定开启 Rebalance 时把 "**REBALANCE_IN_PROGRESS**" 放进心跳响应里通知 Consumer。

**【展开讲解】**

Consumer Group 中 Consumer 列表的变化都必定会引起 Partition 的重新分配，将这个分配过程叫做 **Consumer Rebalance**，但是这个分配过程需要借助 **Broker 端的 Coordinator 协调者组件**，在 Coordinator 的帮助下完成整个消费者组的分区重分配，也是通过监听 ZooKeeper 的 **/admin/reassign_partitions** 节点触发的。

首先是**消费者端引入消费者协调器（ConsumerCoordinator）**，ConsumerCoordinator 是 KafkaConsumer 的一个私有的成员变量，因此 ConsumerCoordinator 中存储的信息也只有与之对应的消费者可见，不同消费者之间是看不到彼此的 ConsumerCoordinator 中的信息的，所以**一个 Consumer 实例对应一个 ConsumerCoordinator**。ConsumerCoordinator 的作用总结：更新元数据，加入/退出消费组，提交偏移量给 GroupCoordinator，分区分配。可以看出**消费者的 ConsumerCoordinator 只是和服务端的 GroupCoordinator 通信的介质**。

其次是**服务端（Broker）引入组协调器（GroupCoordinator）**，每个 Broker 上的 KafkaServer 在启动的时候都会初始化一个 GroupCoordinator 实例。服务端的 GroupCoordinator 管理消费组成员和 offset，它可以管理多个消费组（因为 Broker 本身即存储一个 topic 的消息，也可以被不同的消费组订阅）。GroupCoordinator 作用总结：**消费组 leader 选举，处理提交偏移量请求，执行 rebalance，清理过期信息。**

**关于消费者组内 leader 的两个问题：**

- 关于消费者组内选举某一个 leader 的作用：leader 收集组成员的元数据，分配状态。每个成员收到 leader 分配的状态，开始处理。
- 关于消费者组内选举某一个 leader 的规则：**第一个加入 consumer group 的 consumer 即为 leader**，如果某一时刻 leader 消费者退出了消费组，那么会重新随机选举一个新的 leader

每个 consumer group 都会选择一个 broker 作为自己的组协调器，负责监控这个消费组里的所有消费者的心跳，以及判断是否宕机，然后开启消费者 rebalance。当启动消费者实例的时候，每个消费者会向任意一个 Broker 节点发送包含其 group.id 的 **findCoordinator** 请求，以获取负责其组的 Group Coordinator。接收到该请求的 Broker 节点计算该消费者组对应的 Coordinator 所属的 Broker 节点编号。

```
  Consumer 侧                      Broker 侧                          ZK
┌──────────────────────┐   findCoordinator(group.id)   ┌──────────────────────┐
│ KafkaConsumer         │ ─────────────────────────────▶│ 任意 Broker           │
│  └─ ConsumerCoordinator│◀── 返回负责该组的 Broker 编号 ─│ （计算 Coordinator）  │
└──────────┬───────────┘                                └──────────────────────┘
           │ 心跳 heartbeat（heartbeat.interval.ms 默认 3s）
           ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ GroupCoordinator（选定的 Broker）                                             │
│   • 监控该组所有 Consumer 心跳、判断是否宕机                                   │
│   • 消费组 leader 选举 / 处理 offset 提交 / 执行 rebalance / 清理过期信息       │
└──────────────────────────────────────────────────────────────────────────────┘
                                                │ 监听
                                                ▼
                                ZK: /admin/reassign_partitions
```

那么 Rebalance 如何通知其他 consumer 进程？**Rebalance 的通知机制就是靠 Consumer 端的心跳线程**，它会定期（heartbeat.interval.ms，默认 3s）发送心跳请求到 Broker 端的 Coordinator。当组协调者决定开启 Rebalance 后，它会将 "**REBALANCE_IN_PROGRESS**" 封装进心跳请求的响应中发送给 Consumer，当 Consumer 发现心跳响应中包含了 "REBALANCE_IN_PROGRESS"，就知道 Rebalance 开始了。

```
  Consumer                     Coordinator
     │  ── HeartbeatRequest ─────▶ │   （每 heartbeat.interval.ms = 3s）
     │ ◀── HeartbeatResponse ────  │   正常：无 REBALANCE_IN_PROGRESS
     │                             │
     │                             │   Coordinator 决定开启 Rebalance
     │  ── HeartbeatRequest ─────▶ │
     │ ◀── Response + REBALANCE_IN_PROGRESS ── │
     │                             │
     │  Consumer 得知 Rebalance 开始 → 执行 JoinGroup / SyncGroup 流程
     ▼
```

**Rebalance 的触发条件有以下几种：**

1. 当 Consumer Group 组成员数量发生变化（主动加入或者主动离组，故障下线等）
2. 当订阅 topic 数量发生变化
3. 当订阅 topic 的分区数发生变化
4. Coordinator 自己也宕机了
5. 配置的消费策略发生变化，例如，RangeAssignor -> RoundRobinAssignor
6. 消费者在 **session.timeout.ms** 超时前，未向 Coordinator 发送心跳。
7. 消费者在 **max.poll.interval.ms** 超时前，未调用 poll() 方法拉取数据。

总而言之就是一句话：**只要导致消费者发生变化的情况都是会引起 rebalance。**

```
                     是否触发 Rebalance？
 ┌───────────────────────────────────────────────────────────────────────────┐
 │ 成员数变化 │ Topic 数变化 │ 分区数变化 │ Coordinator 宕机 │ 策略变更          │
 │ 心跳超时   │ poll 超时     │                                    ⇒ Rebalance │
 └───────────────────────────────────────────────────────────────────────────┘
```

**Kafka 中常见的 Coordinator 有哪些，分别发生在哪里？作用是什么？**

Kafka 的 Coordinator 本质是"某类分布式状态的协调者"。常见的有：

1. **GroupCoordinator**，发生在 **Broker 端**。某个 Broker 会成为某个 Consumer Group 的 GroupCoordinator。客户端 Consumer 启动后，会根据 group.id 发送 findCoordinator 请求，找到负责这个消费组的 Broker。主要负责 consumer group 的成员管理、心跳检测、rebalance 协调和 offset 提交管理。
2. **TransactionCoordinator**，发生在 **Broker 端**。当 Producer 配置了 transactional.id=xxx 并调用 producer.initTransactions()；Producer 会根据 transactional.id 找到对应的 TransactionCoordinator。TransactionCoordinator 是事务生产者的协调者，负责维护事务生命周期、ProducerId、Epoch、事务分区集合，以及事务提交和回滚状态。它是 Kafka 实现跨分区原子写入和 Exactly-Once 的核心组件。
3. **ShareCoordinator**，发生在 **Broker 端**。是新版 Kafka 中用于 Share Group。share.group 支持多个消费者协作消费同一 topic 数据，不再要求一个分区同时只能分配给一个消费者，并且支持单条记录级别的确认和投递次数统计。传统 Consumer Group 强调分区分配，Share Group 更强调多消费者协作处理消息。
4. **ConsumerCoordinator**，发生在 **Consumer 端**，是 Consumer 客户端内部组件，它负责和 Broker 端的 GroupCoordinator 通信

```
 ┌──────────────────────────── Broker 端 ─────────────────────────────┐
 │ GroupCoordinator      ← Consumer Group 成员/心跳/rebalance/offset  │
 │ TransactionCoordinator← 事务生产者（PID/Epoch/事务分区/提交回滚）     │
 │ ShareCoordinator      ← Share Group（共享消费/单条确认/投递次数）     │
 └────────────────────────────────────────────────────────────────────┘
                     ▲
                     │ 通信
 ┌───────────────────┴────────── Consumer 端 ─────────────────────────┐
 │ ConsumerCoordinator（每个 Consumer 实例一个，仅与该 Consumer 可见） │
 └────────────────────────────────────────────────────────────────────┘
```

**【面试追问链】**
- 追问1：Rebalance 是怎么被通知到其他 Consumer 的？（靠 Consumer 端心跳线程，定期把心跳发到 Coordinator；Coordinator 决定 rebalance 后把 REBALANCE_IN_PROGRESS 塞进心跳响应，Consumer 看到它就知道 Rebalance 开始，再走 JoinGroup / SyncGroup）
- 追问2：ConsumerCoordinator 和 GroupCoordinator 是什么关系？（一个 Consumer 实例对应一个 ConsumerCoordinator，只能看到自己的信息；GroupCoordinator 在 Broker 端、能管理多个消费组；ConsumerCoordinator 只是和 GroupCoordinator 通信的介质）
- 追问3：消费者组内的 leader 怎么选？（第一个加入 consumer group 的 consumer 即为 leader；leader 退出后重新随机选举一个新的 leader）

---

### 🟡 熟悉 4：Consumer 的安全性问题（原文第 7 节）

**【一句话答案】**
KafkaProducer 是线程安全的，可以在多个线程共享同一个实例（社区推荐，效率也更高）；而 KafkaConsumer 是**非线程安全**的，不能直接在多个线程中共享一个实例。这种设计是为了多线程环境下的灵活性：设计灵活、状态独立、控制精细。正确用法是每个线程独立创建并管理自己的 Consumer 实例，共同组成"多线程的消费者组"。

**【展开讲解】**

**KafkaProducer 是线程安全的**，因此用户可以在多个线程中放心地使用同一个 KafkaProducer 实例，事实上这也是社区推荐的 producer 使用方法，因为通常它比每个线程维护一个 KafkaProducer 实例效率要高。**但是对于 consumer 而言，用户无法直接在多个线程中共享一个 KafkaConsumer 实例，因为 Consumer 是非线程安全的。**

为什么 Kafka 的 Consumer 客户端被设计为非线程安全的，这是因为它是**为了在多线程环境中灵活使用而提供的**。以下是一些原因：

- **设计灵活性**：KafkaConsumer 的非线程安全设计使得它可以在多线程环境中更为灵活，允许开发者自由选择如何管理和处理消息。每个线程可以拥有独立的 Consumer 实例，从而避免了对共享状态的复杂同步和锁机制。
- **独立状态**：Consumer 实例通常需要维护一些状态，比如消费的 offset、分配的 partition 等信息。如果设计为线程安全的，就需要在多线程环境中保证这些状态的一致性，增加了复杂性。通过非线程安全的设计，每个线程可以拥有独立的状态，减少了竞争和锁的使用。
- **精细控制**：非线程安全的设计允许开发者更加精细地控制消息的处理逻辑。每个线程可以独立管理消息的拉取和处理过程，从而更好地适应不同的业务场景和需求。

虽然 KafkaConsumer 客户端本身不是线程安全的，但是开发者可以通过创建多个独立的 Consumer 实例，并将它们分配给不同的线程来实现多线程的消息消费。

Kafka 有消费组的概念，每个消费者只能消费所分配到的分区的消息，**每一个分区只能被一个消费组中的一个消费者所消费**，所以同一个消费组中消费者的数量如果超过了分区的数量，将会出现有些消费者分配不到消费的分区。

消费者程序启动多个线程，每个线程独立管理自己的 KafkaConsumer 实例，负责执行完整的消息获取和处理流程。每个线程对同一个 topic 下的同一个或多个 partition 进行消费，形成一个**多线程的消费者组**。这种架构下，每个线程都充当独立的消费者，共同协作完成对消息的处理任务。

```
  Producer：多线程共享同一个实例（线程安全，效率更高）
 ┌────────┐ ┌────────┐ ┌────────┐
 │Thread 1│ │Thread 2│ │Thread 3│
 └───┬────┘ └───┬────┘ └───┬────┘
     └──────────┼──────────┘
                ▼
       ┌───────────────────┐
       │  KafkaProducer ×1 │   （private final 不可变 → 线程安全）
       └───────────────────┘

  Consumer：每个线程独立一个实例（非线程安全，实例不可共享）
 ┌────────┐ ┌────────┐ ┌────────┐
 │Thread 1│ │Thread 2│ │Thread 3│
 └───┬────┘ └───┬────┘ └───┬────┘
     ▼          ▼          ▼
┌──────────┐┌──────────┐┌──────────┐
│Consumer 1││Consumer 2││Consumer 3│  → 每个实例各自完成 poll + 处理
└────┬─────┘└────┬─────┘└────┬─────┘    共同组成「多线程的消费者组」
     │ P0        │ P1        │ P2
     └───────────┴───────────┘   同一分区只被组内一个消费者消费
```

**【面试追问链】**
- 追问1：为什么 Consumer 被设计成非线程安全？（为了在多线程环境下灵活使用：每个线程独立状态、避免共享状态的同步与锁开销、可以精细控制拉取与处理；官方方案是每个线程一个 Consumer 实例）
- 追问2：Consumer 线程数超过分区数会怎样？（每个分区只能被同组一个消费者消费，多出来的消费者分配不到分区，只能空转）
- 追问3：Producer 和 Consumer 的线程模型差别？（Producer 多线程共享一个实例且效率更高；Consumer 实例不可共享，靠多实例组成多线程消费者组）

---

### 🟡 熟悉 5：数据积压问题（原文第 8 节）

**【一句话答案】**
数据积压分两种情况：**Kafka 消费能力不足**（生产速度 > 消费速度）就同时增加 Topic 分区数并提升消费者数量到"消费者数 = 分区数"（两者缺一不可）；**下游数据处理不及时**（拉取数据/处理时间 < 生产速度）就提高每批次拉取数量，相关调优参数是 `fetch.max.bytes`（默认 5242800，约 50m，不是绝对最大值）与 `max.poll.records`（一次 poll 拉取的最大条数，默认 500 条）。

**【展开讲解】**

数据积压可以分为以下两种情况：

1. 如果是 **Kafka 消费能力不足**，则可以考虑**增加 Topic 的分区数**，并且同时**提升消费组的消费者数量，消费者数 = 分区数**。（两者缺一不可）
2. 如果是**下游的数据处理不及时**：**提高每批次拉取的数量**。批次拉取数据过少（拉取数据/处理时间 < 生产速度），使处理的数据小于生产的数据，也会造成数据积压。

**相关调优参数：**

- **fetch.max.bytes**：默认 Default 5242800（50m）。消费者获取服务器端一批消息最大的字节数。如果服务器端一批次的数据大于该值（50m）仍然可以拉取回来这批数据，因此，**这不是一个绝对最大值**。批次的大小受 message.max.bytes（broker config）or max.message.bytes（topic config）影响
- **max.poll.records**：一次 poll 拉取数据返回消息的最大条数，默认是 **500 条**

```
                        数据积压排查与解决
        ┌──────────────────────┴──────────────────────┐
  ① Kafka 消费能力不足                        ② 下游数据处理不及时
    （生产速度 > 消费速度）                      （拉取的数据/处理时间 < 生产速度）
        │                                             │
        ├─ 增加 Topic 分区数                          ├─ 提高每批次拉取数量
        ├─ 提升消费者数量（消费者数 = 分区数）          │    fetch.max.bytes（默认 50m）
        └─ 两者缺一不可                              │    max.poll.records（默认 500）
                                                     └─ 提升下游处理效率

   时刻  ─────────────────────────────────────────────────────▶
   生产    ██████████████████████████████  速率 R_produce
   消费    ████████████                  速率 R_consume < R_produce
   积压    ░░░░░░░░░░░░░░░░░░  ← 差额持续累积（Lag 增大）
```

**【面试追问链】**
- 追问1：加消费者能解决积压吗？（还要同时加分区：消费者数不能超过分区数，只加消费者不加分区，多出的实例分不到分区，所以两者缺一不可）
- 追问2：`fetch.max.bytes` 是绝对上限吗？（不是，服务端一批次数据大于该值仍可拉回来；单批大小还受 message.max.bytes（broker config）或 max.message.bytes（topic config）影响）
- 追问3：怎么判断是消费能力不足还是下游处理不及时？（前者是生产速度 > 消费速度，扩分区与消费者；后者是拉取数据/处理时间 < 生产速度，就提高每批拉取量，如 `max.poll.records` 默认 500 条）

---

### ⚪ 了解 6：Partition 分配策略机制（原文第 2 节）

**【核心结论】**
Partition 分配策略解决的是"消费者组内的每个消费者消费了哪些分区的数据"，通过 `partition.assignment.strategy` 配置，可以同时配多个策略（列表形式）。不同版本默认值不同：Kafka 2.0~2.8 默认 `RangeAssignor`；Kafka 3.0 以后默认 `[RangeAssignor, CooperativeStickyAssignor]`，含义是组启动后默认用 RangeAssignor，一旦触发一次 Rebalance 就移除 RangeAssignor 协议、转用 CooperativeStickyAssignor。理想情况下组内 Consumer 实例数应等于该组订阅 topic 的分区总数。常见的四种策略是 RangeAssignor（按 Topic 维度、范围区段分配，分区数不能整除时会倾斜到先分配的 Consumer）、RoundRobinAssignor（所有 Topic 分区与所有 Consumer 排序后轮询，订阅集合不同时不保证均衡）、StickyAssignor（尽量均衡 + 尽量保持上次分配，eager 协议，0.11 起引入）、CooperativeStickyAssignor（Kafka 2.4.0 起引入，粘性 + cooperative 协议，把一次全局重平衡拆成多次小规模渐进重平衡）。

原文分配策略对比表与图示：

```
 Topic T（分区 0~4，共 5 个）  Consumer: C1, C2
 Partition 排序：P0 P1 P2 P3 P4      Consumer 排序：C1 C2
 每个 Consumer 应分 5/2 = 2 个，余 1 个分给排在前面的

 ┌──────────────────────┬──────────────────────┐
 │ C1 ← P0 P1 P2        │ C2 ← P3 P4           │
 │ （范围区段 0~2）      │ （范围区段 3~4）      │
 └──────────────────────┴──────────────────────┘
   C1 多分了一个分区 ⇒ 先分配的 Consumer 任务过重（倾斜）
```

```
 Topic T 分区排序：P0 P1 P2 P3 P4        Consumer 排序：C1 C2
 轮询： P0→C1  P1→C2  P2→C1  P3→C2  P4→C1

 ┌──────────┬──────────┐
 │   C1     │   C2     │
 ├──────────┼──────────┤
 │ P0 P2 P4 │ P1 P3    │
 └──────────┴──────────┘
 每个 Consumer 订阅相同 Topic 时均衡；订阅集合不同时可能不均衡
```

```
 Rebalance 前 / 后（Sticky：只做最小变动）

 Rebalance 前            C3 加入组后（Sticky）         对比轮询方案的变动
┌──────────┬──────────┐   ┌──────────┬────────┬──────┐  多数分区原地不动
│   C1     │   C2     │   │   C1     │   C2   │  C3  │  ✔ 迁移量最小
├──────────┼──────────┤   ├──────────┼────────┼──────┤
│ P0 P1    │ P2 P3    │   │ P0 P1    │ P2     │ P3   │
└──────────┴──────────┘   └──────────┴────────┴──────┘
```

```
 Eager 协议（Sticky/Range/RoundRobin）          Cooperative 协议（CooperativeSticky）
 ① 所有 Consumer 先放弃全部分区（Stop-The-World） ① 只撤销需要迁移的分区
 ② 重新加入 Group                                ② 其余分区保持继续消费
 ③ 一次性全局重新分配后恢复消费                    ③ 多轮小规模重平衡，渐进完成

 时间轴： ███████░░ 消费 ░░░██      时间轴： ███████████████░█ 大部分时间持续消费
         （全体停消费一段时间）            （每次只短暂暂停少量分区）
```

原文策略对比表：

| 策略 | 分配维度 | 核心特点 |
| --- | --- | --- |
| RangeAssignor | Topic | 按范围区段分配，可能造成首个 Consumer 倾斜 |
| RoundRobinAssignor | 全组 | 轮询分配，订阅集合不同则不保证均衡 |
| StickyAssignor | 全组 | 尽量均衡 + 尽量保持上次分配（eager 协议） |
| CooperativeStickyAssignor | 全组 | 粘性 + cooperative 增量重平衡（Kafka 2.4.0+） |

StickyAssignor 的两个目标：**Topic Partition 的分配要尽量均衡**；**当 Rebalance 发生时，尽量与上一次分配结果保持一致**。注意两个目标冲突时**优先保证第一个目标**，第二个目标才是该算法的精髓所在。

---

### ⚪ 了解 7：Kafka 中有几种 offset 的提交方式（原文第 4 节）

**【核心结论】**
从用户角度 offset 提交分**自动提交和手动提交**，从 Consumer 角度分**同步提交和异步提交**；无论哪种，最终都要把"消费组 + topic + 分区 + 偏移量"提交到内部 topic **\_\_consumer_offsets**。自动提交由 `enable.auto.commit=true`（默认 true）开启，配合 `auto.commit.interval.ms`（默认 5 秒）；手动提交需 `enable.auto.commit=false`，再调用 `commitSync()`（同步、阻塞等结果、失败自动重试瞬时错误）、`commitAsync()`（立即返回不阻塞、失败不重试，因为重试时位移已不是最新值）或两者的混合模式（异步为主 + 同步兜底）。

原文提交方式示意与原图：

```
                         offset 提交方式
        ┌──────────────────────┴───────────────────────┐
   自动提交（用户角度）                        手动提交（用户角度）
 enable.auto.commit=true                     enable.auto.commit=false
 auto.commit.interval.ms（默认5s）           调用 commitSync() / commitAsync()
        │                                              │
        └──────────────────┬───────────────────────────┘
                           ▼
               ┌───────────────────────────────┐
               │ 同步提交 commitSync()          │
               │ 异步提交 commitAsync(callback) │
               │ 混合提交 commitSync+commitAsync│
               └───────────────┬───────────────┘
                               ▼
               写入内部 topic：__consumer_offsets
               (group.id, topic, partition) → committedOffset
```

**自动提交触发的时机：**

```
 ┌────────────────────────────────────────────────────────────────────┐
 │ 自动提交的触发时机                                                  │
 │  ① 手动指定分区          → 异步提交                                 │
 │  ② 拉取消息的时候        → 异步提交                                 │
 │  ③ JoinGroup 重平衡之前  → 同步提交                                 │
 │  ④ 消费者关闭            → 同步提交                                 │
 └────────────────────────────────────────────────────────────────────┘
```

混合提交模式的两点理由与原图：

```
   poll() 拿到一批消息
        │
        ▼
   业务处理消息（可能耗时）
        │
        ├─────▶ commitAsync(callback)   异步提交，不阻塞，失败不重试（不是最新值，重试无意义）
        │
        └─────▶ 定期/关闭前 commitSync()  同步提交，阻塞等 Broker 返回，自动重试瞬时错误
                         ↓
              混合使用：异步为主 + 同步兜底（规避瞬时错误且不阻塞 TPS）
```

原文对比表：

| 方式 | API | 阻塞 | 失败重试 | 适用 |
| --- | --- | --- | --- | --- |
| 自动提交 | enable.auto.commit=true | 后台线程异步为主 | — | 无需精确控制提交时机 |
| 同步提交 | commitSync() | 是（阻塞等结果） | 是（自动重试瞬时错误） | 关闭、重平衡前等必须提交成功的场景 |
| 异步提交 | commitAsync() | 否 | 否（重试无意义） | 高频提交、关注 TPS |
| 混合提交 | commitAsync + commitSync | 部分 | 同步兜底 | 兼顾吞吐与可靠性 |

原文补充说明：位移 offset 是 Kafka 提供的一个工具或语义保障，你负责维持这个语义保障，即**如果你提交了位移 A，那么 Kafka 会认为所有位移值小于 A 的消息你都已经成功消费了**；poll 与提交 offset 的动作不是原子的，在 commitSync 之前程序崩溃也会造成重复消费。

---

### ⚪ 了解 8：Kafka 的旧版 scala 的消费者客户端的设计有什么缺陷？（原文第 6 节）

**【核心结论】**
老版本的 Consumer Group 把位移保存在 ZooKeeper 中，好处是减少了 Kafka Broker 端的状态保存开销；但 ZooKeeper 这类元数据框架并不适合进行频繁的写更新，而 Consumer Group 的位移更新却是一个非常频繁的操作，这种大吞吐量的写操作会极大地拖慢 ZooKeeper 集群的性能，于是新版把 offset 写入 Kafka 内部 topic `__consumer_offsets`，性能和扩展性更好。

原文新旧版本对比图：

```
 旧版（Scala Consumer）                         新版（Java Consumer）
 ┌──────────┐  高频写 offset   ┌────────────┐    ┌──────────┐  offset 写入    ┌──────────────────────┐
 │ Consumer │ ───────────────▶ │ ZooKeeper  │    │ Consumer │ ──────────────▶ │ Kafka 内部           │
 └──────────┘                  │ 写性能瓶颈  │    └──────────┘                 │ __consumer_offsets   │
                               └────────────┘                                 └──────────────────────┘
                               元数据框架不适合高频写   ⇒ 新版将 offset 存到 Kafka 内部 topic，性能和扩展性更好
```

---

## ✅ 自测清单

> 进度：0/8（✅ 0 / 🟨 0 / ⬜ 8）｜ 最近复习：— ｜ 待攻克：0

下表按必背 → 熟悉 → 了解排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 聊聊你对 Kafka 中消费者组机制的理解 | 必背 | ⬜ | — | 未复习 |
| 2 | auto.offset.reset 参数的理解（earliest / latest / none） | 必背 | ⬜ | — | 未复习 |
| 3 | 消费者重分配机制的理解（Rebalance 由谁协调、怎么被通知） | 熟悉 | ⬜ | — | 未复习 |
| 4 | Consumer 的安全性问题（为什么非线程安全） | 熟悉 | ⬜ | — | 未复习 |
| 5 | 数据积压问题如何排查与解决 | 熟悉 | ⬜ | — | 未复习 |
| 6 | Partition 分配策略机制（Range / RoundRobin / Sticky / CooperativeSticky） | 了解 | ⬜ | — | 未复习 |
| 7 | Kafka 中有几种 offset 的提交方式 | 了解 | ⬜ | — | 未复习 |
| 8 | Kafka 的旧版 scala 的消费者客户端的设计有什么缺陷 | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · `group.id` 与 `__consumer_offsets` 里的消费进度

我们线上 `group.id` 的命名规则是 ____，同一个 topic 被 ____ 个消费组订阅；那次"两个组互相抢数"的现象是 ____，最后定位到 ____，处理动作是 ____。

#### 2026-12-13 · `auto.offset.reset` 与 `max.poll.records` 的实际配置

我们消费端 `auto.offset.reset` 配的是 ____（earliest / latest / none），`enable.auto.commit` 是 ____、`auto.commit.interval.ms` 设的是 ____；`max.poll.records` 配的是 ____，`session.timeout.ms` 与 `max.poll.interval.ms` 分别设成 ____、____。

#### 2026-12-13 · 数据积压的一次真实排查

那次的积压现象是 Lag 从 ____ 涨到 ____，排查路径是先看 ____ 再看 ____；判定属于消费能力不足 / 下游处理不及时（勾一个），最后调整的动作是 ____（扩分区 + 扩消费者 / 调 `fetch.max.bytes` / 调 `max.poll.records`），恢复耗时 ____。

**面试回顾**

被问到消费者组那题时，我的开场是 ____，面试官接着追问了 ____（Rebalance 通知机制 / auto.offset.reset 三取值 / 积压怎么排查），我没答好的点是 ____。

**关联对比**

我习惯把 Kafka 的 Consumer 和 ____（RocketMQ 消费者 / Flink Kafka Source / 自研消费框架）放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：10-01 Kafka核心架构与原理
- **上游基础**：10-00 Kafka学习重点思维导图（待建）
- **下游深入**：10-02 Kafka Producer生产者核心机制（待建）
- **下游深入**：10-04 Kafka消息可靠性保证（待建）
- **被追问延伸**：10-05 Kafka核心性能调优汇总（待建）
- **被追问延伸**：10-88 Kafka核心必背-80%面试速通（待建）
