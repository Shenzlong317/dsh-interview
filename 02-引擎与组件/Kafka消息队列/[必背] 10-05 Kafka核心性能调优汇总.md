# [必背] 10-05 Kafka核心性能调优汇总

## 📌 一句话总览

> 本文档是一份 Kafka 性能调优的"参数手册 + 原理底稿"：前半部分是生产者 10 组、消费者 7 组调优参数的默认值、触发条件与生产实践，后半部分回答"Kafka 是完美主义者吗""Kafka 为什么这么快（顺序写 / MMFile / 零拷贝）""高吞吐与低延迟各自该怎么配"。面试里的问法集中在"batch.size 和 linger.ms 怎么配合""acks 与 retries 怎么取舍""消费者为什么一直挂起重试""零拷贝到底省了哪几次拷贝"，追问时往往会落到具体默认值与线上现象。
>
> 原文开头的 `## 目录` 只是各小节的题目索引，不算知识点，本篇按原文第 1~5 节保留为 1..5，五条统一落在熟悉档。
>
> 考察频率 ★★★★☆ ｜ 必背点数 0/5 ｜ 建议时长 15min

---

## 🗺️ 知识地图

```text
Kafka 核心性能调优汇总
├── 一、参数调优
│   ├── 生产者调优参数汇总（熟悉）← 高频追问
│   └── 消费者调优参数汇总（熟悉）← 高频追问
├── 二、设计取舍
│   └── Kafka 是完美主义者吗（熟悉）
└── 三、性能原理
    ├── Kafka 为什么这么快（熟悉）← 高频追问
    └── 高吞吐和低延迟的总结（熟悉）← 高频追问
```

---

## 📖 核心内容

### 🟡 熟悉 1：生产者相关调优参数汇总（原文第 1 节）

**【一句话答案】**
生产者调优就围绕"攒批、攒内存、超时、压缩、顺序"五件事：`buffer.memory`（默认 32MB）与 `max.block.ms`（默认 60000，即 60 秒）管缓冲区与阻塞；`message.max.bytes`（默认 1000000，即 1MB）与 `replica.fetch.max.bytes`（默认 1M）管大消息的收发与副本同步一致性；`batch.size`（默认 16384=16KB）与 `linger.ms`（默认 0）管攒批；`max.in.flight.requests.per.connection`（默认 5）管顺序与幂等；`retries`（默认 Integer.MAX_VALUE）、`retry.backoff.ms`（默认 100ms）、`request.timeout.ms`（默认 30000ms=30 秒）、`delivery.timeout.ms`（默认 120000 毫秒=2 分钟）管重试预算；`max.request.size`（默认 1048576 字节=1MB）与 `compression.type`（默认 none）管单请求大小与压缩；`client.id` 不提升性能，但负责定位客户端。

**【展开讲解】**

**1.1 buffer.memory 和 max.block.ms**

buffer.memory 设置生产者可用于缓冲等待发送给 brokers 消息的总内存字节数，**默认为 32MB**。如果生产者发送到缓冲区的速度超过缓冲区发送到服务器 broker 的速度，则会导致生产者的缓存空间不足，这个时候 KafkaProducer 的 send() 方法调用要么被阻塞，要么抛出异常，这个取决于参数 **max.block.ms** 的配置，此参数的**默认值为 60000，即 60 秒**。

**生产环境推荐**：消息持续发送过程中，当缓冲区被填满后，producer 立即进入阻塞态直到空闲内存被释放出来，这段时间不能超过 max.block.ms 设置的值，一旦超过，producer 则会抛出 TimeoutException 异常，如果通过日志查看若一直报 TimeoutException，需要考虑调高 buffer.memory 了。另外用户在使用多个线程共享 kafka producer 时，很容易把 buffer.memory 打满。

该一对参数的调优原理是通过日志和生产者的发送频率，为了保证消息的正常发送，需要动态的调整这对参数，没有绝对的设置，需要根据具体的环境具体调整，一般建议 buffer.memory 设置为 **32M 或者 64M**，而 max.block.ms 设置为 **1min 或者 2min**，另外使用该对参数我们需要注意这对参数并不是越大越好，太大了因为由于正常来说生产者发往缓冲区瞬间不会太大，会导致资源大大的浪费。如果要是内存设置的太小，可能导致一个问题：消息快速的写入内存缓冲里面，但是 Sender 线程来不及把 Request 发送到 Kafka 服务器。一旦被写满，就会阻塞用户线程，不让继续往 Kafka 写消息了。将会出现 producer 无法产生发送数据，停止工作。

```
 P1（Kafka 协议，按原图理解）
 ┌────────────────────────────────────────────────────────────────────────────┐
 │  Producer ──消息──▶ buffer.memory（默认 32MB 缓冲池）──▶ Sender ──▶ Broker │
 │                          │                                                 │
 │                     缓冲写满 ──▶ send() 阻塞，最长等待 max.block.ms(60s)     │
 │                                          │                                 │
 │                                          ├─ 期间有空闲内存释放 ⇒ 继续写      │
 │                                          └─ 超过 max.block.ms ⇒ TimeoutException
 └────────────────────────────────────────────────────────────────────────────┘
   太小：Sender 来不及发 ⇒ 用户线程阻塞 ⇒ producer 停摆
   太大：内存浪费（生产者瞬时发往缓冲区通常不大）
   推荐：buffer.memory = 32M/64M，max.block.ms = 1min/2min
```

**1.2 message.max.bytes 和 replica.fetch.max.bytes**

message.max.bytes 指定了 broker 接收或者发送的消息的最大字节数。**默认值为 1000000（即 1MB）**。当 Kafka Producer 发送的消息大小超过 message.max.bytes 设置的值，broker 会拒绝接收该消息。当 Kafka Consumer 读取的消息大小超过 message.max.bytes 设置的值，broker 也会拒绝发送该消息。因此，**正确设置 message.max.bytes 可以避免生产者和消费者出现丢失数据或者其他问题**。

Kafka 可以在**全局级别**和**topic 级别**上设置 message.max.bytes。如果在全局级别设置了 message.max.bytes，则所有 topic 的 message.max.bytes 都将设置为该值；可以在 Kafka 配置文件 server.properties 中设置全局级别 message.max.bytes 参数；如果在 topic 级别设置了 message.max.bytes，则该 topic 的 message.max.bytes 将优先使用，可以在创建 topic 时，可以通过 Kafka Topic 命令指定该主题的 message.max.bytes 参数

在 kafka 的配置中，如果没有定义 replica.fetch.max.bytes 的值，server 会给一个**默认值（1M）**，在短消息的应用场景下通常是不会有什么问题的，但是在消息比较大的情况下，虽然可以在 topic 中定义 max.message.bytes 这个值比较大，但是对于 broker，topic 的 max.message.bytes 变大不会自动修正 replica.fetch.max.bytes 的大小，所以会存在这样一个问题：配置文件中没有定义 replica.fetch.max.bytes，但是消息的长度大于默认值 1M，就会导致 replica 之间数据同步失败。

**生产实践**：将所有 topic 中最大的 max.message.bytes 赋给 replica.fetch.max.bytes，在配置初始化的时候尽量配置 replica.fetch.max.bytes 一个较大的值，同时确保所有 topic 的 max.message.bytes 都小于 replica.fetch.max.bytes。

**总结**：以上两个参数都是使用在生产者会产生单条大消息（默认 1M）的情况下，因为我们在生产数据的时候需要第一时间评估消息的大小，一般实际的生产作业中一条消息超过 512k 的情况都不多，甚至在大作业量的情况下都很少有涉及到单条 1M 的消息

```
          message.max.bytes 与 replica.fetch.max.bytes 的一致性要求
 Producer ──msg(>1M)──▶ Broker（message.max.bytes 已调大 ✔）
                                   │  副本同步
                                   ▼
                Follower（replica.fetch.max.bytes 仍为默认 1M ✘）
                                   │
                             同步失败 ⇒ ISR 收缩 / 同步报错

 ✔ 正确做法：replica.fetch.max.bytes ≥ max(topic 级 max.message.bytes)
            且所有 topic 的 max.message.bytes 都小于 replica.fetch.max.bytes
```

**1.3 batch.size**

当多个消息被发送到同一个分区时，生产者会把它们一起处理（ProducerBatch）。此配置设置用于**每批处理使用的内存字节数，默认为 16384=16KB**。当使用的内存满的时候，生产者会发送当前批次的所有消息。但是，这并不意味着生产者会一直等待使用的内存变满，还要根据 **linger.ms** 配置的时间也会触发消息发送。

**生产实践**：设置较小的值会增加发送的频率，从而可能会减少吞吐量；设置较大的值会使用较多的内存，**设置为 0 会关闭批处理的功能**。在实际的生产中，会根据实际场景中权衡吞吐量和时效性进行动态的调整。

**1.4 linger.ms**

在发送当前批次消息之前**等待新消息的时间量，默认值为 0，表示不做停留**。这种情况下，可能有的 batch 中没有包含足够多的 produce 请求就被发送出去了，造成了大量的小 batch，给网络 IO 带来的极大的压力。

KafkaProducer 会在当前批次使用的内存已满或等待时间到达 linger.ms 配置时间的时候发送消息。**当 linger.ms>0 时，延时性会增加，但会提高吞吐量**，因为会减少消息发送频率。

**生产实践**：和 batch.size 一起配合使用，综合考虑任务的吞吐量和时延，如果对吞吐量要求比较高，那么 batch.size 就设置大，linger.ms 也设置大；反之，如果在乎时效性，那么这两个值又都要设置小，但是考虑网络的压力，又不能设置太小，比如为了减少了网络 IO，提升了整体的 TPS。假设设置 linger.ms=5，表示 producer 请求可能会延时 5ms 才会被发送。

```
                      batch 发送触发条件（满足其一）
        ┌───────────────────────┴────────────────────────┐
   batch.size 内存已满（默认 16KB）              等待时间达到 linger.ms（默认 0）
        │                                                  │
        └──────────────────┬───────────────────────────────┘
                           ▼
                  Sender 取出该 batch 发送

 吞吐优先：batch.size ↑ + linger.ms ↑   （攒批更充分，次数更少）
 时效优先：batch.size ↓ + linger.ms ↓   （更快发出，但小 batch 增多、网络压力大）
```

**1.5 max.in.flight.requests.per.connection**

设置客户端在单个连接上能够发送的**未确认请求的最大数量，默认为 5**，超过此数量会造成阻塞。设置大的值可以提高吞吐量但会增加内存使用，但是需要注意的是，**当设置值大于 1 而且发送失败时，如果启用了重试配置，有可能会改变消息的顺序**。设置为 1 时，即使重新发送消息，也可以保证发送的顺序和写入的顺序一致。

kafka 在 1.x 及以后版本保证数据单分区有序，条件如下：

- 当**开启幂等性**时，max.in.flight.requests.per.connection 需要设置**小于等于 5**。
- 当**未开启幂等性**，max.in.flight.requests.per.connection 需要设置为 **1**。

**原因说明**：因为在 kafka 1.x 以后，启用幂等后，kafka 服务端会缓存 producer 发来的最近 5 个 request 的元数据，然后进行排序，故无论如何，都可以保证最近 5 个 request 的数据都是有序的。

**生产实践**：该参数一般不会轻易的改动，因为在数据完整性的要求下，一般的 kafka 的 producer 都是要开启幂等的，在这种情况下，使用默认值 5 就可以保证生产数据的分区不会乱序。但是如果没有开启幂等，又要要求生产数据的正序，那么这种情况就需要将该值设置为 1。另外默认值 5 是一个比较好的起始点，如果发现 producer 的瓶颈在 IO 线程，同时各个 broker 端负载不高，那么可以尝试适当增加该值。过大增加该参数会造成 producer 的整体内存负担，同时还可能造成不必要的锁竞争反而会降低 TPS

```
 未开启幂等 + max.in.flight > 1 + 重试 ⇒ 乱序风险
   批次1 ──发送──▶ ✘ 失败（重试挂起）
   批次2 ──发送──▶ ✔ 成功写入
   批次1 ──重试成功──▶ 写入 ⇒ 顺序变成 批次2 → 批次1  ✘

 开启幂等：Broker 缓存最近 5 个 request 元数据并排序
   ┌────────────────────────────────────────────────────────┐
   │ req5 │ req4 │ req3 │ req2 │ req1 │  ← 乱序到达也能重排有序 │
   └────────────────────────────────────────────────────────┘
   => max.in.flight ≤ 5 时单分区仍保证有序
```

**1.6 retries 和 retry.backoff.ms**

**默认值为 Integer.MAX_VALUE**，当设置为大于零的值，客户端会重新发送任何发送失败的消息。注意，此重试与客户端收到错误时重新发送消息是没有区别的。在配置 max.in.flight.requests.per.connection 不等于 1 的情况下，允许重试可能会改变消息的顺序，因为如果两个批次的消息被发送到同一个分区，第一批消息发送失败但第二批成功，而第一批消息会被重新发送，则第二批消息会先被写入。

**实际生产中，retries 使用建议**：使用 retries 的默认值交给使用方自己去控制，结果往往是不处理。

该参数的设置已经在 kafka 2.x 版本中默认设置为 Integer.MAX_VALUE；同时可以配合 **delivery.timeout.ms** 的参数设置，此参数指定消息传递超时时间，它表示生产者在将消息批处理发送到 Kafka 服务器时，等待服务器确认消息的时间。**默认值为 120000 毫秒（2 分钟）**。此配置的值应大于等于 **request.timeout.ms 和 linger.ms 的数值总和**，如果遇到不可恢复的错误、重试次数已用尽、消息被添加到过期批次中，则会发生异常。

另外 **retry.backoff.ms** 表示每次重试之间等待时间的毫秒数，**默认为 100ms**。这避免了在某些失败场景下以紧密循环的方式重复发送请求。一般生产中不做修正

```
        Producer 发送时间线（delivery.timeout.ms 总预算）
 ├───────────────────────────────────────────────────────────────────────┤
 │ 发送 ─▶ 等待 request.timeout.ms ─▶ 失败 ─▶ 等待 retry.backoff.ms ─▶ 重试 ... │
 │                     ... 直到成功 或 delivery.timeout.ms(120s) 到期 ──▶ 抛异常 │
 └───────────────────────────────────────────────────────────────────────┘
   约束：delivery.timeout.ms ≥ request.timeout.ms + linger.ms
```

**1.7 request.timeout.ms**

设置客户端（生产者和消费者）**等待请求响应的最长时间，默认为 30000ms=30 秒**，如果在这个时间内没有收到响应，客户端将重发请求，如果超过重试次数（每次重试可以设置重试间隔时间）将抛异常。**此配置应该比 replica.lag.time.max.ms（broker 配置，默认 10 秒）大**，以减少由于生产者不必要的重试造成消息重复的可能性。

**生产经验**：该参数一般不需要调整，更重要的是需要理解该参数所起到的作用，但是该值也不能设置的过大，否则就会让整个程序一直处于等待的状态

```
 request.timeout.ms(默认30s)  >  replica.lag.time.max.ms(默认10s)
         │                                   │
         ▼                                   ▼
  客户端等响应的期限                Broker 判定 follower 落后的期限
  若过小 ⇒ 过于频繁地重发 ⇒ 消息重复概率↑
  若过大 ⇒ 程序长时间卡在等待状态
```

**1.8 max.request.size**

设置生产者**在单个请求中能够发送的最大字节数，默认为 1048576 字节 = 1MB**。例如，你可以发送单个大小为 1MB 的消息或者 1000 个大小为 1KB 的消息。注意，broker 也有接收消息的大小限制，即上文说的配置 message.max.bytes=1M。

**生产经验**：该参数的调优一般需要兼顾到单条消息的大小，如果消息的大小大于 1M，那么需要修改此值，**一般建议该值的大小和 message.max.bytes 保持一致**。

**1.9 compression.type**

生产者对生成的所有数据使用的**压缩类型，默认值是 none（即不压缩）**，有效值为 none、gzip、snappy、lz4 或 zstd。通过启用压缩功能，可以减少网络利用率和存储空间，这往往是向 Kafka 发送消息的瓶颈。其中 **Snappy** 压缩技术是 Google 开发的，它可以在提供较好的压缩比的同时，减少对 CPU 的使用率并保证好的性能。

**生产经验**：建议在同时考虑性能和带宽的情况下使用。**Gzip** 压缩技术通常会使用更多的 CPU 和时间，但会产生更好的压缩比，所以建议在网络带宽更受限制的情况下使用。

**1.10 client.id**

在 Kafka 中，为了标识客户端，可以通过配置 client.id 来设置客户端的唯一标识，client.id 可以在生产者和消费者的配置文件中进行配置。

client.id 的作用主要有以下几个方面：

1. **区别不同客户端**：同一主机上运行多个 Kafka 客户端的时候，可以使用 client.id 来区别不同的客户端。
2. **方便管理**：在 Kafka 服务端中，所有连接都会被记录在日志中，因此使用 client.id 可以方便管理员对连接进行识别和管理。
3. **跟踪请求**：通过 client.id 可以对 Kafka 生产者或消费者所发出的请求进行跟踪，从而排查问题并进行故障排除。
4. **限制客户端数量**：在 Kafka 服务端中可以配置最大客户端并发数，使用 client.id 可以识别不同的客户端，从而对客户端数量进行限制。

**生产实践**：该参数看似简单，但是往往被大多数开发者所遗漏，该参数的作用并不是说对性能可以起到多大作用，而是可以通过该参数的设置可以很好的定位程序的位置。因此一般建议不管是生产者还是消费者都要设置一个简明知意的 client.id

```
 ┌──────────────────────────── client.id 的四个作用 ────────────────────────────┐
 │ ① 同主机多客户端区分   ② 连接日志中便于识别与管理                             │
 │ ③ 请求链路跟踪、问题排查  ④ 配合最大并发数限制客户端数量                       │
 └──────────────────────────────────────────────────────────────────────────────┘
```

**参数速查表（默认值均取自原文，一个未改）**

| 参数 | 默认值 | 一句话该动什么 |
| --- | --- | --- |
| buffer.memory | 32MB | 缓冲区总内存；多线程共享 Producer 时容易打满，推荐 32M/64M |
| max.block.ms | 60000（60 秒） | 缓冲满时 send() 的最长阻塞；超过抛 TimeoutException，推荐 1min/2min |
| message.max.bytes | 1000000（1MB） | broker 收发单条消息上限，可在全局（server.properties）或 topic 级设置 |
| replica.fetch.max.bytes | 1M | follower 同步拉取上限；要 ≥ 最大的 topic 级 max.message.bytes |
| batch.size | 16384=16KB | 每批处理的内存字节数；设为 0 即关闭批处理 |
| linger.ms | 0 | 发送前等待新消息的时间；>0 增延时、提吞吐 |
| max.in.flight.requests.per.connection | 5 | 单连接未确认请求上限；开启幂等时 ≤5，未开启幂等要设为 1 |
| retries | Integer.MAX_VALUE | 失败重试次数（2.x 起默认即此值） |
| retry.backoff.ms | 100ms | 每次重试之间的等待，生产中一般不做修正 |
| delivery.timeout.ms | 120000（2 分钟） | 消息传递总预算，须 ≥ request.timeout.ms + linger.ms |
| request.timeout.ms | 30000ms=30 秒 | 等响应最长期限，须大于 replica.lag.time.max.ms（broker 默认 10 秒） |
| max.request.size | 1048576 字节=1MB | 单请求最大字节数，建议与 message.max.bytes 一致 |
| compression.type | none | 有效值 none、gzip、snappy、lz4、zstd |
| client.id | 待补充 | 客户端唯一标识，用于区分客户端/管理/跟踪/限制数量（原文未给默认值） |

**【面试追问链】**
- 追问1：batch.size 和 linger.ms 怎么配合？（两者满足其一就发批：内存满或等待到时间；吞吐优先两个都调大（如 batch.size 512KB/1MB、linger.ms 10~100），时效优先两个都调小但太小会放大网络 IO；batch.size 设 0 等于关闭批处理）
- 追问2：为什么 retries 默认给 Integer.MAX_VALUE 还要配 delivery.timeout.ms？（retries 交给使用方控制往往等于不处理，2.x 起默认 Integer.MAX_VALUE；真正的兜底是 delivery.timeout.ms 默认 120000ms，且须 ≥ request.timeout.ms + linger.ms，超预算才抛异常）
- 追问3：max.in.flight.requests.per.connection 为什么默认 5 还能保证有序？（开了幂等后 broker 缓存最近 5 个 request 元数据并重排，≤5 就单分区有序；没开幂等时设 >1 且重试会乱序，必须设为 1）

---

### 🟡 熟悉 2：消费者相关调优参数汇总（原文第 2 节）

**【一句话答案】**
消费者侧调优分两条线：一条是"一次拉多少、等多久"——`fetch.min.bytes`（默认 1 字节）、`fetch.max.wait.ms`、`fetch.max.bytes`、`max.partition.fetch.bytes`（默认 1MB）、`max.poll.records`；另一条是"怎么不被踢出消费组"——`heartbeat.interval.ms`（建议不超过 `session.timeout.ms` 的三分之一）、`session.timeout.ms`、`max.poll.interval.ms`，后两者超时都会触发 rebalance。

**【展开讲解】**

**2.1 fetch.min.bytes**

在响应 fetch 请求时，服务器应返回的最小数据量。如果没有足够的数据可用，请求将等待累积相应数据量后再作响应。**默认设置为 1 字节**，表示只要有一个字节的数据可用，或者请求等待超时（fetch.max.wait.ms），fetch 请求就会得到响应。将其设置为大于 1 的值将导致服务器等待累积更大的数据量，从而提高服务器的吞吐量，但也会增加一些延迟。

根据实际的生产经验，当 topic 不是很活跃的情况下，就不需要来回处理消息，如果没有很多可用数据，但消费者的 CPU 使用率却很高，那么就需要把该属性的值设得比默认值大。如果消费者的数量比较多，把该属性的值设置得大一点可以降低 broker 的工作负载。

**2.2 fetch.max.wait.ms**

fetch.min.bytes 设置了 broker 返回给消费者最小的数据量，而 fetch.max.wait.ms 设置的则是 broker 的等待时间，**两个属性只要满足了任何一条，broker 都会将数据返回给消费者**，也就是说举个例子，fetch.min.bytes 设置成 1MB，fetch.max.wait.ms 设置成 1000ms，那么在 1000ms 时间内，如果数据量达到了 1MB，broker 将会把数据返回给消费者；如果已经过了 1000ms，但是数据量还没有达到 1MB，那么 broker 仍然会把当前积累的所有数据返回给消费者。

在实际的生产中，该参数一般会随着 fetch.min.bytes 的变化而做动态的调整，而具体的调整的值是多少需要不断的测试

```
                     Broker 返回数据的两个条件（满足其一）
        ┌──────────────────────────────┴──────────────────────────────┐
   累积数据量 ≥ fetch.min.bytes                        等待时间 ≥ fetch.max.wait.ms
        │                                                             │
        └──────────────────────┬──────────────────────────────────────┘
                               ▼
                  立即把当前累积数据返回给 Consumer
                  （例：min.bytes=1MB, max.wait=1000ms
                    1000ms 内攒够 1MB ⇒ 立即返回；
                    1000ms 到期不足 1MB ⇒ 也把已攒的数据返回）
```

**2.3 fetch.max.bytes**

服务器响应 fetch 请求时应返回的最大数据量。数据记录由使用者分批获取，**如果第一个非空分区中的第一个记录集合大于其值，则仍将返回记录集合**，以确保使用者能够正常执行。**这并不是一个绝对的最大值**，因为 broker 接受的最大记录集合大小由 message.max.bytes（broker 配置）或 max.message.bytes（topic 配置）定义。

在实际的生产实践之中，该值一般不做调整。

**2.4 max.partition.fetch.bytes**

该属性指定了服务器从**每个分区**里返回给消费者的最大字节数。**它的默认值是 1MB**，也就是说，kafkaConsumer.poll() 方法从每个分区里返回的记录最多不超过 max.partition.fetch.bytes 指定的字节。

在生产实践中，在为消费者分配内存时，可以给它们多分配一些，因为如果群组里有消费者崩溃，剩下的消费者需要处理更多的分区。**max.partition.fetch.bytes 的值不能比 broker 能够接收的最大消息的字节数（通过 max.message.size 属性配置）小**，否则消费者可能无法读取这些消息，导致消费者一直挂起重试，例如，max.message.size 设置为 2MB，而该属性设置为 1MB，那么当一个生产者可能就会生产一条大小为 2MB 的消息，那么就会出现问题，消费者能从分区取回的最大消息大小就只有 1MB，但是数据量是 2MB，所以就会导致消费者一直挂起重试。

```
         消费者一直挂起重试的经典配置错误
 生产者 msg = 2MB
      │
      ▼
 Broker（max.message.size = 2MB）  ✔ 接收
      │
      ▼
 Consumer（max.partition.fetch.bytes = 1MB）  ✘ 单分区最多取回 1MB
      │
      └──▶ 消息永远取不全 ⇒ 反复挂起重试（stuck）

 ✔ 要求：max.partition.fetch.bytes ≥ broker 允许的最大消息字节数
```

**2.5 max.poll.records**

max.poll.records 表示**单次调用 poll() 返回的最大记录数**。

在实际项目应用中，总消费量最高可达到十万每秒的级别。在这种消费速度下，如果采用默认配置，每次 fetch 请求基本上只返回 1 条消息记录。此时，单机 fetch 请求的 QPS 可以达到 4.5k。在消费速度和生产速度匹配的情况下，Kafka 的消费延迟（从生产方发送到消费方收到数据）能够维持在一个较低的水平（几十毫秒以内）。这反映了 Kafka 的高吞吐量和良好的延迟性能

**2.6 heartbeat.interval.ms、session.timeout.ms**

**heartbeat.interval.ms** 参数指定 consumer 多久发一次心跳给 group coordinator

**session.timeout.ms** 指定多久没发心跳则认为消费者挂了。

在实际的生产中，建议将 **heartbeat.interval.ms 配置为不超过 session.timeout.ms 的三分之一**。这确保了如果由于例如瞬态网络问题而丢失两个心跳，则不会认为消费者失败。在此图中，有两个心跳丢失，但第三个在会话超时之前到达，因此 Group Coordinator 知道消费者仍然健康

如果消费者确实失败并停止心跳，那么一旦会话超时到期，它就会从消费者组中被逐出，从而导致消费者组 rebalance。

```
          心跳时间线（heartbeat.interval.ms ≤ session.timeout.ms / 3）
 interval   interval   interval   interval   interval   interval
    │          │          │          │          │          │
   ♥1         ♥2         ✘          ✘          ♥3 ───────▶ 会话未超时 ⇒ 认为自己健康
                                     │                     ▲
                             丢失两个心跳                 │
                                                  session.timeout.ms 到期点
                                                 ♥3 在到期前到达 ⇒ 不会 rebalance

   若心跳持续停止 ⇒ session.timeout.ms 到期 ⇒ 被逐出消费者组 ⇒ 触发 rebalance
```

**2.7 max.poll.interval.ms**

max.poll.interval.ms 指定两次 poll 数据最大允许的时间延迟，如果超过了设定的时间，也会认为消费者挂了。如果两次 poll 的间隔超过该参数设定的值，集群认为该消费者的消费能力过弱，该消费者被踢出消费组，触发 rebalance 机制，rebalance 机制会造成性能开销。

在实际的生产经验中，如果将 poll 下来的数据经过复杂的处理，那么为了避免不必要的 rebalance，可以设置这个参数大一点，或者让一次 poll 的消息字节数或者条数少一点。

```
         max.poll.interval.ms 的作用
  poll() ───────处理耗时─────────────▶ poll()
    │                                   │
    │◀──────── 间隔 ≤ max.poll.interval.ms ─▶  ✔ 正常
    │
    │ 处理耗时 > max.poll.interval.ms  ⇒ 被视为消费能力过弱
    ▼
  被踢出消费组 ⇒ 触发 rebalance（性能开销）

 应对：① 调大 max.poll.interval.ms   ② 减小 max.poll.records / 单批字节数
```

**参数速查表（默认值均取自原文，一个未改）**

| 参数 | 默认值 | 一句话该动什么 |
| --- | --- | --- |
| fetch.min.bytes | 1 字节 | broker 最少攒够多少数据才返回；调大可提吞吐、降 broker 负载，但增延迟 |
| fetch.max.wait.ms | 待补充 | broker 最长等待时间，与 fetch.min.bytes 满足其一即返回（原文未给默认值） |
| fetch.max.bytes | 待补充 | 单次 fetch 响应上限，不是绝对最大值，生产中一般不做调整（原文未给默认值） |
| max.partition.fetch.bytes | 1MB | 每个分区返回给消费者的最大字节数，须 ≥ broker 允许的最大消息字节数 |
| max.poll.records | 待补充 | 单次 poll() 返回的最大记录数（原文未给默认值） |
| heartbeat.interval.ms | 待补充 | 多久发一次心跳，建议 ≤ session.timeout.ms/3（原文未给默认值） |
| session.timeout.ms | 待补充 | 多久没心跳判定消费者挂了，到期即被逐出组并 rebalance（原文未给默认值） |
| max.poll.interval.ms | 待补充 | 两次 poll 的最大允许间隔，超时被踢出消费组（原文未给默认值） |

**【面试追问链】**
- 追问1：fetch.min.bytes 和 fetch.max.wait.ms 谁是主导？（谁先满足就返回：攒够 fetch.min.bytes 立即返回，等满 fetch.max.wait.ms 也把已攒数据返回；两者要一起调，fetch.min.bytes 默认才 1 字节）
- 追问2：消费者一直挂起重试，先查哪个参数？（max.partition.fetch.bytes 比 broker 能接收的最大消息（max.message.size）小，单分区最多取 1MB 却要拉 2MB 的消息，就永远取不全，只能反复重试）
- 追问3：session.timeout.ms 和 max.poll.interval.ms 有什么区别？（前者管"心跳停了多久"，由 heartbeat.interval.ms 保证 ≤ 其 1/3、丢两个心跳也不误判；后者管"两次 poll 间隔多久"，处理逻辑太慢就调大它或减少 max.poll.records，两者超时都会触发 rebalance）

---

### 🟡 熟悉 3：Kafka 是完美主义者吗？（原文第 3 节）

**【一句话答案】**
不是。Kafka 的长板是"大数据生态群众基础强 + 吞吐量大、可用性高"，但自身架构决定了三个硬缺点：扩容成本高（要做非常耗时的 rebalance）、消费者新加入和退出会造成整个消费组 rebalance、本身不善于存储（只能用 broker 本地磁盘、借不到 HDFS，生产中一般只存三天到七天、最多一个月），这些缺点正被 Pulsar 和 Pravega 这类后起之秀冲击。

**【展开讲解】**

技术的迭代总是层出不穷的，在很多年前，在大数据领域的 MQ 只有 kafka 是一枝独秀，但是近几年随着技术的高速发展，kafka 这位老大哥也正遭受着各种后起之秀的冲击，其中最亮眼的莫过于这两位：**Pulsar** 和 **Pravega**。

这两位家世背景可不一般，其中 **Apache Pulsar** 是一个企业级分布式消息系统，最初由雅虎在 2016 年开源，**Pravega** 是 **Dell EMC** 开源分布式流存储系统，也是全球顶级开源基金会 **CNCF（云原生计算基金会）的沙盒项目**。

Kafka 的最扛打的优点有：

- i、在大数据生态圈有很强的群众基础
- ii、吞吐量大，可用性高

但是 kafka 自身的架构决定还有很多缺点，有些缺点甚至是致命的，可能会直接导致将被时代吞没，比如：

- i、**扩容成本高**，需要非常耗时的 rebalance 操作
- ii、**消费者新加入和退出会造成整个消费组 rebalance**
- iii、**Kafka 本身不善于存储**，本能借助 HDFS 这种分布式文件系统进行存储消息，只能接受 broker 自身的硬件存储资源去存储。所以在实际的生产环境中一般 kafka 只会存三天、五天、七天，最多一个月，但是对现在实时数仓来说，这在某些场景是不具备的。

```
 ┌─────────────────── Kafka 的优势 ───────────────────┐  ┌──────────────── Kafka 的劣势 ────────────────┐
 │ • 大数据生态群众基础强                               │  │ • 扩容成本高，需非常耗时的 rebalance            │
 │ • 吞吐量大、可用性高                                 │  │ • 消费者加入/退出 ⇒ 整个消费组 rebalance        │
 └─────────────────────────────────────────────────────┘  │ • 不擅长存储：只能用 broker 本地磁盘             │
                                                          │   （一般只存 3/5/7 天，最多 1 个月，           │
                                                          │    无法借助 HDFS 等分布式文件系统）             │
                                                          └──────────────────────────────────────────────┘
                    挑战者：Apache Pulsar（雅虎 2016 开源，企业级分布式消息系统）
                            Pravega（Dell EMC 开源分布式流存储，CNCF 沙盒项目）
```

**【面试追问链】**
- 追问1：Kafka 的扩容为什么贵？（扩容要搬 partition、走非常耗时的 rebalance；同理消费者新加入或退出也会让整个消费组 rebalance）
- 追问2：Kafka 为什么不能长期存数据？（它只能吃 broker 自身的本地磁盘，借不到 HDFS 这类分布式文件系统，所以生产上一般只留 3/5/7 天、最多 1 个月，实时数仓的回溯场景就不够用）
- 追问3：被谁冲击？（Apache Pulsar，雅虎 2016 年开源的企业级分布式消息系统；Pravega，Dell EMC 开源、CNCF 沙盒项目的分布式流存储系统）

---

### 🟡 熟悉 4：Kafka 为什么这么快（原文第 4 节）

**【一句话答案】**
写入侧靠"顺序写入 + MMFile"：每个 Partition 只追加不修改，绕开随机 I/O 的机械寻址；数据不实时落盘而是走操作系统 Page Cache（内存映射文件在 64 位系统可映射约 20G 数据文件），由 OS 适时同步到硬盘。读取侧靠 Zero Copy：传统模式要 4 次数据拷贝、4 次上下文切换和 2 次系统调用，Kafka 用 mmap/零拷贝让数据在内核空间直接从内核缓存区到 Socket 缓存区发往网卡，不必进用户空间。

**【展开讲解】**

**4.1 从生产者（写入数据）角度思考**

Kafka 会把收到的消息都写入到硬盘中，它绝对不会丢失数据。为了优化写入速度 Kafka 采用了两个技术：**顺序写入和 MMFile**。

**1 顺序写入**

因为硬盘是机械结构，每次读写都会寻址 -> 写入，其中寻址是一个 "机械动作"，它是最耗时的。所以硬盘最 "讨厌" 随机 I/O，最喜欢顺序 I/O。为了提高读写硬盘的速度，Kafka 就是使用顺序 I/O。

每一个 Partition 其实都是一个文件，收到消息后 Kafka 会把数据插入到文件末尾（虚框部分）。这种方法有一个缺陷——没有办法删除数据，所以 Kafka 是不会删除数据的，它会把所有的数据都保留下来，每个消费者（Consumer）对每个 Topic 都有一个 offset 用来表示读取到了第几条数据。

```
   Partition 文件（只追加，不修改）
 ┌────┬────┬────┬────┬────┬────┬────┬────┬┈┈┈┈┈┈┈┐
 │msg0│msg1│msg2│msg3│msg4│msg5│msg6│msg7│ 追加区 │
 └────┴────┴────┴────┴────┴────┴────┴────┴┈┈┈┈┈┈┈┘
   ▲                    ▲                    ▲
   │                    │                    │
 offset=0           Consumer offset       新消息写入末尾（顺序 I/O）

 随机 I/O（寻址 + 寻道 + 旋转）  ✘ 机械动作最耗时
 顺序 I/O（连续追加）            ✔ Kafka 采用，写盘速度大幅提升
 缺陷：无法删除中间数据 ⇒ Kafka 不删除，保留全部数据，靠 Consumer offset 定位
```

**2 MMFile(Memory Mapped Files)**

即便是顺序写入硬盘，硬盘的访问速度还是不可能追上内存。所以 Kafka 的数据并不是实时的写入硬盘，它充分利用了现代操作系统分页存储来利用内存提高 I/O 效率。

**Memory Mapped Files 被翻译成内存映射文件**，在 64 位操作系统中一般可以表示 20G 的数据文件，它的工作原理是直接利用操作系统的 Page 来实现文件到物理内存的直接映射。完成映射之后我们对物理内存的操作会被同步到硬盘上（操作系统在适当的时候）。

```
           MMFile（内存映射文件）示意图
 ┌──────────────────────── 内存 ────────────────────────┐
 │ ┌──────────────────────┐                  ┌──────────┐│
 │ │      PageCache        │  获取消息 ─────▶ │ Consumer ││
 │ └──────────┬───────────┘ ◀── 命中则直接返回 └──────────┘│
 └────────────┼───────────────────────────────────────────┘
              │ 未命中则磁盘读取 / 读取数据存入 PageCache
              ▼
 ┌──────────────────────── 磁盘 ────────────────────────┐
 │                   Partition 数据文件                    │
 └────────────────────────────────────────────────────────┘
   ▲
   │ 写：Producer 发送消息 → 写入 PageCache（同步到磁盘由 OS 适时完成）
   └─ 利用 OS 分页存储，64 位系统可映射约 20G 数据文件
```

**4.2 从消费者（读取数据）角度思考**

Kafka 使用 **Zero Copy** 技术，该技术可以直接从内核空间（DMA 的）到内核空间（Socket 的），然后发送网卡。**传统模式下，数据从网络传输到文件需要 4 次数据拷贝、4 次上下文切换和两次系统调用。** 如下图所示：

```
              传统模式（4 次数据拷贝 + 4 次上下文切换 + 2 次系统调用）

 用户空间                          ┌──────────────┐
                                   │   用户缓存    │
                                   └──▲───────┬───┘
                            CPU copy │       │ CPU copy
 ─────────────────────────────────────┼───────┼───────────  内核/用户边界
 内核空间   ┌──────────────┐           │       ▼  ┌──────────────┐
            │   内核缓存区  │───────────┴──────────│  Socket 缓存区 │
            └──────▲───────┘                      └───────┬──────┘
                   │ DMA copy                             │ DMA copy
 ──────────────────┼──────────────────────────────────────┼─────────  设备边界
 设备         ┌────┴────┐                            ┌────▼────┐
              │   磁盘   │                            │   网卡   │
              └─────────┘                            └─────────┘

  拷贝次数：DMA 磁盘→内核缓存、CPU 内核缓存→用户缓存、CPU 用户缓存→Socket、DMA Socket→网卡
```

为了减少上下文切换以及数据拷贝带来的性能开销，**Broker 在对 Producer 传来的网络数据进行持久化时使用了 mmap 技术**。通过这种技术手段，Broker 读取到 Socket Buffer 的网络数据，可以直接在内核空间完成落盘，没有必要将 Socket Buffer 的网络数据读取到应用进程缓冲区。

```
                     Broker 写入使用 mmap

 用户空间   ┌ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┐
            │           用户进程                      │
            │        ┌──────────────────┐  ┌ ─ ─ ─ ─ ┐│
            │        │  Application cache │  │ 略      ││
            │        └────────▲─────────┘  └ ─ ─ ─ ─ ┘│
            └ ─ ─ ─ ─ ─ ─ ─ ─ │ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
                                │ 映射
 ───────────────────────────────┼──────────────────────  内核/用户边界
 内核空间   ┌──────────────┐    │       ┌──────────────┐
            │   内核缓存区  │ ◀──┴────── │  Socket 缓存区 │
            └──────▲───────┘  CPU copy  └───────▲──────┘
                   │ DMA copy                  │ DMA copy
 ──────────────────┼───────────────────────────┼─────────  设备边界
 设备         ┌────┴────┐                  ┌────▼────┐
              │   磁盘   │                  │   网卡   │
              └─────────┘                  └─────────┘

 效果：Socket Buffer 的网络数据在内核空间直接完成落盘，无需读入应用进程缓冲区
```

**【面试追问链】**
- 追问1：Kafka 写盘快是靠"不落盘"吗？（不是，靠顺序 I/O 绕开机械寻址；再叠 MMFile 让数据先进 Page Cache，落盘由 OS 适时完成，64 位系统可映射约 20G 文件）
- 追问2：零拷贝到底省了什么？（传统模式 4 次数据拷贝、4 次上下文切换、2 次系统调用；Zero Copy 从内核空间（DMA）直接到内核空间（Socket）再发网卡，省掉进用户空间那两次 CPU copy）
- 追问3：Partition 只追加不删除，那数据怎么清？（顺序写无法删中间数据，所以 Kafka 不删、保留全部，读取靠 Consumer 对每个 Topic 的 offset 定位）

---

### 🟡 熟悉 5：高吞吐和低延迟的总结（原文第 5 节）

**【一句话答案】**
吞吐量是 Broker 端进程或 Client 端应用每秒能处理的字节数或消息数。要吞吐就"攒 + 压 + 不确认"：Broker 端调大 num.replica.fetchers（默认 1 个线程，不超过 CPU 核数）并调优 GC 避免 Full GC；Producer 端 batch.size 从 16KB 升到 512KB/1MB、linger.ms 10~100、compression.type=lz4/zstd、acks=0/1、retries=0、多线程共享时加 buffer.memory；Consumer 端多进程/多线程消费并把 fetch.min.bytes 调到 1KB 以上。要低延迟就反向：linger.ms=0、compression.type=none、acks=1（不要 all）、fetch.min.bytes=1，同时 num.replica.fetchers 仍调大以加快 Follower 拉取。

**【展开讲解】**

**5.1 高吞吐**

**Broker 端进程或 Client 端应用程序每秒能处理的字节数或消息数的能力我们叫做吞吐量。** 如下是 kafka 吞吐量优化

| 参数列表 |  |
| --- | --- |
| **Broker 端** | 适当增加 num.replica.fetchers 参数值，但不用超过 CPU 核数。 |
|  | 调优 GC 参数以避免经常性的 Full GC。 |
| **Producer 端** | 适当增加 batch.size 参数值，比如从默认的 16KB 增加到 512KB 或 1MB。 |
|  | 适当增加 linger.ms 参数值，比如 10～100。 |
|  | 设置 compression.type=lz4 或 zstd。 |
|  | 设置 acks=0 或 1。 |
|  | 设置 retries=0。 |
|  | 如果多线程共享同一个 Producer 实例，就增加 buffer.memory 参数值。 |
| **Consumer 端** | 采用多 Consumer 进程或线程同时消费数据。 |
|  | 增加 fetch.min.bytes 参数值，比如设置成 1KB 或更大。 |

```
                        吞吐量优化参数一览
 ┌───────────┬───────────────────────────────────────────────────────────────┐
 │ Broker端  │ num.replica.fetchers ↑（不超过 CPU 核数）                       │
 │           │ 调优 GC 参数，避免频繁 Full GC                                   │
 ├───────────┼───────────────────────────────────────────────────────────────┤
 │ Producer端│ batch.size ↑（16KB → 512KB/1MB）   linger.ms ↑（10~100）        │
 │           │ compression.type = lz4 / zstd      acks = 0 / 1                 │
 │           │ retries = 0                        buffer.memory ↑（多线程共享）│
 ├───────────┼───────────────────────────────────────────────────────────────┤
 │ Consumer端│ 多 Consumer 进程/线程并行消费        fetch.min.bytes ↑（≥1KB）     │
 └───────────┴───────────────────────────────────────────────────────────────┘
```

**Broker 端参数 num.replica.fetchers 表示的是 Follower 副本用多少个线程来同步拉取 Leader 的消息，默认使用 1 个线程。** 如果 Broker 端 CPU 资源很充足，不妨适当调大该参数值，加快 Follower 副本的同步速度。因为在实际生产环境中，配置了 acks=all 的 Producer 程序吞吐量被拖累的首要因素，就是副本同步性能。增加这个值后，可以看到 Producer 端程序的吞吐量增加。

**避免经常性的 Full GC**。目前不论是 CMS 收集器还是 G1 收集器，其 Full GC 采用的是 Stop The World 的单线程收集策略，非常慢，因此一定要避免。

在 Producer 端，如果要改善吞吐量，通常的标配是增加消息批次的大小以及批次缓存时间，即 **batch.size 和 linger.ms**。目前它们的默认值都偏小，特别是默认的 16KB 的消息批次大小一般都不适用于生产环境。假设你的消息体大小是 1KB，默认一个消息批次也就大约 16 条消息，显然太小了。我们还是希望 Producer 能一次性发送更多的消息。

除了这两个，最好把压缩算法也配置上，以减少网络 I/O 传输量，从而间接提升吞吐量。当前，和 Kafka 适配最好的两个压缩算法是 **lz4 和 zstd**。

**同时优化目标是吞吐量，最好不要设置 acks=all 以及开启重试。** 前者引入的副本同步时间通常都是吞吐量的瓶颈，而后者在执行过程中也会拉低 Producer 应用的吞吐量。

最后，如果多个线程中共享一个 Producer 实例，就可能会碰到缓冲区不够用的情形。倘若频繁地遭遇 **TimeoutException: Failed to allocate memory within the configured max blocking time** 这样的异常，那么我们就必须显式地增加 buffer.memory 参数值，确保缓冲区总是有空间可以申请的。

Consumer 端提升吞吐量的手段是有限的，可以利用多线程方案增加整体吞吐量，也可以增加 **fetch.min.bytes** 参数值。默认是 1 字节，表示只要 Kafka Broker 积累了 1 字节的数据，就可以返回给 Consumer 端，这实在是太小了。

**5.2 低延迟**

**Producer 端发送消息到 Broker 端持久化完成之间的时间间隔。这个指标也可以代表端到端的延时，也就是从 Producer 发送消息到 Consumer 成功消费该消息的总时长。**

| 参数列表 |  |
| --- | --- |
| **Broker 端** | 适当增加 num.replica.fetchers 值。 |
| **Producer 端** | 设置 linger.ms=0。 |
|  | 不启用压缩，即设置 compression.type=none。 |
|  | 设置 acks=1。 |
| **Consumer 端** | 设置 fetch.min.bytes=1 |

```
                        低延迟优化参数一览
 ┌───────────┬───────────────────────────────────────────────────────────────┐
 │ Broker端  │ num.replica.fetchers ↑（加快 Follower 拉取，减少处理延时）       │
 ├───────────┼───────────────────────────────────────────────────────────────┤
 │ Producer端│ linger.ms = 0（不等待，消息尽快发出）                            │
 │           │ compression.type = none（压缩耗 CPU，会增加发送延时）             │
 │           │ acks = 1（不要 acks=all，副本同步是延时首要来源）                │
 ├───────────┼───────────────────────────────────────────────────────────────┤
 │ Consumer端│ fetch.min.bytes = 1（Broker 有数据立即返回）                      │
 └───────────┴───────────────────────────────────────────────────────────────┘
```

在 Broker 端要增加 **num.replica.fetchers** 值以加快 Follower 副本的拉取速度，减少整个消息处理的延时。

在 Producer 端，我们希望消息尽快地被发送出去，因此不要有过多停留，所以必须设置 **linger.ms=0**，同时不要启用压缩。因为压缩操作本身要消耗 CPU 时间，会增加消息发送的延时。另外，最好不要设置 acks=all。Follower 副本同步往往是降低 Producer 端吞吐量和增加延时的首要原因。

在 Consumer 端保持 **fetch.min.bytes=1** 即可，也就是说，只要 Broker 端有能返回的数据，立即令其返回给 Consumer，缩短 Consumer 消费延时。

```
                    吞吐 vs 延迟：参数取向对比
 ┌──────────────────┬────────────────────────┬────────────────────────┐
 │ 参数              │ 追求吞吐量              │ 追求低延迟              │
 ├──────────────────┼────────────────────────┼────────────────────────┤
 │ batch.size       │ ↑（512KB / 1MB）        │ ↓                      │
 │ linger.ms        │ ↑（10~100）             │ 0                      │
 │ compression.type │ lz4 / zstd              │ none                   │
 │ acks             │ 0 / 1                   │ 1（避免 all）           │
 │ retries          │ 0                       │ —                      │
 │ buffer.memory    │ ↑（多线程共享时）        │ —                      │
 │ fetch.min.bytes  │ ↑（≥1KB）               │ 1                      │
 │ num.replica.fetchers │ ↑（≤CPU核数）       │ ↑（加快副本拉取）        │
 └──────────────────┴────────────────────────┴────────────────────────┘
```

**【面试追问链】**
- 追问1：吞吐和延迟是不是两个方向？（是，参数取向正好相反：吞吐要 batch.size↑、linger.ms 10~100、lz4/zstd、acks=0/1、retries=0、fetch.min.bytes≥1KB；低延迟要 linger.ms=0、compression.type=none、acks=1、fetch.min.bytes=1）
- 追问2：为什么 acks=all 是吞吐和延迟的共同瓶颈？（Follower 副本同步是 Producer 吞吐被拖累的首要因素，也是增加延时的首要原因；所以吞吐场景不设 all，延迟场景也只要 acks=1）
- 追问3：共享 Producer 时报 "Failed to allocate memory within the configured max blocking time" 怎么办？（频繁遇到就要显式调大 buffer.memory，保证缓冲区总有空间可申请）

---

## ✅ 自测清单

> 进度：0/5（✅ 0 / 🟨 0 / ⬜ 5）｜ 最近复习：— ｜ 待攻克：0

下表按原文第 1~5 节顺序排好，五条统一在熟悉档，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 生产者有哪些核心调优参数？各自的默认值、触发条件与生产实践是什么？ | 熟悉 | ⬜ | — | 未复习 |
| 2 | 消费者有哪些核心调优参数？fetch 类与心跳/poll 类参数分别怎么配？ | 熟悉 | ⬜ | — | 未复习 |
| 3 | Kafka 是完美主义者吗？它有哪些硬缺点、被谁挑战？ | 熟悉 | ⬜ | — | 未复习 |
| 4 | Kafka 为什么这么快？顺序写入、MMFile、Zero Copy 分别解决了什么？ | 熟悉 | ⬜ | — | 未复习 |
| 5 | 高吞吐和低延迟分别该怎么配参数？两者取向差在哪？ | 熟悉 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · `buffer.memory`、`max.block.ms` 与那次 TimeoutException

我们生产集群 Producer 的 `buffer.memory` 配的是 ____、`max.block.ms` 配的是 ____。那次告警的现象是日志里反复出现 `TimeoutException: Failed to allocate memory within the configured max blocking time`，触发场景是 ____（多线程共享同一个 Producer 实例 / 大促流量突增），最后把 ____ 调到了 ____ 才压住，调整后吞吐从 ____ 回到 ____。

#### 2026-12-13 · `batch.size` 与 `linger.ms` 的线上取值

我们实时链路的 `batch.size` 设的是 ____、`linger.ms` 设的是 ____，`compression.type` 用的是 ____（lz4 / zstd / none），`acks` 是 ____。当时在吞吐和时效之间纠结的点是 ____，压测出来的结论是 batch.size=____、linger.ms=____ 时 TPS 与端到端延迟最平衡，踩过的坑是 ____（例如 linger.ms 调大后下游看板延迟变大）。

#### 2026-12-13 · 消费者 rebalance 与 `max.poll.interval.ms`

那次消费组反复 rebalance 的现象是 ____（日志里看到 Preparing to rebalance / 消费位点回退），排查发现单次 poll 的处理耗时到了 ____，而 `max.poll.interval.ms` 是 ____、`max.poll.records` 是 ____、`heartbeat.interval.ms` 与 `session.timeout.ms` 分别是 ____ 与 ____。最后是调大了 ____ 还是减小了 ____，之后消费延迟稳定在 ____。另外我们 `max.partition.fetch.bytes` 设的是 ____，与 broker 的 `max.message.bytes` ____（是否满足前者 ≥ 后者）。

**面试回顾**

被问到 Kafka 性能调优时，我的开场是 ____，面试官接着追问了 ____，我没答好的点是 ____。

**关联对比**

我习惯把 Kafka 和 ____（Pulsar / RocketMQ / RabbitMQ）放在一起对比，性能取向上最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：10-00 Kafka学习重点思维导图
- **上游基础**：10-01 Kafka核心架构与原理
- **上游基础**：10-02 Kafka Producer生产者核心机制
- **上游基础**：10-03 Kafka Consumer消费者核心机制
- **被追问延伸**：10-04 Kafka消息可靠性保证
- **被追问延伸**：10-88 Kafka核心必背-80%面试速通
