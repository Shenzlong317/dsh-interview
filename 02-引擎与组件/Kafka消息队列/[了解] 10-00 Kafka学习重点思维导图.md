# [了解] 10-00 Kafka学习重点思维导图

## 📌 一句话总览

> 这篇是 Kafka 消息队列库的 00 号库概览：把一张 Kafka 学习思维导图按原版式整块搬进来，给出从文件目录、主题与分区、消费者、Broker 端、生产者、配置参数到控制器、时间轮的知识地图，并一一对应库内的 10-01~10-05 正文篇。
>
> 每个分支只给一句核心结论 + 原图 ASCII，看图就知道下一步该读哪一篇；全篇 10 个知识点均为了解级，用来定复习顺序、快速定位分支。
>
> 考察频率 ★★☆☆☆ ｜ 必背点数 0/10 ｜ 建议时长 10min

---

## 🗺️ 知识地图

```text
Kafka 学习重点思维导图（00 库概览）
├── 一、地图与骨架
│   ├── 全局结构总览：中心节点 Kafka 的七个一级分支（了解）
│   └── 一页速览：整张图压缩成一屏速记版（了解）
├── 二、存储与主题
│   ├── 文件目录：Log / LogSegment / 索引 / 零拷贝 / AR-ISR-LEO-HW（了解）
│   └── 主题与分区：建主题 / 副本分配 / 优先副本 / 分区重分配（了解）
├── 三、客户端与服务端
│   ├── 消费者：poll / 位移提交 / 再均衡四阶段（了解）← 高频追问
│   ├── Broker 端：分区 Leader 选举与副本集合（了解）
│   └── 生产者：ProducerRecord → RecordAccumulator → Sender（了解）
├── 四、参数速查
│   └── 配置参数：生产者与消费者关键参数默认值（了解）
└── 五、两个专题
    ├── 控制器 Controller：ZK 选举 / 职责 / 版本变化（了解）
    └── 时间轮 TimingWheel：tickMs × wheelSize = interval（了解）
```

---

## 📖 核心内容

### ⚪ 了解 1：全局结构总览：Kafka 思维导图的七个一级分支

**【核心结论】**
总览图以 Kafka 为中心节点，向外铺开文件目录、主题与分区、消费者、Broker 端、生产者、配置参数六个一级分支，另有控制器与时间轮两个专题分支。它是整份学习地图的骨架，后面 9 个小节就是把每个分支逐层展开。

```
                                        ┌──────────────────────────────────────────────┐
                                        │                    Kafka                     │
                                        └──────────────────────────────────────────────┘
                                                      │
   ┌──────────────┬──────────────┬────────────────────┼────────────────────┬──────────────┬──────────────┐
   │              │              │                    │                    │              │              │
┌──┴───┐    ┌─────┴──────┐  ┌────┴─────┐     ┌────────┴──────┐     ┌───────┴────┐  ┌──────┴──────┐  ┌────┴─────┐
│文件目录│    │ 主题与分区  │  │  消费者   │     │   Broker 端   │     │   生产者   │  │  配置参数   │  │ 时间轮    │
└──┬───┘    └─────┬──────┘  └────┬─────┘     └────────┬──────┘     └───────┬────┘  └──────┬──────┘  └────┬─────┘
   │              │              │                    │                    │              │              │
   ├ 日志关系图    ├ 关系图       ├ 关键数据结构        ├ 控制器（专题）      ├ 整体架构      ├ 生产者关键参数 │ 结构
   ├ 文件结构      ├ 主题         ├ 订阅主题           ├ 分区 Leader 选举    │  └ 组件        ├ 消费者关键参数 │ 构成
   ├ 日志分段      │  ├ 创建主题  ├ 消费模式           └ 分区副本            │     ├ 拦截器    └ Broker 参数    └ 亮点
   ├ 索引文件      │  ├ ZK 节点   ├ 消费逻辑步骤 poll                        │     ├ 序列化器
   ├ 索引文件构造  │  └ 副本分配  ├ 提交消费位移        ┌──────────────────┐  │     ├ 分区器
   ├ 文件操作      ├ 分区管理     ├ 提交 offset         │ 控制器(Controller)│  │     └ 消息收集器
   ├ 磁盘 I/O      │  ├ 优先副本  ├ 指定位置消费        └──────────────────┘  ├ 网络连接
   ├ 零拷贝        │  ├ 分区重分配├ 再均衡                                  ├ 发送消息模式
   └ 关系图        │  └ 分区数    ├ 消费者协调器                              └ 客户端关键参数
                   └             ├ 组协调器
                                 ├ 再均衡的原理
                                 └ __consumer_offsets 分区
```

---

### ⚪ 了解 2：文件目录（原文第 1 节）

**【核心结论】**
一个分区对应一个日志（Log），Log 在物理上只是目录名为 `<topic>-<partition>` 的文件夹；Log 又被切成多个 LogSegment，每个 LogSegment 对应磁盘上的一个日志文件和两个索引文件（`.index`、`.timeindex`）。往下是稀疏索引构造、页缓存与三种磁盘 I/O 路径、零拷贝，最后用 AR / ISR / LEO / HW 的关系收口。

```
文件目录
├── 日志关系图
│   └── 一个分区对应一个日志（Log）
├── 文件结构
│   ├── Log 在物理上只以文件夹的形式存储
│   │   └── 目录格式为 <topic>-<partition> 的文件夹
│   └── 日志分段（LogSegment）
│       ├── 作用
│       │   ├── 为了防止 Log 过大，会拆分成一个个 LogSegment
│       │   └── 每个 LogSegment 对应于磁盘上的一个日志文件和两个索引文件
│       ├── LogSegment 都有一个基准偏移量 baseOffset，用来表示当前 LogSegment 中第一条消息的 offset
│       └── 索引文件
│           ├── 偏移量索引文件（以 ".index" 为文件后缀）
│           │   ├── 偏移量索引文件用来建立消息偏移量（offset）到物理地址之间的映射关系，方便快速定位消息所在的物理文件位置
│           │   ├── 稀疏索引通过 MappedByteBuffer 将索引文件映射到内存中，以加快索引的查询速度
│           │   └── 索引偏移量
│           │       ├── position：物理地址，也就是消息在日志分段文件中对应的物理位置，占用 4 个字节
│           │       └── relativeOffset：相对偏移量，表示消息相对于 baseOffset 的偏移量，占用 4 个字节，
│           │           当前索引文件的文件名即为 baseOffset 的值
│           │           └── offset - baseOffset = relativeOffset
│           └── 时间戳索引文件（以 ".timeindex" 为文件后缀）
│               ├── 时间戳索引文件则根据指定的时间戳（timestamp）来查找对应的偏移量信息
│               ├── 时间戳索引文件中包含若干时间戳索引项，每个追加的时间戳索引项中的 timestamp
│               │   必须大于之前追加的索引项的 timestamp，否则不予追加
│               └── 时间偏移量
│                   ├── timestamp：当前日志分段最大的时间戳
│                   └── relativeOffset：时间戳所对应的消息的相对偏移量
├── 索引文件构造方式
│   ├── Kafka 中的索引文件以稀疏索引（sparse index）的方式构造消息的索引，
│   │   它并不保证每个消息在索引文件中都有对应的索引项
│   └── 每当写入一定量（由 broker 端参数 log.index.interval.bytes 指定，默认值为 4096，即 4KB）的消息时，
│       偏移量索引文件和时间戳索引文件分别增加一个偏移量索引项和时间戳索引项，
│       增大或减小 log.index.interval.bytes 的值，对应地可以增加或缩小索引项的密度
├── 文件操作
│   ├── Log 中追加消息时是顺序写入的，只有最后一个 LogSegment 才能执行写入操作，
│   │   在此之前所有的 LogSegment 都不能写入数据
│   ├── 页缓存
│   │   └── 页缓存是操作系统实现的一种主要的磁盘缓存，以此用来减少对磁盘 I/O 的操作
│   ├── 磁盘 I/O（三种路径）
│   │   ├── 应用程序 buffer → C 库标准 IObuffer → 文件系统页缓存 → 通过具体文件系统到磁盘
│   │   │   └── 用户调用标准 C 库进行 I/O 操作
│   │   ├── 应用程序 buffer → 文件系统页缓存 → 通过具体文件系统到磁盘
│   │   │   └── 用户调用文件 I/O
│   │   ├── 绕过页缓存直接读写磁盘
│   │   │   └── 用户打开文件时使用 O_DIRECT
│   │   └── 绕过系统 cache 与文件系统直接写磁盘
│   │       └── 用户使用类似 dd 工具，并使用 direct 参数
│   ├── 写操作
│   │   └── 用户调用 fwrite 把数据写入 C 库标准 IObuffer 后就返回，即写操作通常是异步操作；
│   │       数据写入 C 库标准 IObuffer 后，不会立即刷新到磁盘，会将多次小数据量相邻写操作先缓存起来合并，
│   │       最终调用 write 函数一次性写入（或者将大块数据分解多次 write 调用）页缓存；
│   │       数据到达页缓存后也不会立即刷新到磁盘，内核有 pdflush 线程在不断地检测脏页，
│   │       判断是否要写回到磁盘，如果是则发起磁盘 I/O 请求
│   └── 读操作
│       └── 用户调用 fread 到 C 库标准 IObuffer 中读取数据，如果成功则返回，否则继续：
│           到页缓存中读取数据，如果成功则返回，否则继续：发起 I/O 请求，
│           读取数据后缓存 buffer 和 C 库标准 IObuffer 并返回。可以看出，该操作是同步请求
├── 零拷贝
│   ├── 定义
│   │   └── 所谓的零拷贝是指将数据直接从磁盘文件复制到网卡设备中，而不需要经由应用程序之手
│   ├── 非零拷贝（read + write）
│   │   ├── 操作过程
│   │   │   ├── 调用 read() 时，文件 A 中的内容被复制到了内核模式下的 Read Buffer 中
│   │   │   ├── CPU 控制将内核模式数据复制到用户模式下
│   │   │   ├── 调用 write() 时，将用户模式下的内容复制到内核模式下的 Socket Buffer 中
│   │   │   └── 将内核模式下的 Socket Buffer 的数据复制到网卡设备中传送
│   │   └── 缺点
│   │       └── 从上面的过程可以看出，数据平白无故地从内核模式到用户模式"走"了一圈，
│   │           浪费了 2 次复制过程
│   └── 零拷贝（DMA）
│       ├── 操作过程
│       │   ├── 零拷贝技术通过 DMA（Direct Memory Access）技术将文件内容复制到内核模式下的 Read Buffer 中
│       │   ├── 不过没有数据被复制到 Socket Buffer，相反只有包含数据的位置和长度的信息的文件描述符
│       │   │   被加到 Socket Buffer 中
│       │   └── DMA 引擎直接将数据从内核模式中传递到网卡设备（协议引擎）
│       └── 结论
│           └── 这里数据只经历了 2 次复制就从磁盘中传送出去了，并且上下文切换也变成了 2 次。
│               零拷贝是针对内核模式而言的，数据在内核模式下实现了零拷贝
└── 关系图（AR / ISR / LEO / HW）
    ├── 分区中的所有副本统称为 AR
    ├── 而 ISR 是指与 leader 副本保持同步状态的副本集合，当然 leader 副本本身也是这个集合中的一员
    └── LEO 标识每个分区中最后一条消息的下一个位置，分区的每个副本都有自己的 LEO，
        ISR 中最小的 LEO 即为 HW，俗称高水位，消费者只能拉取到 HW 之前的消息
```

---

### ⚪ 了解 3：主题与分区（原文第 2 节）

**【核心结论】**
这一分支讲 Topic 从创建到分区管理：`auto.create.topics.enable` 的自动建主题行为、更推荐的 `kafka-topics.sh`、ZK 的 `/brokers/topics/` 节点记录分区副本分配方案，随后是副本分配算法（`firstReplicaIndex` / `nextReplicaShift`）、优先副本选举与分区重分配、分区数只增不减的判断。末尾汇总了 `num.partitions` 与 `default.replication.factor` 两个 broker 端参数。

```
主题与分区
├── 关系图
│   ├── 分区中的所有副本统称为 AR
│   ├── ISR 是指与 leader 副本保持同步状态的副本集合，leader 副本本身也是这个集合中的一员
│   └── LEO 标识每个分区中最后一条消息的下一个位置，分区的每个副本都有自己的 LEO，
│       ISR 中最小的 LEO 即为 HW（高水位），消费者只能拉取到 HW 之前的消息
├── 主题
│   ├── 创建主题
│   │   ├── auto.create.topics.enable
│   │   │   ├── 默认 true，那么当生产者向一个尚未创建的主题发送消息时，
│   │   │   │   会自动创建一个分区数为 num.partitions（默认值为 1）、
│   │   │   │   副本因子为 default.replication.factor（默认值为 1）的主题 ⇒ broker 端参数
│   │   │   └── 很多时候，这种自动创建主题的行为都是非预期的。除非有特殊应用需求，
│   │   │       否则不建议将 auto.create.topics.enable 参数设置为 true，这个参数会增加主题的管理与维护的难度
│   │   ├── 更加推荐也更加通用的方式是通过 kafka-topics.sh 脚本来创建主题
│   │   └── ZK 节点
│   │       └── 当创建一个主题时会在 ZooKeeper 的 /brokers/topics/ 目录下创建一个同名的实节点，
│   │           该节点中记录了该主题的分区副本分配方案
│   └── 分区副本的分配
│       ├── 每个副本（或者更确切地说应该是日志，副本与日志一一对应）才真正对应了一个命名形式如
│       │   <topic>-<partition> 的文件夹
│       ├── 该方法首先创建一个可变的 Map 用来存放该方法将要返回的结果，
│       │   即分区 partition 和分配副本的映射关系
│       ├── firstReplicaIndex = (currentPartitionId + startIndex) % brokerArray.length = (0+2) % 3 = 2
│       ├── 由于 fixedStartIndex 为 -1，所以 startIndex 是一个随机数，用来计算一个起始分配的 brokerId，
│       │   同时又因为 startPartitionId 为 -1，所以 currentPartitionId 的值为 0，
│       │   可见默认情况下创建主题时总是从编号为 0 的分区依次轮询进行分配
│       ├── 第二个副本
│       │   └── replicaIndex(2, nextReplicaShift+1, 0, 3) = replicaIndex(2, 2, 0, 3)
│       │       = (2 + (1 + (2+0) % (3-1))) % 3 = 0
│       ├── replicaIndex(firstReplicaIndex, nextReplicaShift + j, brokerArray.length)
│       │   = replicaIndex(2, nextReplicaShift + 1, 0, 3) = ?
│       └── nextReplicaShift 表示下一次副本分配相对于前一次分配的位移量
├── 分区管理
│   ├── Kafka 不支持减少分区
│   ├── 优先副本的选举
│   │   ├── 分区使用多副本机制来提升可靠性，但只有 leader 副本对外提供读写服务，
│   │   │   而 follower 副本只负责在内部进行消息的同步
│   │   ├── 如果一个分区的 leader 副本不可用，那么就意味着整个分区变得不可用，
│   │   │   此时就需要 Kafka 从剩余的 follower 副本中挑选一个新的 leader 副本来继续对外提供服务
│   │   └── 所谓的优先副本的选举是指通过一定的方式促使优先副本选举为 leader 副本，
│   │       以此来促进集群的负载均衡，这一行为也可以称为"分区平衡"
│   ├── 分区重分配
│   │   ├── 当集群中的一个节点突然宕机下线时，如果节点上的分区是单副本的，
│   │   │   那么这些分区就变得不可用了，在节点恢复前，相应的数据也就处于丢失状态
│   │   └── 如果节点上的分区是多副本的，那么位于这个节点上的 leader 副本的角色会转交到集群的其他 follower 副本中
│   └── 如何选择合适的分区数
│       └── 从吞吐量方面考虑，增加合适的分区数可以在一定程度上提升整体吞吐量，
│           但超过对应的阈值之后吞吐量不升反降
└── broker 端参数
    ├── num.partitions —— 默认分区数，默认 1
    └── default.replication.factor —— 副本因子，默认 1
```

---

### ⚪ 了解 4：消费者（原文第 3 节）

**【核心结论】**
消费者分支围绕 `poll()` 展开：ConsumerRecord / ConsumerRecords 等关键数据结构、`subscribe()` 与 `assign()` 两种订阅方式、消费位移提交（提交的是 x+1、自动提交默认 5 秒、commitSync / commitAsync）。再往下是再均衡的成因与重复消费、消费者协调器与组协调器、再均衡四阶段 FIND_COORDINATOR → JOIN_GROUP → SYNC_GROUP → HEARTBEAT，以及 `__consumer_offsets` 的分区数。

```
消费者
├── 关键数据结构
│   ├── 同一个 topic 同一个分区只能被同一个消费者组里的一个消费者进行消费
│   ├── ConsumerRecord
│   │   └── topic、partition、timestamp 等字段
│   ├── ConsumerRecords
│   │   └── 根据 TopicPartition 获取 ConsumerRecord 消息
│   │       └── records（TopicPartition）
│   └── committedOffset = lastConsumedOffset + 1
├── 订阅主题
│   ├── subscribe() 方法订阅主题
│   │   ├── 配置消费者客户端参数及创建相应的消费者实例
│   │   ├── 具有消费者自动再均衡的功能，在多个消费者的情况下
│   │   │   可以根据分区分配策略来自动分配各个消费者与分区的关系
│   │   ├── 如果前后两次订阅了不同的主题，那么消费者以最后一次的为准
│   │   ├── 在之后的进程中，如果有人又创建了新的主题，并且主题的名字与正则表达式相匹配，
│   │   │   那么这个消费者就可以消费到新添加的主题中的消息
│   │   ├── subscribe(Collection)
│   │   └── subscribe(Pattern)
│   └── assign(Collection) 指定分区
│       └── 指定分区的订阅方式
├── 消费模式
│   ├── 推模式是服务端主动将消息推送给消费者
│   └── 拉模式是消费者主动向服务端发起请求来拉取消息
├── 消费逻辑步骤 poll()
│   ├── 拉取消息并消费
│   │   └── 返回值类型是 ConsumerRecords，它用来表示一次拉取操作所获得的消息集，
│   │       内部包含了若干个 ConsumerRecord
│   ├── 定义
│   │   ├── 对于 Kafka 中的分区而言，它的每条消息都有唯一的 offset，用来表示消息在分区中对应的位置
│   │   └── 对于消费者而言，它也有一个 offset 的概念，消费者使用 offset 来表示消费到分区中某个消息所在的位置
│   └── 消费位移提交（提交消费位移 / 提交 offset）
│       ├── 储存
│       │   ├── 在旧消费者中，消费位移是存储在 ZooKeeper 中的
│       │   └── 在新消费者客户端中，消费位移存储在 Kafka 内部的主题 __consumer_offsets 中
│       ├── offset 计算
│       │   ├── 需要明确的是，当前消费者需要提交的 offset 数值并不是 x，而是 x+1
│       │   └── 并且下一次要拉取的消息的起始偏移量 position 也为 x+1 开始拉取消息
│       └── 提交 offset
│           ├── 自动提交
│           │   └── 定期提交，这个定期的周期时间由客户端参数 auto.commit.interval.ms 配置，
│           │       默认值为 5 秒，此参数生效的前提是 enable.auto.commit 参数为 true
│           ├── 手动提交
│           │   ├── commitSync()：如果发生不可恢复的错误（Unrecoverable Error），
│           │   │   它就会阻塞消费者线程直至位移提交完成
│           │   ├── 通过带参数的方法，可以指定提交某个分区的 offset
│           │   └── commitAsync()
│           └── 关闭消费者实例
├── 指定位置消费
│   └── auto.offset.reset
│       ├── "latest"，表示从分区末尾开始消费消息
│       └── "earliest"，那么消费者会从起始处，也就是 0 开始消费
├── 再均衡
│   ├── 再均衡是指分区的所属权从一个消费者转移到另一消费者的行为，
│   │   它为消费组具备高可用性和伸缩性提供保障，使我们既方便又安全地删除消费组内的消费者
│   │   或往消费组内添加消费者
│   ├── 产生问题
│   │   └── 不过在再均衡发生期间，消费组内的消费者是无法读取消息的
│   ├── 消费者消费完某个分区中的一部分消息时还没有来得及提交消费位移就发生了再均衡操作，
│   │   之后这个分区又被分配给了消费组内的另一个消费者，原来被消费完的那部分消息又被重新消费一遍，
│   │   也就是发生了重复消费
│   └── ConsumerRebalanceListener（再均衡监听器）
├── 消费者协调器（ConsumerCoordinator）
│   ├── 旧版本用 ZK 实现
│   │   ├── 所谓的羊群效应是指 ZooKeeper 中一个被监听的节点变化，大量的 Watcher 通知被发送到客户端，
│   │   │   导致在通知期间的其他操作延迟，也有可能发生类似死锁的情况（Herd Effect）
│   │   └── 消费者进行再均衡操作时每个消费者都与 ZooKeeper 进行通信以判断消费者或 broker 变化的情况，
│   │       由于 ZooKeeper 本身的特性，可能导致在同一时刻各个消费者获取的状态不一致，
│   │       这样会导致异常问题发生（脑裂问题 Split Brain）
│   └── 新版
│       └── 新版的消费者客户端对此进行了重新设计，将全部消费组分成多个子集，
│           每个消费组的子集在服务端对应一个 GroupCoordinator 对其进行管理
├── 组协调器（GroupCoordinator）
│   └── GroupCoordinator 是 Kafka 服务端中用于管理消费组的组件
└── 再均衡的原理
    ├── 第一阶段（FIND_COORDINATOR）
    │   ├── 消费者需要确定它所属的消费组对应的 GroupCoordinator 所在的 broker，
    │   │   并创建与该 broker 相互通信的网络连接
    │   ├── 如果消费者已经保存了与消费组对应的 GroupCoordinator 节点的信息，并且与它之间的网络连接是正常的，
    │   │   那么就可以进入第二阶段
    │   └── 否则，就需要向集群中负载最小的节点发送 FindCoordinatorRequest 请求来查找对应的 GroupCoordinator
    │       ├── 找到对应的 __consumer_offsets 中的分区之后，
    │       │   再寻找此分区 leader 副本所在的 broker 节点，该 broker 节点即为这个 groupId 所对应的 GroupCoordinator 节点
    │       └── 让此 broker 节点既扮演 GroupCoordinator 的角色，又扮演保存分区分配方案和组内消费者位移的角色，
    │           这样可以省去很多不必要的中间轮转所带来的开销
    ├── 第二阶段（JOIN_GROUP）
    │   ├── 在成功找到消费组所对应的 GroupCoordinator 之后就进入加入消费组的阶段，
    │   │   在此阶段的消费者会向 GroupCoordinator 发送 JoinGroupRequest 请求，并处理响应
    │   ├── 消费者在发送 joinGroupRequest 请求之后会阻塞等待 Kafka 服务端的响应，
    │   │   服务端在收到 joinGroupRequest 请求后会交由 GroupCoordinator 来进行处理
    │   ├── JoinGroupRequest 关键字段
    │   │   ├── group_id 就是消费组的 id，通常也表示为 groupId
    │   │   ├── session.timeout 对应消费端参数 session.timeout.ms，默认值为 10000，即 10 秒
    │   │   ├── rebalance_timeout（最长等待时间）对应消费端参数 max.poll.interval.ms，
    │   │   │   默认值为 300000，即 5 分钟；表示当消费组再平衡的时候，
    │   │   │   GroupCoordinator 等待各个消费者重新加入的最长等待时间
    │   │   ├── member_id 表示 GroupCoordinator 分配给消费者的标识
    │   │   │   └── 消费者第一次发送 joinGroupRequest 请求的时候此字段设置为 null
    │   │   └── protocol_type 表示消费组实现的协议，对于消费者而言此字段值为 "consumer"
    │   ├── 选举消费组的 leader
    │   │   └── 这个分区分配的选举并非由 leader 消费者决定，而是根据消费组内的各个消费者投票来决定的
    │   └── 交互流程
    │       ├── 收集各个消费者支持的所有分配策略，组成候选集 candidates
    │       ├── 每个消费者从候选集 candidates 中找出第一个自身支持的策略，为这个策略投上一票
    │       ├── 计算候选集中各个策略的选票数，选票数最多的策略即为当前消费组的分配策略
    │       └── 最终选举的分配策略基本上可以看作被各个消费者支持的最多的策略
    ├── 第三阶段（SYNC_GROUP）
    │   ├── Kafka 服务端就要发送 JoinGroupResponse 响应给各个消费者，
    │   │   leader 消费者和其他普通消费者收到的响应内容并不相同
    │   │   └── 而只有 leader 消费者的 JoinGroupResponse 中的 members 包含有效数据（数组类型，含各成员信息）
    │   ├── leader 消费者根据在第二阶段中选举出来的分区分配策略来实施具体的分区分配，
    │   │   在此之后需要将分配的方案同步给各个消费者
    │   ├── 此时 leader 消费者并不是直接和其余的普通消费者同步分配方案，
    │   │   而是通过 GroupCoordinator 这个"中间人"来负责转发同步分配方案的
    │   ├── 同步阶段，各个消费者会向 GroupCoordinator 发送 SyncGroupRequest 请求来同步分配方案
    │   └── 消费组元数据信息（GroupMetadata）
    │       └── 我们知道消费者客户端提交的消费位移会保存在 Kafka 的 __consumer_offsets 主题中，
    │           这里也一样，只不过保存的是消费组的元数据信息
    ├── 第四阶段（HEARTBEAT）
    │   ├── 进入这个阶段之后，消费组中的所有消费者就会处于正常工作状态
    │   ├── 心跳线程是一个独立的线程，可以在轮询消息的空档发送心跳
    │   ├── 只要消费者以正常的时间间隔发送心跳，就被认为是活跃的，说明它还在读取分区中的消息
    │   │   └── 心跳间隔由 heartbeat.interval.ms 指定，默认值为 3000，即 3 秒，
    │   │       这个参数必须比 session.timeout.ms 配置的值要小，一般情况下
    │   │       heartbeat.interval.ms 的配置值不能超过 session.timeout.ms 配置值的 1/3
    │   ├── 如果一个消费者发生崩溃，并停止读取消息，那么 GroupCoordinator 会等待一小段时间，
    │   │   确认这个消费者死亡之后才会触发再均衡
    │   └── 如果此超时时间期满之前 poll() 没有调用，则消费者被视为失败，
    │       并且分组将重新平衡，以便将分区重新分配给别的成员
    └── __consumer_offsets 的分区
        ├── 分区个数，这个可以通过 broker 端参数 offsets.topic.num.partitions 来配置，默认值为 50
        └── 消费者 groupId 最终的分区分配方案及组内消费者所提交的消费位移信息都会发送给此分区
            leader 副本所在的 broker 节点
```

---

### ⚪ 了解 5：Broker 端（原文第 4 节）

**【核心结论】**
Broker 端分支只讲两件事：分区 Leader 选举的依据（按 AR 顺序找第一个存活且位于 ISR 中的副本），以及副本集合关系 AR = ISR + OSR。控制器在本节只留一个指针，指向第 7 节的专题。

```
Broker 端
├── 控制器（Controller）            → 专题详见第 7 节
├── 分区 Leader 选举
│   ├── 创建分区或分区上线的时候都需要执行 leader 的选举动作
│   ├── 分区 Leader 选举主要依据 AR 顺序
│   └── 当分区 leader 副本出现故障时，从 AR 集合中按顺序找到第一个存活的副本，
│       并且这个副本在 ISR 集合中
└── 分区副本
    └── AR = ISR + OSR
        └── 这种策略的基本思路是按照 AR 集合中副本的顺序查找第一个存活的副本，
            并且这个副本在 ISR 集合中
```

---

### ⚪ 了解 6：生产者（原文第 5 节）

**【核心结论】**
生产者分支从 ProducerRecord 出发，串起拦截器、序列化器、分区器（默认 DefaultPartitioner，key 非空走 MurmurHash2、key 为空轮询）、RecordAccumulator（`Deque<ProducerBatch>`、BufferPool、`buffer.memory`、`batch.size`）与 Sender 线程（InFlightRequests ≤ 5、leastLoadedNode、元数据更新），最后是发后即忘 / 同步 / 异步三种发送消息模式。

```
生产者
├── 整体架构
│   ├── 组件
│   │   ├── ProducerRecord（发送的消息结构）
│   │   │   ├── 关键数据结构：topic、partition、keySerializer、valueSerializer、head、data
│   │   │   ├── 指定了 partition 字段，那么就不需要分区器的作用，
│   │   │   │   因为 partition 代表的就是所要发往的分区号
│   │   │   └── ProducerRecord 会被包含在 ProducerBatch 中，这样可以使字节的使用更加紧凑
│   │   ├── Interceptor（拦截器）
│   │   ├── Serializer（序列化器）
│   │   ├── Partitioner（分区器）—— 默认分区器 DefaultPartitioner
│   │   │   ├── 如果 key 不为 null，那么默认的分区器会对 key 进行哈希，
│   │   │   │   最终根据得到的哈希值来计算分区号，拥有相同 key 的消息会被写入同一个分区
│   │   │   │   └── 采用 MurmurHash2 算法，具备高运算性能及低碰撞率
│   │   │   └── 如果 key 为 null，那么消息将会以轮询的方式发往主题内的各个可用分区
│   │   └── RecordAccumulator（消息收集器）
│   │       ├── 主要用来缓存消息以便 Sender 线程可以批量发送，进而减少网络传输的资源消耗以提升性能
│   │       ├── BufferPool
│   │       │   ├── 它主要用来实现 ByteBuffer 的复用，以实现缓存的高效利用
│   │       │   └── 不过 BufferPool 只针对特定大小的 ByteBuffer 进行管理，
│   │       │       而其他大小的 ByteBuffer 不会缓存进 BufferPool 中，这个特定的大小
│   │       │       由 batch.size 参数来指定，默认值为 16384B，即 16KB
│   │       ├── 缓冲区大小
│   │       │   ├── 缓存的大小可以通过生产者客户端参数 buffer.memory 配置，默认值为 33554432B，即 32MB
│   │       │   └── 如果生产者发送消息的速度超过发送到服务器的速度，则会导致生产者空间不足，
│   │       │       这个时候 KafkaProducer 的 send() 方法调用要么被阻塞，要么抛出异常，
│   │       │       这个取决于参数 max.block.ms 的配置，此参数的默认值为 60000，即 60 秒
│   │       └── 关键数据结构
│   │           ├── 在 RecordAccumulator 的内部为每个分区都维护了一个双端队列，
│   │           │   队列中的内容就是 ProducerBatch，即 Deque<ProducerBatch>
│   │           ├── 当一条消息（ProducerRecord）流入 RecordAccumulator 时，
│   │           │   会先寻找与消息分区所对应的双端队列（如果没有则新建）
│   │           ├── 查看 ProducerBatch 中是否还可以写入这个 ProducerRecord，如果可以则写入，
│   │           │   如果不可以则需要创建一个新的 ProducerBatch
│   │           ├── 在新建 ProducerBatch 时评估这条消息的大小是否超过 batch.size 参数的大小，
│   │           │   如果不超过，那么就以 batch.size 参数的大小来创建 ProducerBatch，
│   │           │   这样在使用完这段内存区域之后，可以通过 BufferPool 的管理来进行复用
│   │           └── 如果超过，那么就以评估的大小来创建 ProducerBatch，这段内存区域不会被复用
│   ├── Sender 线程
│   │   ├── 关键数据结构
│   │   │   ├── InFlightRequests
│   │   │   │   ├── 请求在从 Sender 线程发往 Kafka 之前还会保存到 InFlightRequests 中，
│   │   │   │   │   InFlightRequests 保存对象的具体形式为 Map<NodeId, Deque<Request>>
│   │   │   │   ├── 它的主要作用是缓存了已经发出去但还没有收到响应的请求
│   │   │   │   │   （NodeId 是一个 String 类型，表示节点的 id 编号）
│   │   │   │   └── max.in.flight.requests.per.connection（默认 5）
│   │   │   │       └── 每个连接最多只能缓存 5 个未响应的请求，超过该数值之后就不能再向这个连接发送更多的请求了，
│   │   │   │           除非有缓存的请求收到了响应（Response）
│   │   │   └── leastLoadedNode
│   │   │       ├── 这里的负载最小是通过每个 Node 在 InFlightRequests 中还未确认的请求决定的，
│   │   │       │   未确认的请求越多则认为负载越大
│   │   │       └── 选择 leastLoadedNode 发送请求可以使它能够尽快发出，
│   │   │           避免因网络拥塞等异常而影响整体的进度
│   │   ├── 负责从 RecordAccumulator 中获取消息并将其发送到 Kafka 中
│   │   └── 处理逻辑
│   │       ├── 更新元数据：当需要更新元数据时，会先挑选出 leastLoadedNode，
│   │       │   然后向这个 Node 发送 MetadataRequest 请求来获取具体的元数据信息
│   │       └── 封装发送的数据：Sender 从 RecordAccumulator 中获取消息之后，
│   │           会进一步将原本 <分区, Deque<ProducerBatch>> 的保存形式转成 <Node, List<ProducerBatch>> 的形式；
│   │           Sender 还会进一步封装成 <Node, Request> 的形式
│   │           └── Node（节点）
│   └── 网络连接
│       ├── broker 节点
│       │   └── bootstrap.servers 参数只需要配置部分 broker 节点的地址即可，不需要配置所有 broker 节点的地址
│       ├── 原因
│       │   └── 因为客户端可以自己发现其他 broker 节点的地址，这一过程也属于元数据相关的更新操作
│       ├── 元数据
│       │   └── Kafka 集群的元数据是指以集合体记录了集群中所有 broker 节点的信息，
│       │       这些主题有哪些分区，每个分区的 leader 副本分配在哪个节点上，
│       │       follower 副本分配在哪些节点上，哪些副本在 AR、ISR 等集合中，
│       │       集群中有哪些节点，控制器节点又是哪一个等信息
│       └── 更新逻辑
│           ├── 当客户端中没有需要使用的元数据信息时，比如没有指定的主题信息，
│           │   或者超过 metadata.max.age.ms 时间没有更新元数据都会引起元数据的更新操作
│           │   ├── 客户端参数 metadata.max.age.ms 的默认值为 300000，即 5 分钟
│           │   └── 通过 Sender 线程封装 MetadataRequest 请求发送到 broker 节点，进行元数据更新
│           └── 节点 / 更新请求
└── 发送消息模式
    ├── 发后即忘（fire-and-forget）
    ├── 同步（sync）
    │   └── send() 方法返回 Future 对象
    └── 异步（async）
        └── send 方法增加 callback 回调方法
            └── KafkaProducer 就可以保证对应的 callback1 在 callback2 之前调用，
                也就是说，回调函数的调用也可以保证分区有序
```

---

### ⚪ 了解 7：配置参数（原文第 6 节）

**【核心结论】**
配置参数分支是一张默认值速查表：生产者侧是 acks（1 / 0 / -1）、`max.request.size`、retries 与 `retry.backoff.ms`、`max.in.flight.requests.per.connection`、`compression.type`、`linger.ms`、缓冲区四参数等；消费者侧是 `fetch.min.bytes`、`fetch.max.bytes`、`max.poll.records`、`isolation.level` 等。末尾把散落在其他分支的 Broker 端参数汇总成一行。

```
配置参数
├── 生产者 · 客户端关键参数
│   ├── acks
│   │   ├── acks=1（默认）
│   │   │   ├── 生产者发送消息之后，只要分区的 leader 副本成功写入消息，那么它就会收到来自服务端的成功响应
│   │   │   ├── 如果消息无法写入 leader 副本，比如在 leader 副本崩溃、重新选举新的 leader 副本的过程中，
│   │   │   │   那么生产者就会收到一个错误的响应，为了避免消息丢失，生产者可以选择重发消息
│   │   │   └── 如果消息写入 leader 副本并返回成功响应给生产者，且在被其他 follower 副本拉取之前
│   │   │       leader 副本崩溃，那么此时消息还是会丢失，因为新选举的 leader 副本中并没有这条对应的消息
│   │   ├── acks=0
│   │   │   ├── 生产者发送消息之后不需要等待任何服务端的响应
│   │   │   ├── 如果在消息从发送到写入 Kafka 的过程中出现某些异常，导致 Kafka 并没有收到这条消息，
│   │   │   │   那么生产者也无从得知，消息也就丢失了
│   │   │   └── 在其他配置环境相同的情况下，acks 设置为 0 可以达到最大的吞吐量
│   │   └── acks=-1 或 acks=all
│   │       ├── 生产者在消息发送之后，需要等待 ISR 中的所有副本都成功写入消息之后
│   │       │   才能够收到来自服务端的成功响应
│   │       ├── ISR 中可能只有 leader 副本，这样就退化成了 acks=1 的情况
│   │       └── 要获得更高的消息可靠性需要配合 min.insync.replicas 等参数的联动
│   ├── max.request.size
│   │   └── 这个参数用来限制生产者客户端能发送的消息的最大值，默认值为 1048576B，即 1MB
│   ├── retries 和 retry.backoff.ms
│   │   ├── retries 参数用来配置生产者重试的次数，默认值为 0，即在发生异常的时候不进行任何重试动作
│   │   ├── 消息在从生产者发出到成功写入服务器之前可能发生一些临时性的异常，
│   │   │   比如网络抖动、leader 副本的选举等，这种异常往往是可以自行恢复的，
│   │   │   生产者可以通过配置 retries 大于 0 的值，以此通过内部重试来恢复
│   │   │   而不是一味地将异常抛给生产者的应用程序
│   │   ├── 如果重试达到设定的次数，那么生产者就会放弃重试并返回异常
│   │   ├── retry.backoff.ms 的默认值为 100，它用来设定两次重试之间的时间间隔，避免无效的频繁重试
│   │   └── 在配置 retries 和 retry.backoff.ms 之前，最好先估算一下可能的异常恢复时间，
│   │       这样可以设定总的重试时间大于这个异常恢复时间，以此来避免生产者过早地放弃重试
│   ├── max.in.flight.requests.per.connection
│   │   ├── Kafka 可以保证同一个分区中的消息是有序的
│   │   ├── 在需要保证消息顺序的场合建议把参数配置为 1
│   │   └── acks 为非 0，并且该参数配置为大于 1 的值，那么就会出现错序的现象。
│   │       如果第一批次消息写入失败，而第二批次消息写入成功，
│   │       那么生产者会重试发送第一批次的消息，此时如果第一批次的消息写入成功，
│   │       那么这两个批次的消息就出现了错序
│   ├── compression.type
│   │   ├── 这个参数用来指定消息的压缩方式，默认值为 "none"，即默认情况下，消息不会被压缩
│   │   ├── 该参数还可以配置为 "gzip"、"snappy" 和 "lz4"。
│   │   │   对消息进行压缩可以极大地减少网络传输量、降低网络 I/O，从而提高整体的性能
│   │   └── 消息压缩是一种使用时间换空间的优化方式，如果对时延有一定的要求，则不推荐对消息进行压缩
│   ├── connections.max.idle.ms
│   │   └── 这个参数用来指定在多久之后关闭限制的连接，默认值是 540000（ms），即 9 分钟
│   ├── linger.ms
│   │   ├── 这个参数用来指定生产者发送 ProducerBatch 之前等待更多消息（ProducerRecord）
│   │   │   加入 ProducerBatch 的时间，默认值为 0
│   │   ├── 生产者客户端会在 ProducerBatch 被填满或等待时间超过 linger.ms 值时发送出去
│   │   └── 增大这个参数的值会增加消息的延迟，但是同时能提升一定的吞吐量
│   ├── request.timeout.ms
│   │   ├── 这个参数用来配置 Producer 等待请求响应的最长时间，默认值为 30000（ms）
│   │   └── 注意这个参数需要比 broker 端参数 replica.lag.time.max.ms 的值要大，
│   │       这样可以减少因客户端重试而引起的消息重复的概率
│   ├── 缓冲区
│   │   ├── send.buffer.bytes
│   │   │   ├── 这个参数用来设置 Socket 发送消息缓冲区（SO_SNDBUF）的大小，默认值为 131072（B），即 128KB
│   │   │   └── 与 receive.buffer.bytes 参数一样，如果设置为 -1，则使用操作系统的默认值
│   │   ├── receive.buffer.bytes
│   │   │   ├── 这个参数用来设置 Socket 接收消息缓冲区（SO_RCVBUF）的大小，默认值为 32768（B），即 32KB
│   │   │   └── 如果设置为 -1，则使用操作系统的默认值。
│   │   │       如果 Producer 与 Kafka 处于不同的机房，则可以适当地调大这个参数值
│   │   ├── buffer.memory
│   │   │   └── 默认 32MB，生产者客户端中用于缓存消息的缓冲区大小
│   │   └── batch.size
│   │       └── 默认 16kb，用于指定 ProducerBatch 可复用内存区域的大小
│   └── bootstrap.servers
├── 消费者 · 客户端关键参数
│   ├── group.id —— 消费者隶属的消费组的名称
│   ├── key.deserializer / value.serializer
│   ├── client.id
│   │   ├── 这个参数用来设定 KafkaConsumer 对应的客户端 id，默认值也为 ""
│   │   └── 如果客户端不设置，则 KafkaConsumer 会自动生成一个非空字符串，
│   │       内容形式如 "consumer-1"、"consumer-2"，即字符串 "consumer-" 与数字的拼接
│   ├── fetch.min.bytes
│   │   └── 该参数用来配置 Consumer 在一次拉取请求（调用 poll() 方法）中能从 Kafka 中拉取的最小数据量，默认值为 1（B）
│   ├── fetch.max.bytes
│   │   └── 该参数用来配置 Consumer 在一次拉取请求中从 Kafka 中拉取的最大数据量，
│   │       默认值为 52428800（B），也就是 50MB
│   ├── fetch.max.wait.ms
│   │   ├── fetch.max.wait.ms 参数用于指定 Kafka 的等待时间，默认值为 500（ms）
│   │   ├── 如果 Kafka 中没有足够多的消息而满足不了 fetch.min.bytes 参数的要求，
│   │   │   那么最终会等待 500ms
│   │   └── 这个参数的设定和 Consumer 与 Kafka 之间的延迟也有关系，
│   │       如果业务应用对延迟敏感，那么可以适当调小这个参数
│   ├── max.partition.fetch.bytes
│   │   └── 这个参数用来配置从每个分区里返回给 Consumer 的最大数据量，默认值为 1048576（B），即 1MB
│   ├── max.poll.records
│   │   └── 这个参数用来配置 Consumer 在一次拉取请求中拉取的最大消息数，默认值为 500（条）
│   ├── connections.max.idle.ms
│   │   └── 这个参数用来指定在多久之后关闭限制的连接，默认值是 540000（ms），即 9 分钟
│   ├── exclude.internal.topics
│   │   ├── Kafka 中有两个内部的主题：__consumer_offsets 和 __transaction_state。
│   │   │   exclude.internal.topics 用来指定 Kafka 中的内部主题是否可以向消费者公开，默认值为 true
│   │   └── 如果设置为 true，那么只能使用 subscribe(Collection) 的方式
│   │       而不能使用 subscribe(Pattern) 的方式来订阅内部主题，设置为 false 则没有这个限制
│   ├── receive.buffer.bytes
│   │   ├── 这个参数用来设置 Socket 接收消息缓冲区（SO_RCVBUF）的大小，默认值为 65536（B），即 64KB
│   │   └── 如果设置为 -1，则使用操作系统的默认值。
│   │       如果 Consumer 与 Kafka 处于不同的机房，则可以适当调大这个参数值
│   ├── send.buffer.bytes
│   │   ├── 这个参数用来设置 Socket 发送消息缓冲区（SO_SNDBUF）的大小，默认值为 131072（B），即 128KB
│   │   └── 与 receive.buffer.bytes 参数一样，如果设置为 -1，则使用操作系统的默认值
│   ├── request.timeout.ms
│   │   └── 这个参数用来配置 Consumer 等待请求响应的最长时间，默认值为 30000（ms）
│   ├── metadata.max.age.ms
│   │   ├── 这个参数用来配置元数据的过期时间，默认值为 300000（ms），即 5 分钟
│   │   └── 如果元数据在此参数所限定的时间范围内没有进行更新，则会被强制更新，
│   │       即使没有任何分区变化或有新的 broker 加入
│   ├── reconnect.backoff.ms
│   │   └── 这个参数用来配置尝试重新连接指定主机之前的等待时间（也称为退避时间），
│   │       避免频繁地连接主机，默认值为 50（ms）
│   ├── retry.backoff.ms
│   │   └── 这个参数用来配置尝试重新发送失败的请求到指定的主题分区之前的等待（退避）时间，
│   │       避免在某些故障情况下频繁地重复发送，默认值为 100（ms）
│   └── isolation.level
│       ├── 这个参数用来配置消费者的事务隔离级别
│       ├── 如果设置为 "read_committed"，那么消费者就会忽略事务未提交的消息，
│       │   即只能消费到 LSO（LastStableOffset）的位置
│       └── 默认情况下为 "read_uncommitted"，即可以消费到 HW（High Watermark）处的位置
└── （Broker 端参数散见于「主题与分区」「文件目录」「Broker 端」各分支）
    ├── num.partitions（默认 1）
    ├── default.replication.factor（默认 1）
    ├── auto.create.topics.enable（默认 true）
    ├── offsets.topic.num.partitions（__consumer_offsets 分区数，默认 50）
    ├── log.index.interval.bytes（默认 4096，即 4KB）
    └── replica.lag.time.max.ms（与 request.timeout.ms 联动）
```

---

### ⚪ 了解 8：专题：控制器（Controller）（原文第 7 节）

**【核心结论】**
控制器专题讲 KafkaController：集群中一个 broker 被选为控制器，负责管理所有分区与副本状态；选举依赖 ZooKeeper 的 `/controller` 临时节点与 `/controller_epoch` 持久节点（纪元从 1 开始，每次更换控制器加 1）。职责是为分区、主题、broker 的各类变化注册对应的 Handler，此外还有版本变化、controller 变化、优雅关闭与分区 leader 选举策略。

```
控制器（Controller）
├── 架构图
│   └── Kafka 集群中会有一个或多个 broker，其中有一个 broker 会被选举为控制器（Kafka Controller），
│       它负责管理整个集群中所有分区和副本的状态
├── 作用
│   ├── 当某个分区的 leader 副本出现故障时，由控制器负责为该分区选举新的 leader 副本
│   ├── 当检测到某个分区的 ISR 集合发生变化时，由控制器负责通知所有 broker 更新其元数据信息
│   └── 当使用 kafka-topics.sh 脚本为某个 topic 增加分区数量时，同样还是由控制器负责分区的重新分配
├── 选举逻辑
│   ├── Kafka 中的控制器选举工作依赖于 ZooKeeper，
│   │   成功竞选为控制器的 broker 会在 ZooKeeper 中创建 /controller 这个临时（EPHEMERAL）节点
│   └── /controller_epoch 节点
│       ├── 这个节点是持久（PERSISTENT）节点
│       ├── 节点中存放的是一个整型的 controller_epoch 值，controller_epoch 用于记录控制器发生变更的次数，
│       │   即记录当前的控制器是第几代控制器，我们也可以称之为"控制器的纪元"
│       └── controller_epoch 的初始值为 1，即集群中第一个控制器的纪元为 1，
│           当控制器发生变更时，每选出一个新的控制器就将该字段值加 1
├── 职责
│   ├── 监听分区相关的变化
│   │   ├── 为 ZooKeeper 中的 /admin/reassign_partitions 节点注册 PartitionReassignmentHandler，
│   │   │   用来处理分区重分配的动作
│   │   ├── 为 ZooKeeper 中的 /isr_change_notification 节点注册 IsrChangeNotificationHandler，
│   │   │   用来处理 ISR 集合变更的动作
│   │   └── 为 ZooKeeper 中的 /admin/preferred-replica-election 节点添加 PreferredReplicaElectionHandler，
│   │       用来处理优先副本的选举动作
│   ├── 监听主题相关的变化
│   │   ├── 为 ZooKeeper 中的 /brokers/topics 节点添加 TopicChangeHandler，用来处理主题增减的变化
│   │   └── 为 ZooKeeper 中的 /admin/delete_topics 节点添加 TopicDeletionHandler，用来处理删除主题的动作
│   ├── 监听 broker 相关的变化
│   │   └── 为 ZooKeeper 中的 /brokers/ids 节点添加 BrokerChangeHandler，用来处理 broker 增减的变化
│   ├── 从 ZooKeeper 中读取获取当前所有与主题、分区及 broker 有关的信息并进行相应的管理
│   │   └── 对所有主题对应的 ZooKeeper 的 /brokers/topics/<topic> 节点添加
│   │       PartitionModificationsHandler，用来监听主题中的分区分配变化
│   ├── 启动并管理分区状态机和副本状态机
│   └── 更新集群的元数据信息
│       └── 如果参数 auto.leader.rebalance.enable 设置为 true，
│           则还会开启一个名为 "auto-leader-rebalance-task" 的定时任务来负责维护分区的优先副本的均衡
├── 版本变化
│   ├── 旧版本
│   │   ├── 并没有采用 KafkaController 这样一个概念来对分区和副本的状态进行管理，
│   │   │   而是依赖于 ZooKeeper，每个 broker 都会在 ZooKeeper 上为分区和副本注册大量的监听器（Watcher）
│   │   └── 当分区或副本状态变化时，会唤醒很多不必要的监听器，
│   │       这种严重依赖 ZooKeeper 的设计会有脑裂、羊群效应，以及造成 ZooKeeper 过载的隐患
│   │       （旧版的消费者客户端存在同样的问题）
│   └── 新版
│       └── 在新版的设计中，只有 KafkaController 在 ZooKeeper 上注册相应的监听器，
│           其他的 broker 极少需要再监听 ZooKeeper 中的变化，这样省去了很多不必要的麻烦。
│           不过每个 broker 还是会对 /controller 节点添加监听器，
│           以此来监听此节点的数据变化（ControllerChangeHandler）
├── controller 变化
│   ├── 当 /controller 节点的数据发生变化时，每个 broker 都会更新自身内存中保存的 activeControllerId
│   └── 如果 broker 在数据变更前是控制器，在数据变更后自身的 brokerId 值与新的 activeControllerId 值不一致，
│       那么就需要"退位"，关闭相应的资源，比如关闭状态机、注销相应的监听器等
├── 优雅关闭
│   ├── 使用 ControlledShutdown 的方式关闭 Kafka
│   │   └── 可以让消息完全同步到磁盘上，在服务下次重新上线时不需要进行日志的恢复操作
│   └── ControllerShutdown 在关闭服务之前，会对其上的 leader 副本进行迁移，
│       这样就可以减少分区的不可用时间
│       └── 如果这些分区的副本数大于 1 且 leader 副本位于待关闭 broker 上，
│           那么需要实施 leader 副本的迁移及新的 ISR 的变更
└── 分区 leader 的选举
    ├── OfflinePartitionLeaderElectionStrategy
    │   ├── AR —— topic 的 partition 分区副本列表
    │   └── ISR —— 副本同步列表
    ├── 创建分区或分区上线的时候都需要执行 leader 的选举动作
    ├── 这种策略的基本思路是按照 AR 集合中副本的顺序查找第一个存活的副本，并且这个副本在 ISR 集合中
    ├── 一个分区的 AR 集合在分配的时候就被指定，并且只要不发生重分配的情况，
    │   集合内部副本的顺序是保持不变的，而分区的 ISR 集合中副本的顺序可能会改变
    └── 这个选举策略的思路比较简单：从重分配的 AR 列表中找到第一个存活的副本，
        且这个副本在目前的 ISR 列表中
```

---

### ⚪ 了解 9：专题：时间轮（TimingWheel）（原文第 8 节）

**【核心结论】**
时间轮专题讲 TimingWheel 的结构、构成与亮点：TimerTaskList 是存放定时任务的环形队列（数组实现），每个元素又是一个环形双向链表、链表项为封装真正定时任务的 TimerTaskEntry；时间轮由固定个数 wheelSize 的时间格组成，`tickMs × wheelSize = interval`，`currentTime` 指针取 tickMs 的整数倍。亮点是插入与删除的时间复杂度都降到 O(1)，TimingWheel 负责增删、DelayQueue 负责时间推进。

```
时间轮（TimingWheel）
├── 结构
│   ├── TimerTaskList
│   │   └── 一个存储定时任务的环形队列，底层采用数组实现，
│   │       数组中的每个元素可以存放一个定时任务列表（TimerTaskList）
│   └── TimerTaskList（双向链表）
│       └── 一个环形的双向链表，链表中的每一项表示的都是定时任务项（TimerTaskEntry），
│           其中封装了真正的定时任务（TimerTask）
├── 构成
│   ├── 时间轮由多个时间格组成，每个时间格代表当前时间轮的基本时间跨度（tickMs）
│   ├── 时间轮的时间格个数是固定的，可用 wheelSize 来表示，
│   │   那么整个时间轮的总体时间跨度（interval）可以通过公式 tickMs × wheelSize 计算得出
│   └── 时间轮还有一个表盘指针（currentTime），用来表示时间轮当前所处的时间，
│       currentTime 是 tickMs 的整数倍
└── 亮点
    ├── 基于时间轮可以将插入和删除操作的时间复杂度都降为 O(1)
    └── TimingWheel 做最擅长的任务添加和删除操作
        └── TimingWheel 专门用来执行插入和删除 TimerTaskEntry 的操作，
            而 DelayQueue 专门负责时间推进的任务
```

---

### ⚪ 了解 10：一页速览（思维导图速记版）（原文第 9 节）

**【核心结论】**
一页速览把前面 9 个分支压缩成一屏可背的速记版：每条分支用 1~3 行关键字串起来（LogSegment、稀疏索引 4KB、零拷贝、AR/ISR/LEO/HW、再均衡四阶段、MurmurHash2、acks(0/1/-1)、tickMs × wheelSize 等），适合面试前一天快速过一遍。

```
Kafka
├── 文件目录      Log 文件夹(<topic>-<partition>) → LogSegment(.log/.index/.timeindex)
│                稀疏索引(4KB 一项) → 页缓存/O_DIRECT/dd → 零拷贝(DMA, 2 次拷贝 2 次切换)
│                AR / ISR / LEO / HW 关系
├── 主题与分区    auto.create.topics.enable / kafka-topics.sh / ZK /brokers/topics
│                副本分配算法(firstReplicaIndex / nextReplicaShift)
│                优先副本选举 / 分区重分配 / 分区数只增不减
├── 消费者        poll → ConsumerRecords → offset(x+1) → 自动/手动提交
│                再均衡 4 阶段：FIND_COORDINATOR → JOIN_GROUP → SYNC_GROUP → HEARTBEAT
│                ConsumerCoordinator / GroupCoordinator / 羊群效应 / 脑裂
├── Broker 端     Controller 选举 → 分区 Leader 选举(AR 顺序 + ISR)
├── 生产者        ProducerRecord → 拦截器 → 序列化器 → 分区器(MurmurHash2)
│                RecordAccumulator(Deque<ProducerBatch>, BufferPool)
│                Sender → InFlightRequests(≤5) → leastLoadedNode → acks(0/1/-1)
├── 配置参数      生产者：acks/max.request.size/retries/max.in.flight/compression/linger…
│                消费者：fetch.min.bytes/fetch.max.bytes/max.poll.records/isolation.level…
└── 专题          控制器（/controller、/controller_epoch、职责、优雅关闭、KRaft）
                 时间轮（tickMs × wheelSize = interval、currentTime、O(1)）
```

---

## ✅ 自测清单

> 进度：0/10（✅ 0 / 🟨 0 / ⬜ 10）｜ 最近复习：— ｜ 待攻克：0

下表按思维导图的分支逐条排好，从上往下过一遍即可定位自己哪块最生。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | 全局结构总览：Kafka 思维导图的七个一级分支是什么？ | 了解 | ⬜ | — | 未复习 |
| 2 | 文件目录：Log、LogSegment 与索引文件是怎么组织的？ | 了解 | ⬜ | — | 未复习 |
| 3 | 主题与分区：建主题、副本分配与分区管理讲了什么？ | 了解 | ⬜ | — | 未复习 |
| 4 | 消费者：poll、位移提交与再均衡四阶段讲了什么？ | 了解 | ⬜ | — | 未复习 |
| 5 | Broker 端：分区 Leader 选举与副本集合讲了什么？ | 了解 | ⬜ | — | 未复习 |
| 6 | 生产者：从 ProducerRecord 到 Sender 的发送链路讲了什么？ | 了解 | ⬜ | — | 未复习 |
| 7 | 配置参数：生产者、消费者关键参数各有哪些默认值？ | 了解 | ⬜ | — | 未复习 |
| 8 | 控制器（Controller）：选举、职责与版本变化讲了什么？ | 了解 | ⬜ | — | 未复习 |
| 9 | 时间轮（TimingWheel）：结构与为什么能做到 O(1)？ | 了解 | ⬜ | — | 未复习 |
| 10 | 一页速览：整张思维导图怎么用一屏背下来？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-13 · 用这张图定复习顺序

我第一遍的复习顺序是 ____ → ____ → ____（先 10-0x 再 10-0x），每个分支只看 ____ 这一层，卡得最久的是 ____ 分支，因为 ____；计划在 ____ 之前把第二轮过完。

#### 2026-12-13 · 被地图分支带出来的追问

面试官问 ____ 时我把话题引到了 10-0x 的 ____，接着被追问 ____ 这个参数（默认值 ____、我们线上配的是 ____），我当时答的是 ____，复盘后发现漏讲了 ____。

**面试回顾**

被问到和 Kafka 整体架构相关的问题时，我的开场是 ____，面试官顺着追到了 ____ 分支，我没答好的点是 ____。

**关联对比**

我习惯把 Kafka 和 ____（RocketMQ / RabbitMQ / Flume）放在一起对比，最关键的差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：无（本篇即 00 号库概览，是全库的入口）
- **下游深入**：10-01 Kafka核心架构与原理
- **下游深入**：10-02 Kafka Producer生产者核心机制
- **下游深入**：10-03 Kafka Consumer消费者核心机制
- **下游深入**：10-04 Kafka消息可靠性保证
- **下游深入**：10-05 Kafka核心性能调优汇总
- **被追问延伸**：10-88 Kafka核心必背-80%面试速通
