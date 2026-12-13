# [必会] 11-02 Flink常见的部署模式深入剖析

## 📌 一句话总览

> 这篇文档把"作业提交之后到底发生了什么"拆成两段：先看跨模式通用的提交链路（JobGraph 如何变成 TaskManager 上的 Task），再逐个拆 on YARN 的三种提交方式——Session、Per-Job、Application，重点落在 Application 模式为什么把 main() 搬进集群。
>
> 面试里最高频的一问是"你们线上用哪种提交方式、为什么"，其次是 Application 模式与 Per-Job 的本质差别；流程题属于能画出来就够的水平。
>
> 考察频率 ★★★★☆ ｜ 必背点数 0/5 ｜ 建议时长 9min

---

## 🗺️ 知识地图

```text
Flink 常见的部署模式深入剖析
├── 一、提交链路：JobGraph 怎么落到 TaskManager
│   └── 通用提交流程九步（了解）
├── 二、on YARN 的三种提交方式
│   └── Session / Per-Job / Application 的优缺点与选型（熟悉）← 高频追问
│       ├── Session 模式执行流程（了解）
│       └── Per-Job 模式执行流程（了解）
└── 三、Application 模式：为什么把 main 搬进集群
    └── Application 模式的流程与原理（熟悉）← 高频追问
```

---

## 📖 核心内容

### 🟡 熟悉 1：Flink on YARN 模式下有几种提交方式以及优缺点？（原文第 2 节）

**【一句话答案】**
on YARN 有三种：**会话模式（Session Mode）**、**单作业模式（Per-Job Mode）**、**应用模式（Application Mode）**。Session 复用预申请的资源、适合频繁提交的小作业；Per-Job 每作业一集群、资源随作业释放、适合长时大作业但每次都要申请资源；Application 把 main() 搬进集群、每应用一集群，是生产推荐。

**【展开讲解】**

1. **会话模式（Session Mode）。** 优点是不需要每次递交作业都申请资源，直接用已经申请好的资源，从而提高执行效率。缺点是作业执行完成后资源不会被释放、一直占系统资源；而且集群中的任务共用同一份资源，某一个任务出了问题导致整个集群挂掉，就得重启集群中的所有任务。适合作业递交比较频繁、小作业比较多的场景。
2. **单作业模式（Per-Job Mode），已经过时。** 优点是作业运行完成后资源立刻释放；集群之间独立运行、互不影响，每个集群可以设置独立配置，资源隔离更好。缺点是每次递交作业都要申请资源、消耗时间、影响效率。适合执行时间长、对稳定性要求高的大作业。
3. **应用模式（Application Mode），推荐生产环境使用。** 优点是用户程序的 main 方法在集群中而不是客户端运行，节省客户端的 CPU 周期和带宽；每个提交的应用程序创建一个集群、应用完成即终止，提供资源隔离和负载平衡保证。缺点是相对其他模式可能涉及更复杂的部署和配置过程。适用于需要较高资源隔离和负载平衡保证的场景。

面试官问"你们线上用哪种模式"时，要结合业务特点回答，例如："我们生产环境主要使用 **Application Mode**，因为它既能保证作业间的资源隔离，又能有效减轻客户端提交大量任务时的网络和计算压力。"

**【面试追问链】**
- 追问1：Session 模式最大的风险是什么？（资源不释放一直占用；且所有作业共用一个集群，某个任务出问题要重启整个集群的所有任务）
- 追问2：Per-Job 现在还能用吗？（Flink 1.15 已弃用、后续版本可能完全删除，官方建议改用 Application 模式替代）
- 追问3：Application 模式为什么能减轻客户端压力？（main() 在集群里执行，原本客户端要做的取依赖、生成 JobGraph、上传都搬到了 JobManager）

---

### 🟡 熟悉 2：简述一下 Flink Application 模式的执行流程与原理（原文第 5 节）

**【一句话答案】**
Application 模式把应用直接提交到 JobManager 上运行、为每个提交的应用单独启动一个 JobManager（集群只在应用运行期存在，结束即关闭），Deployer 只负责发起部署请求；它本质上是 Session 与 Per-Job 的折衷，类似 spark on yarn 的 cluster 模式。

**【展开讲解】**

- **要解决的痛点。** Session 与 Per-Job 模式下应用代码都在客户端执行、再由客户端提交给 JobManager：客户端要占大量网络带宽去下载依赖、把二进制数据发给 JobManager；而且很多情况下多个作业用的是同一个客户端，会持续加重客户端节点的资源消耗。
- **做法。** 干脆不要客户端参与执行，直接把应用提交到 JobManager 上运行；这意味着每个提交的应用单独启动一个 JobManager，也就是创建一个集群，这个 JobManager 只为这一个应用存在，执行结束就关闭。
- **与 Per-Job 的差异。** 两者都是提交作业之后才创建集群；Per-Job 是通过客户端提交的，客户端解析出的每一个作业对应一个集群；Application 模式下是由 **JobManager 直接执行应用程序**，main() 方法在集群中执行，入口点位于 `ApplicationClusterEntryPoint`。
- **多作业归属。** 如果一个 main() 方法中有多个 `env.execute()` / `executeAsync()` 调用，Application 模式下这些作业被视为属于同一个应用、在同一个集群中执行（Per-Job 模式下则会启动多个集群）。
- **Deployer 在 main() 开始到 env.execute() 之前仍要做三件事**：获取作业所需的依赖项；通过执行环境分析并取得逻辑计划（StreamGraph → JobGraph）；把依赖项和 JobGraph 上传到集群。之后才由 `env.execute()` 触发运行时真正执行作业。
- **三种模式下负载落在哪一侧**（原文手绘图：△ = client load，□ = JM/TM load）：Session 模式集群提前创建、长期驻留，client load 全部留在客户端 Deployer；Per-Job 模式每个作业一个新集群，client load 部分进入集群；Application 模式每个应用一个新集群，client load 全部上移到集群的 JobManager，Deployer 只 submit 部署请求。

**【面试追问链】**
- 追问1：Application 与 Per-Job 最本质的区别？（谁执行 main：Per-Job 由客户端解析并提交、每作业一集群；Application 由 JobManager 直接执行 main，Deployer 只发起部署请求）
- 追问2：一个 main() 里调了两次 execute()，Application 模式下创建几个集群？（一个，视为同一应用在同一集群执行；Per-Job 会起多个集群）
- 追问3：Application 模式类比 Spark 的哪种提交模式？（spark on yarn 的 cluster 模式；Per-Job 类比 client 模式）

---

### ⚪ 了解 3：Flink 任务提交流程的一般动作（原文第 1 节）

**【核心结论】**
Flink 可跑在 Standalone、YARN、Kubernetes 等多种部署模式上，申请资源涉及的角色对象大体相同，通用链路九步：启集群（Standalone 同时启动 TaskManager、资源固定，其他模式动态启动）→ 客户端把任务转成 JobGraph 提交给 JobManager → JobManager 启动 Dispatcher（分发作业与运行 Web UI）→ Dispatcher 启动 JobMaster，JobMaster 把 JobGraph 转成 ExecutionGraph → JobMaster 向 ResourceManager 申请 Slot → Standalone 直接找已启动的 TaskManager（资源不足则失败）、非 Standalone 由 RM 启动新 TaskManager 并注册资源 → TaskManager 向 JobMaster offer Slot → JobMaster 下发 Task 到 TaskManager 执行、各 TM 之间交换数据。

---

### ⚪ 了解 4：简述一下 Flink Session 模式的执行流程（原文第 3 节）

**【核心结论】**
Yarn Session 模式先创建 Session 集群，创建集群实际就是启动 JobManager（连带启动 Dispatcher 和 ResourceManager），等客户端提交任务时才启动 JobMaster、并按任务所需动态分配启动 TaskManager。流程：客户端把任务转成 JobGraph 提交给 JobManager → Dispatcher 启动 JobMaster 并把 JobGraph 提交给它 → JobMaster 向 ResourceManager 请求 Slot → ResourceManager 向 Yarn 资源管理器请求 Container → Yarn 动态启动 TaskManager 并注册给 ResourceManager → ResourceManager 在对应 TaskManager 上划分 Slot → TaskManager 向 JobMaster offer Slot → JobMaster 把 task 发到 TaskManager 执行。

---

### ⚪ 了解 5：简述一下 Flink Per-Job 模式的执行流程（原文第 4 节）

**【核心结论】**
Per-Job 只有 yarn 支持、在 Flink 1.15 中已被弃用可能后续删除，每个作业形成单独的 Flink 集群、不需要提前建 yarn session，类似 spark on yarn 的 client 模式。流程：客户端提交任务，Flink 上传 jar 与配置到 HDFS 并向 Yarn 请求 Container 启动 JobManager → Yarn 分配 Container 启动 JobManager 及 Dispatcher、ResourceManager → 客户端把 JobGraph 提交给 JobManager → Dispatcher 启动 JobMaster 并转交 JobGraph → JobMaster 向 ResourceManager 申请 Slot → ResourceManager 向 Yarn 请求 Container → Yarn 启动 TaskManager 并向 ResourceManager 注册 Slot → ResourceManager 划分 Slot → TaskManager 向 JobMaster offer Slot → JobMaster 下发 task 执行。因为任务在客户端提交、大量提交会给客户端节点造成很大压力，所以被 Application 模式取代。

---

## ✅ 自测清单

> 进度：0/5（✅ 0 / 🟨 0 / ⬜ 5）｜ 最近复习：— ｜ 待攻克：0

下表按 必背 → 熟悉 → 了解 排好序，从上往下过即可。

| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |
| --- | --- | --- | --- | --- | --- |
| 1 | Flink on YARN 有几种提交方式？各自的优缺点与适用场景？ | 熟悉 | ⬜ | — | 未复习 |
| 2 | 简述 Application 模式的执行流程与原理，它跟 Per-Job 的本质差别在哪？ | 熟悉 | ⬜ | — | 未复习 |
| 3 | Flink 任务提交流程的一般动作（九步）？ | 了解 | ⬜ | — | 未复习 |
| 4 | 简述 Session 模式的执行流程？ | 了解 | ⬜ | — | 未复习 |
| 5 | 简述 Per-Job 模式的执行流程？为什么被弃用？ | 了解 | ⬜ | — | 未复习 |

> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲

> ① 复习方法：先盖住答案自述，再对照核心内容区核对。
> ② 今天该复习什么：优先 🟨 行与必背 ⬜ 行。
> ③ 第二轮不要重置：只改状态/最近复习/卡在哪三列，不删行不重排、不加列。
> ④ 错题本：答错即状态置 🟨 并在"卡在哪"写清卡点，同时抄一行到 `99-冲刺/错题本.md`。
> ⑤ 让 Agent 代统计：说"进度盘点"即可，无需手算。

---

## 📝 我的笔记

> 只写只有你写得出来的东西——Agent 无法替你编造。

#### 2026-12-14 · 我们线上用的是哪种提交方式

我们 YARN 上跑的是 ____ 模式（Session / Per-Job / Application），提交命令里带的关键参数是 ____，选它的原因是 ____；如果面试官追问"为什么不用 Session"，我准备的回答是 ____。

#### 2026-12-14 · 客户端节点被拖慢的那次

现象是 Deployer 所在节点 ____（CPU / 带宽 / 内存告警），当时平均每天提交 ____ 个作业、依赖包约 ____ MB；最后切到 ____ 模式，客户端只负责发起部署请求。

#### 2026-12-14 · Session 集群的双刃剑

我们 Session 集群固定 ____ 个 TaskManager、每个 TM ____ 个 slot；踩过的坑是 ____（某个作业故障导致整个集群重启 / 资源被大作业占满），处理方式是 ____。

**面试回顾**

被问到"你们任务是怎么提交的"时，我的开场是 ____，面试官接着追的是 ____，我卡住没答好的点是 ____。

**关联对比**

我最容易把 ____ 模式的 ____ 和 ____ 模式的 ____ 混在一起讲，两者的关键差异我记成 ____ 这一条。

---

## 🔗 关联文档

- **上游基础**：11-01 Flink核心原理与高频面试（已建，看运行时四组件与 on YARN 提交流程）
- **下游深入**：11-03 Flink四大特性之时间特性深入理解（已建，时间语义 / 乱序 / Watermark）
- **下游深入**：11-04 Flink四大特性之窗口特性深入理解（已建，窗口分类 / 生命周期 / 双流 join）
- **被追问延伸**：Flink 状态管理与 StateBackend（待建）
- **被追问延伸**：Flink Checkpoint 机制与 Exactly-Once（待建）
- **被追问延伸**：Flink 反压与生产调优（待建）
