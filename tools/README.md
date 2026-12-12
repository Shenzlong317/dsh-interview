# tools/

放的是让知识库更好用的本地小工具，不属于知识内容、不参与出题检索。

## mineru-bridge.mjs

**一句话**：把 DSH `dsh-knowledge` 的 MinerU 4.0.6 契约翻译到你本机 MinerU 4.2.x 的原生契约，让「MinerU（本地）」解析器真正生效。

### 为什么需要

| | dsh-knowledge 适配器（4.0.6 契约） | 本机 MinerU 服务（4.2.3） |
|---|---|---|
| 上传声明 | `POST /v1/uploads` → `PUT` → `POST /v1/uploads/{id}/complete` | `POST /v1/tasks`（声明文件）→ `PUT /v1/tasks/{task_id}/uploads/{file_id}`（上传即自动提交） |
| 任务 | `POST /v1/parse/jobs`、`GET /v1/parse/jobs/{id}` | `GET /v1/tasks/{id}` |
| 能力声明 | `/v1/health` 的 `features.output_formats` 含 `zip`、`features.sources` 含 `file_id` | 只有 `task_output_formats` 与 `sources: ["upload","url"]` |
| 结果 | zip（`middle_json` = `docvortex.middle` 2.0） | **完全相同** |

结果格式天然兼容，只有控制面不同，所以用一层桥翻译，而不是改插件源码（插件升级不会被覆盖）。

### 启动（手动，本工作区未配置自启）

**推荐：双击 `tools\mineru-start.cmd`。** 它会依次做四件事：

1. 检查 8000 是否已有解析服务，没有就新开一个窗口跑 `mineru-api`（自动激活 `D:\mineru-env`）；已有则跳过；
2. 检查 8010 是否已有桥，没有就新开一个窗口跑桥；已有则跳过；
3. 对两个端口做健康检查，最多等约 5 分钟（GPU 冷启动很慢，每 25 秒打印一次进度）；
4. 打印结果后自身关闭窗口。

也可以分开手动：

```powershell
# 终端 1：解析服务（真正干活的那个）
D:\mineru-env\Scripts\Activate.ps1
mineru-api --host 127.0.0.1 --port 8000

# 终端 2：协议桥（翻译层）
cd D:\AIcode\deepseek_harness\dsh-interview
node tools/mineru-bridge.mjs
```

- **两个进程都要在**：少任何一个都会回退内置解析并打 `processor_fallback` 警告；`.md` 一律走内置解析，与它们无关。
- **桥不随 DSH 启动**：DSH 重启只是重新去连 `127.0.0.1:8010`，不会拉起任何进程。
- **幂等**：端口已被占用时会跳过；桥单独启动遇到占用会直接退出、不报错。
- **确认在跑**：`http://127.0.0.1:8000/v1/health` 与 `http://127.0.0.1:8010/v1/health` 都返回 `"version":"4.2.3"`。
- **停掉**：关掉相应窗口，或任务管理器结束对应进程。

> `*.cmd` 全部写成纯 ASCII：cmd.exe 用系统代码页读批处理，UTF-8 中文注释会被当成命令执行并报错（实测）。中文说明只放在本文件里。

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `MINERU_UPSTREAM` | `http://127.0.0.1:8000` | 你本机真实 MinerU 服务地址 |
| `MINERU_BRIDGE_PORT` | `8010` | 桥监听的端口 |
| `MINERU_BRIDGE_HOST` | `127.0.0.1` | 桥只监听回环，不对外暴露 |

然后在 DSH 知识库设置里：解析器选「MinerU（本地 / 自部署 V1）」，**服务地址填 `http://127.0.0.1:8010`**，保存。

### 已验证

**1）插件自带的契约验收（合成 PDF，不涉及真实文件）**

```json
{"status":"passed","version":"4.2.3","tier":"basic","elapsedMs":1092,"completeness":"complete","blockCount":3}
```

**2）独立复跑真实推理**：GPU 解析 11.7s，zip 内 `markdown.md` 与源文本逐字一致（`42 kg`、`- 7` 均保留），zip 声明字节数与实际下载字节数一致。

**3）真实 PDF 全链路（2026-12-01，插件导入 → 桥 → 服务）**

mineru-api 控制台可见请求来自 **8010 桥**，证明不是绕开桥直连：

| 观测点 | 结果 |
|---|---|
| 任务轮询 | `GET /v1/tasks/job_...` 200（桥 → 服务） |
| 版面推理 | `page_count=1`、`window_size=64 → Hybrid window 512`、`Layout Predict 100%` |
| 多模态与 OCR | `VLM Predict 100%`、`OCR-det 100%`，11 个窗口全部完成 |
| 结果回传 | `GET /v1/files/file-.../content 200 OK`（适配器取 zip 里的 `middle_json`） |
| 入库元数据 | `provider=mineru-local`、`processorVersion=4.2.3`、`completeness=complete` |

日志里两类报错无害，可忽略：
- `Qwen2VLConfig got 'key=rope_scaling'…` / `Unrecognized keys: 'rope_parameters'` —— transformers 模型配置字段告警；
- `[TM][ERROR] turbojpeg … status 6` + `Warm-up … failed` —— JPEG 解码加速预热失败，只少了优化路径，解析仍完整完成。

### 边界

1. **只对 PDF 生效**：`.md` 等文本仍走内置解析器，这是插件行为，不是桥的限制。
2. **桥必须常驻**：它是后台进程，会话/机器重启后要重新启动；否则解析会报网络错误并回退内置解析。
3. **桥重启会丢内存映射**：解析进行中被重启，插件会收到 `job_lost`，点「重新解析」即可；已入库的文档不受影响。
4. **不走云端**：桥只转发到 `MINERU_UPSTREAM`，不会把文件发给 mineru.net。

---

## apply-knowledge-chunk-patch.ps1

**作用**：给 `dsh-knowledge` 的内置分块器打一个补丁——**同一个 `###` 标题下的相邻段落合并成一块**（直到窗口上限），让"一道题 = 一个块"。

**为什么需要**：`.md` 不走 MinerU，走内置解析器；而内置的 `splitBlocks` 只在相邻段落中**某一方 < 40 字**时才合并（`MIN_BLOCK_CHARS`）。本题库每个 `【一句话答案】/【展开讲解】/【面试追问链】/【易错点】` 都 ≥40 字，于是各占一块，一道题被切成 3~4 块。插件里的「按文档结构切块」开关只对 MinerU 路径生效，对 `.md` 无效——所以只能从分块算法这一层解决。

**离线验证**（用真实 bundle 对同一批文档跑 `chunkText`）：

| 文档 | 补丁前 | 补丁后 | 中位块长 |
|---|---|---|---|
| 09-04 | 41 块 | **23 块** | 182 → 376 字 |
| 09-03 | 78 块 | **36 块** | 122 → 560 字 |
| 09-02 | 89 块 | **32 块** | 138 → 651 字 |

`chunkSize` 取 1000 与 2000 结果完全相同 → **不需要改窗口参数**，规范里的 600~1000 token 档位不用动。

**用法**：

```powershell
pwsh -File tools\apply-knowledge-chunk-patch.ps1   # 可重复执行，已打过会直接退出
```

打完**必须重启 DSH**（插件模块在启动时加载），再对文档重建索引（选 `rechunk` 即可，复用已解析文本）。

**风险**：插件升级会覆盖此补丁，升级后重跑本脚本；脚本会校验锚点行，代码结构变了会报错而不是乱改。脚本每次修改前自动备份为 `index.js.bak-<时间戳>`。

---

## recall-ab.mjs（召回验收）

**作用**：跑 10 道"换说法"题（不含文档原词），对每道题声明的期望块（`doc 短 id + chunk idx`）判定是否命中、命中排名，输出 `hit@K` 与 `MRR`，用于关键词 vs 混合检索的 A/B。

```powershell
node tools\recall-ab.mjs lexical 8   # 只开 BM25
node tools\recall-ab.mjs hybrid 8    # 当前配置（混合）
```

判据是"期望块是否进 top-K、排第几"，不依赖模型主观判断；题目与期望块写在脚本头部 `CASES` 里，改题直接改数组。

**2026-12-12 实测**：`lexical` hit@8 = 8/10、MRR 0.500；`hybrid`（Qwen3-Embedding-0.6B，RRF 向量权重 2）= 10/10、MRR 0.842。

## reindex-doc-quiet.mjs（单篇重建索引）

按 `mode` 重修一篇文档并打印进度：`rechunk` 复用已解析文本、只重切块+重嵌入（换嵌入模型或改分块参数后用这个），`reparse` 连解析一起重跑。

```powershell
node tools\reindex-doc-quiet.mjs <documentId> rechunk
```

> 坑：`POST /knowledge/bases/<id>/reindex` 走的是缓存复用路径，**不会**补算向量；换嵌入模型后必须按文档 `rechunk`，否则 `stats` 会显示 `embedded: true` 但块上 `embedding` 仍为空（`embed-status.mjs` 可逐篇核对）。

## chunk-stats.mjs / chunk-overview.mjs（分块体检）

```powershell
node tools\chunk-stats.mjs <baseId>        # 块长分位、超 512/700/1000 字的块数
node tools\chunk-overview.mjs <baseId>     # 每块的 heading 尾巴、开头 90 字、含哪几节标记
```

直接读 `~/.dsh/storages/knowledge-chunks.sqlite`（只读），不走 HTTP。

## embed-status.mjs（向量覆盖核对）

按文档列出块数 / 已嵌入块数 / 嵌入模型标识：

```powershell
node tools\embed-status.mjs <baseId>
```

`GET /knowledge/stats` 的 `embedded` 字段只要有一篇嵌过就是 `true`，验收时要看这个脚本的逐篇行。

## rerank-sweep.mjs / retrieval-sweep.mjs / corpus-composition.mjs（检索侧体检）

```powershell
node tools\rerank-sweep.mjs        # 13 道题（10 换说法 + 3 原题面）：命中、MRR、结构块占比、耗时
node tools\retrieval-sweep.mjs     # topK / threshold / mmr 扫描（会临时改 mmrDiversity，跑完自动还原）
node tools\corpus-composition.mjs <baseId>   # 语料成分：答案块 vs 清单/笔记/地图/总览各占多少字符
```

`rerank-sweep` 开场会把 `searchMode` 置回 `hybrid`，所以它同时是"换完配置后的冒烟脚本"。

**2026-12-12 结论**（详见《建库规范》4.3）：top-k 6 + 不重排 = 13/13、MRR 0.878、0.36s；开本地重排 = 13/13、MRR 0.942、8.8s。命中率不变，只改窗口内顺序，故默认不开重排。

### 已知坑：本地重排 + 本地嵌入同时启用曾把嵌入 worker 卡死

现象：写入 `rerankModel=local:Xenova/bge-reranker-base` 后，所有向量检索 500 报错

```
local embedding model failed to load (local embedding process timed out)
```

- 模型文件完好（`model_quantized.onnx` 585 MB）、`probe-embedding-dimensions` 仍返回 1024、重排 `self-test` healthy
- `runtimeState=error` 粘住，`knowledge_search` 与 HTTP `mode=vector|hybrid` 都直接失败；纯 `mode=lexical` 仍可用
- 该文案只可能来自 `index.js:869` 的 30 分钟请求计时器 → worker 被判定超时后不再重建；**只能重启 DSH 恢复**（重启后立即恢复正常，重排 A/B 也是重启后跑通的）

因此别在长会话中途切重排开关；确实要切，切完先跑 `rerank-sweep.mjs` 冒烟。若已经卡死，临时把 `searchMode` 设为 `lexical` 可让检索继续可用（代价：结构块重新混进来、约 5s/次）。
