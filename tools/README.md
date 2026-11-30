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
