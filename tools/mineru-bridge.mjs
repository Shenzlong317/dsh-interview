#!/usr/bin/env node
/**
 * MinerU 协议桥：把 dsh-knowledge 的 MinerU 4.0.6 V1 契约翻译到 MinerU 4.2.x 原生契约。
 *
 * 为什么需要它：
 *   - dsh-knowledge 的 mineru-local 适配器按 4.0.6 契约实现：/v1/uploads → PUT → /v1/uploads/{id}/complete
 *     → /v1/parse/jobs → GET /v1/parse/jobs/{id} → GET /v1/files/{id}/content。
 *   - MinerU 4.2.x 只提供 /v1/tasks（创建任务时声明文件，PUT 上传即自动提交解析）。
 *   - 两者的结果格式相同（zip 内 middle_json 均为 docvortex.middle 2.0），只差控制面，故做本桥。
 *
 * 用法：
 *   MINERU_UPSTREAM=http://127.0.0.1:8000 MINERU_BRIDGE_PORT=8010 node tools/mineru-bridge.mjs
 *   然后在 DSH 知识库设置里把「服务地址」填 http://127.0.0.1:8010（解析器选 MinerU 本地）。
 *
 * 安全边界：
 *   - 只监听 HOST（默认 127.0.0.1），不对外暴露。
 *   - 只在内存里中转，不落盘任何文档内容；进程退出即清空。
 */
import http from 'node:http'
import { createHash } from 'node:crypto'

const UPSTREAM = (process.env.MINERU_UPSTREAM ?? 'http://127.0.0.1:8000').replace(/\/+$/, '')
const HOST = process.env.MINERU_BRIDGE_HOST ?? '127.0.0.1'
const PORT = Number(process.env.MINERU_BRIDGE_PORT ?? 8010)
const SELF = `http://${HOST}:${PORT}`

const uploads = new Map() // fileId -> { taskId, uploadUrl, sha256, bytes, name }
const zips = new Map()    // resultFileId -> Buffer

const JOB_STATUS = {
  'waiting-file': 'queued',
  pending: 'queued',
  queued: 'queued',
  running: 'running',
  completed: 'completed',
  partial: 'partial',
  failed: 'failed',
  canceled: 'canceled'
}

function sendJson(res, code, value) {
  const body = Buffer.from(JSON.stringify(value))
  res.writeHead(code, { 'content-type': 'application/json', 'content-length': body.length })
  res.end(body)
}

function fail(res, code, message, param) {
  sendJson(res, code, { error: { code, message, ...(param ? { param } : {}) } })
}

async function readBody(req, maxBytes = 210 * 1024 * 1024) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > maxBytes) throw new Error('request body too large')
    chunks.push(chunk)
  }
  return Buffer.concat(chunks)
}

async function upstream(path, init) {
  const response = await fetch(UPSTREAM + path, init)
  if (!response.ok) {
    const text = (await response.text()).slice(0, 300)
    throw new Error(`upstream ${path} -> HTTP ${response.status}: ${text}`)
  }
  return response
}

async function upstreamJson(path, init) {
  return (await upstream(path, init)).json()
}

async function capabilities() {
  const health = await upstreamJson('/v1/health')
  return {
    status: 'ok',
    version: health.version,
    // 4.2.x 用 task_output_formats / sources:["upload","url"]；适配器只认 zip 与 file_id，
    // 桥已经把这两项能力等价实现，因此在这里按 4.0.6 口径申报。
    features: { output_formats: ['zip'], sources: ['file_id'] },
    ...(health.runtime ? { runtime: health.runtime } : {})
  }
}

function resultFileId(task) {
  const file = task.files?.[0] ?? {}
  const match = /\/v1\/files\/([^/]+)\/content(?:\?.*)?$/.exec(file.result_url ?? '')
  if (!match) throw new Error('upstream task has no result_url; cannot locate the result archive')
  return match[1]
}

async function ensureZip(fileId) {
  if (zips.has(fileId)) return zips.get(fileId)
  const response = await upstream(`/v1/files/${fileId}/content`, { redirect: 'follow' })
  const buffer = Buffer.from(await response.arrayBuffer())
  if (buffer.byteLength === 0) throw new Error('upstream returned an empty result archive')
  zips.set(fileId, buffer)
  return buffer
}

async function jobEnvelope(task) {
  const status = JOB_STATUS[task.status] ?? 'running'
  const envelope = { job_id: task.task_id, status }
  if (status === 'completed' || status === 'partial') {
    const fileId = resultFileId(task)
    const archive = await ensureZip(fileId)
    envelope.files = [{
      status: 'completed',
      output_files: { zip: { file_id: fileId, bytes: archive.byteLength } }
    }]
  } else if (status === 'failed' || status === 'canceled') {
    envelope.files = [{ status }]
  }
  return envelope
}

async function handle(req, res) {
  const url = new URL(req.url, SELF)
  const path = url.pathname

  if (req.method === 'GET' && path === '/v1/health') {
    return sendJson(res, 200, await capabilities())
  }

  if (req.method === 'GET' && path === '/v1/tiers') {
    return sendJson(res, 200, await upstreamJson('/v1/tiers'))
  }

  // 4.0.6: 先声明上传意图，拿到上传地址
  if (req.method === 'POST' && path === '/v1/uploads') {
    const body = JSON.parse((await readBody(req, 1024 * 1024)).toString('utf8') || '{}')
    const task = await upstreamJson('/v1/tasks', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        files: [{ file_name: body.filename, bytes: body.bytes, sha256sum: body.sha256sum }]
      })
    })
    const file = task.files?.[0]
    if (!file?.file_id) throw new Error('upstream task response lacks file_id')
    // 4.2.x 在内容命中已有指纹（sha256 去重）时会直接返回 pending 且不给上传地址；
    // 此时字节已经在服务端，桥的上传端点只需校验哈希后直接返回成功。
    uploads.set(file.file_id, {
      taskId: task.task_id,
      uploadUrl: file.upload?.url ?? null,
      sha256: body.sha256sum,
      bytes: body.bytes,
      name: body.filename
    })
    return sendJson(res, 200, {
      id: file.file_id,
      status: 'pending',
      upload_url: `${SELF}/_upload/${encodeURIComponent(task.task_id)}/${encodeURIComponent(file.file_id)}`,
      upload_method: 'PUT',
      upload_headers: {}
    })
  }

  // 桥上中转 PUT 字节；上游收到即自动开始解析
  {
    const match = /^\/_upload\/([^/]+)\/([^/]+)$/.exec(path)
    if (match && req.method === 'PUT') {
      const [, taskId, fileId] = match.map(decodeURIComponent)
      const record = uploads.get(fileId)
      const bytes = await readBody(req)
      const target = record?.uploadUrl ?? `${UPSTREAM}/v1/tasks/${taskId}/uploads/${fileId}`
      if (record && !record.uploadUrl) {
        // 上游已按内容指纹复用文件，无需再上传；只校验字节与声明一致
        const digest = createHash('sha256').update(bytes).digest('hex')
        if (record.sha256 && digest !== record.sha256) {
          return fail(res, 409, 'bridge received bytes that do not match the declared sha256sum', 'sha256sum')
        }
        return sendJson(res, 200, { ok: true, task_id: taskId, file_id: fileId, reused: true })
      }
      const response = await fetch(target, {
        method: 'PUT',
        headers: { 'content-type': 'application/octet-stream' },
        body: bytes
      })
      if (!response.ok) {
        throw new Error(`upstream upload -> HTTP ${response.status}: ${(await response.text()).slice(0, 300)}`)
      }
      return sendJson(res, 200, { ok: true, task_id: taskId, file_id: fileId })
    }
  }

  // 4.0.6: 上传完成确认
  {
    const match = /^\/v1\/uploads\/([^/]+)\/complete$/.exec(path)
    if (match && req.method === 'POST') {
      const fileId = decodeURIComponent(match[1])
      const record = uploads.get(fileId)
      if (!record) return fail(res, 404, 'bridge does not know this upload; re-submit the document')
      return sendJson(res, 200, {
        id: fileId,
        status: 'completed',
        sha256sum: record.sha256,
        file: { id: fileId, purpose: 'parse', bytes: record.bytes }
      })
    }
  }

  // 4.0.6: 提交解析任务（上游已在 PUT 时提交，这里只回显同一任务）
  if (req.method === 'POST' && path === '/v1/parse/jobs') {
    const body = JSON.parse((await readBody(req, 1024 * 1024)).toString('utf8') || '{}')
    const fileId = body.files?.[0]?.source?.file_id
    const record = fileId ? uploads.get(fileId) : undefined
    if (!record) return fail(res, 404, 'bridge does not know this file_id; upload it through the bridge first')
    return sendJson(res, 200, await jobEnvelope(await upstreamJson(`/v1/tasks/${encodeURIComponent(record.taskId)}`)))
  }

  // 4.0.6: 轮询任务
  {
    const match = /^\/v1\/parse\/jobs\/([^/]+)$/.exec(path)
    if (match && req.method === 'GET') {
      const taskId = decodeURIComponent(match[1])
      try {
        return sendJson(res, 200, await jobEnvelope(await upstreamJson(`/v1/tasks/${encodeURIComponent(taskId)}`)))
      } catch (error) {
        if (String(error?.message ?? '').includes('HTTP 404')) {
          return fail(res, 404, 'MinerU no longer knows this job', 'task_id')
        }
        throw error
      }
    }
    if (match && req.method === 'DELETE') {
      const taskId = decodeURIComponent(match[1])
      await upstream(`/v1/tasks/${encodeURIComponent(taskId)}/cancel`, { method: 'POST' }).catch(() => {})
      return sendJson(res, 200, { ok: true })
    }
  }

  // 产物下载：优先用缓存，避免重复拉取
  {
    const match = /^\/v1\/files\/([^/]+)\/content$/.exec(path)
    if (match && req.method === 'GET') {
      const fileId = decodeURIComponent(match[1])
      const archive = await ensureZip(fileId)
      res.writeHead(200, { 'content-type': 'application/zip', 'content-length': archive.byteLength })
      return res.end(archive)
    }
  }

  return fail(res, 404, `bridge has no route for ${req.method} ${path}`)
}

const server = http.createServer((req, res) => {
  handle(req, res).catch((error) => {
    process.stderr.write(`[mineru-bridge] ${req.method} ${req.url} failed: ${error?.message ?? error}\n`)
    if (!res.headersSent) fail(res, 502, String(error?.message ?? error))
    else res.end()
  })
})

server.on('error', (error) => {
  if (error?.code === 'EADDRINUSE') {
    process.stdout.write(`[mineru-bridge] ${SELF} is already in use; another bridge is probably running\n`)
    process.exit(0)
  }
  process.stderr.write(`[mineru-bridge] server error: ${error?.message ?? error}\n`)
  process.exit(1)
})

server.listen(PORT, HOST, () => {
  process.stdout.write(`[mineru-bridge] listening on ${SELF} -> upstream ${UPSTREAM}\n`)
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => server.close(() => process.exit(0)))
}
