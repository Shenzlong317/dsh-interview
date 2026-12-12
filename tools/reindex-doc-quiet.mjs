// 精简版：按 mode 重修文档，只输出进度（不打印正文）
const BASE = 'http://127.0.0.1:3080/knowledge';
const docId = process.argv[2];
const mode = process.argv[3] ?? 'rechunk';

const res = await fetch(`${BASE}/documents/${docId}/reindex`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ mode }),
});
const json = await res.json();
console.log('start ok=', json.ok, 'error=', json.ok ? '' : JSON.stringify(json.error));
if (!json.ok) process.exit(1);
console.log('chunkCount(after)=', json.value?.chunkCount);

const deadline = Date.now() + 900000;
let last = '';
while (Date.now() < deadline) {
  const st = await fetch(`${BASE}/indexing-status`).then((r) => r.json());
  const active = (st.value ?? []).find((x) => x.docId === docId || x.documentId === docId);
  const line = active ? `phase=${active.phase} ${active.progress ?? 0}%` : 'idle';
  if (line !== last) {
    console.log(new Date().toISOString().slice(11, 19), line);
    last = line;
  }
  if (!active) break;
  await new Promise((r) => setTimeout(r, 4000));
}
const stats = await fetch(`${BASE}/stats`).then((r) => r.json());
console.log('stats:', JSON.stringify(stats.value));
