const BASE = 'http://127.0.0.1:3080/knowledge';
const baseId = '4f3264c4-6c75-4c15-976a-b7e664a87831';
const dir = 'D:\\AIcode\\deepseek_harness\\dsh-interview\\02-引擎与组件\\Flink实时计算';

const r = await fetch(`${BASE}/bases/${baseId}/import-path`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ baseId, path: dir }),
}).then((x) => x.json());
console.log('import-path ->', JSON.stringify(r).slice(0, 600));
if (!r.ok) process.exit(1);

const deadline = Date.now() + 25 * 60 * 1000;
let last = '';
while (Date.now() < deadline) {
  const st = await fetch(`${BASE}/indexing-status`).then((x) => x.json());
  const active = (st.value ?? []).filter((x) => !x.baseId || x.baseId === baseId);
  const line = active.length
    ? active.map((a) => `${(a.docId || a.documentId || '').slice(0, 8)}:${a.phase}:${a.progress ?? 0}%`).join(' ')
    : 'idle';
  if (line !== last) {
    console.log(new Date().toISOString().slice(11, 19), line);
    last = line;
  }
  if (!active.length) break;
  await new Promise((res) => setTimeout(res, 5000));
}

const stats = await fetch(`${BASE}/stats`).then((x) => x.json());
const b = (stats.value?.bases ?? []).find?.((x) => x.id === baseId);
console.log('stats:', JSON.stringify(b));
