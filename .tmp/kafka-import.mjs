const BASE = 'http://127.0.0.1:3080/knowledge';
const baseId = 'ae7eb61c-b44d-450c-97ed-34472391d39a';
const dir = 'D:\\AIcode\\deepseek_harness\\dsh-interview\\02-引擎与组件\\Kafka消息队列';

const post = async (url, body) => {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return res.json();
};

const r = await post(`${BASE}/bases/${baseId}/import-path`, { baseId, path: dir });
console.log('import-path ->', JSON.stringify(r).slice(0, 400));
if (!r.ok) process.exit(1);

const deadline = Date.now() + 20 * 60 * 1000;
let last = '';
while (Date.now() < deadline) {
  const st = await fetch(`${BASE}/indexing-status`).then((x) => x.json());
  const active = (st.value ?? []).filter((x) => x.baseId === baseId || !x.baseId);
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
const b = stats.value;
console.log('stats:', JSON.stringify(b?.bases?.find?.((x) => x.id === baseId) ?? b).slice(0, 400));
