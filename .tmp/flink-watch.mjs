const BASE = 'http://127.0.0.1:3080/knowledge';
const baseId = '4f3264c4-6c75-4c15-976a-b7e664a87831';
const deadline = Date.now() + 20 * 60 * 1000;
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
const s = await fetch(`${BASE}/stats?baseId=${baseId}`).then((x) => x.json()).catch(() => null);
console.log('stats:', JSON.stringify(s).slice(0, 500));
