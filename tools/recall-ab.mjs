// A/B 召回测试：同一批"换说法"题，按 mode 跑，输出命中与排名
// 用法: node tools/recall-ab.mjs <mode> [topK]
//   mode: lexical | hybrid | auto
const BASE = 'http://127.0.0.1:3080/knowledge';
const BASE_ID = '0ff1f68a-bf94-4a99-ac65-13249f6211a7';
const TOPK = Number(process.argv[3] ?? 8);
const MODE = process.argv[2] ?? 'lexical';

// 期望命中的块：doc 短id + chunk idx（人工对照 chunk-overview.json 确定）
const CASES = [
  {
    id: 'Q1',
    query: '分区数据丢了以后，怎么做到不用存多份副本也能恢复',
    expect: { doc: '45765764', idx: 4, label: '09-03 容错机制(Lineage+Checkpoint)' },
  },
  {
    id: 'Q2',
    query: '提交任务的时候它到底跑在客户端那台机器上还是集群里，两种怎么取舍',
    expect: { doc: 'fe59025a', idx: 3, label: '09-02 Client vs Cluster 模式' },
  },
  {
    id: 'Q3',
    query: '分组求和的两种写法，哪个会先在本分区把相同 key 合并再落盘，为什么更快',
    expect: { doc: 'cbbba6f0', idx: 9, label: '09-04 groupByKey vs reduceByKey' },
  },
  {
    id: 'Q4',
    query: '任务跑着跑着内存爆掉，一般有哪几类原因造成',
    expect: { doc: '45765764', idx: 12, label: '09-03 OOM 场景' },
  },
  {
    id: 'Q5',
    query: '一段代码提交到集群以后会被拆成哪几个层级去执行',
    expect: { doc: 'fe59025a', idx: 13, label: '09-02 代码拆解 Job/Stage/Task' },
  },
  {
    id: 'Q6',
    query: '跟上一代离线批处理框架相比，它的速度优势主要来自哪几点',
    expect: { doc: 'fe59025a', idx: 2, label: '09-02 为什么比 Hadoop 快' },
  },
  {
    id: 'Q7',
    query: '父分区的数据流到子分区是一对一还是一对多，这会影响作业怎么切分执行',
    expect: { doc: '45765764', idx: 8, label: '09-03 宽窄依赖与作业执行' },
  },
  {
    id: 'Q8',
    query: '往数据库写数的时候为什么别一条条建连接，应该怎么改成一批一批写',
    expect: { doc: 'cbbba6f0', idx: 11, label: '09-04 foreach vs foreachPartition' },
  },
  {
    id: 'Q9',
    query: '内存放不下的时候缓存数据会怎样处理，几种存法有什么区别',
    expect: { doc: '45765764', idx: 14, label: '09-03 缓存存储级别' },
  },
  {
    id: 'Q10',
    query: '任务下发到哪台机器上，会优先把计算放到数据所在的那台节点吗',
    expect: { doc: 'fe59025a', idx: 14, label: '09-02 task 调度与数据本地化' },
  },
];

const results = [];
for (const c of CASES) {
  const res = await fetch(`${BASE}/search`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ query: c.query, baseId: BASE_ID, mode: MODE, topK: TOPK }),
  });
  const json = await res.json();
  if (!json.ok) {
    console.log(`${c.id} ERROR`, JSON.stringify(json));
    continue;
  }
  const v = json.value;
  const hits = v.hits.map((h, i) => ({
    rank: i + 1,
    doc: (h.docId ?? h.documentId ?? '').slice(0, 8),
    idx: h.index ?? h.idx,
    score: Number((h.score ?? 0).toFixed(3)),
    headingTail: (h.heading ?? '').split('>').pop()?.trim().slice(0, 28),
  }));
  const pos = hits.findIndex((h) => h.doc === c.expect.doc && h.idx === c.expect.idx);
  const hit = pos >= 0;
  results.push({ id: c.id, expect: c.expect.label, rank: hit ? pos + 1 : null, hit, total: v.total, elapsedMs: v.elapsedMs });
  console.log(`\n[${c.id}] ${c.query}`);
  console.log(`  期望: ${c.expect.label} (${c.expect.doc}#${c.expect.idx})  →  ${hit ? 'HIT@' + (pos + 1) : 'MISS'}  (total=${v.total}, ${v.elapsedMs}ms, retrieval=${JSON.stringify(v.retrieval ?? null)})`);
  console.log('  ' + hits.map((h) => `${h.rank}.${h.doc}#${h.idx}`).join('  '));
}

const hitsCount = results.filter((r) => r.hit).length;
const mrr = results.reduce((s, r) => s + (r.rank ? 1 / r.rank : 0), 0) / (results.length || 1);
console.log(`\n=== MODE=${MODE} TOPK=${TOPK} | hit@${TOPK}=${hitsCount}/${results.length} | MRR=${mrr.toFixed(3)} ===`);
console.log(JSON.stringify(results));
