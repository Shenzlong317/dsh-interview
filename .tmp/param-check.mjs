import fs from "node:fs";

const src = fs.readFileSync(process.argv[2], "utf8");
const out = fs.readFileSync(process.argv[3], "utf8");
const re = /spark\.[A-Za-z0-9_.]+/g;
const norm = (s) => new Set((s.match(re) || []).map((x) => x.replace(/[.`）)]+$/, "")));
const a = norm(src);
const b = norm(out);
const missing = [...a].filter((x) => !b.has(x));
console.log("源文件参数名数:", a.size, " 新文档参数名数:", b.size);
console.log("新文档缺失:", missing.length);
console.log(missing.sort().join("\n"));
