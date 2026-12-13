import Database from "file:///C:/Users/Administrator/.dsh/profiles/web/node_modules/better-sqlite3/lib/index.js";
import os from "node:os";
import path from "node:path";

const dbPath = path.join(os.homedir(), ".dsh", "storages", "knowledge-chunks.sqlite");
const db = new Database(dbPath, { readonly: true });
const tables = db.prepare("select name, sql from sqlite_master where type='table'").all();
console.log("TABLES:", tables.map((t) => t.name).join(", "));
for (const t of tables) {
  if (/chunk/i.test(t.name)) console.log("\n" + t.name + ":\n" + t.sql);
}
