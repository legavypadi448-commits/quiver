import { DatabaseSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';

const windowMs = 30 * 86400000;
export function openQuality(file = process.env.ATLAS_QUALITY_DB || join(homedir(), '.atlas', 'quality.sqlite')) {
  if (file !== ':memory:') mkdirSync(dirname(file), {recursive:true});
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA busy_timeout=500;
    CREATE TABLE IF NOT EXISTS checks(hand TEXT NOT NULL, passed INTEGER NOT NULL, ts INTEGER NOT NULL);
    CREATE INDEX IF NOT EXISTS checks_ts ON checks(ts)`);
  const cols = db.prepare('PRAGMA table_info(checks)').all().map(c=>c.name);
  if (!cols.includes('source')) db.exec("ALTER TABLE checks ADD COLUMN source TEXT NOT NULL DEFAULT 'task'");
  if (!cols.includes('ms')) db.exec("ALTER TABLE checks ADD COLUMN ms INTEGER");
  const insert = db.prepare('INSERT INTO checks(hand,passed,ts,source,ms) VALUES(?,?,?,?,?)');
  const purge = db.prepare('DELETE FROM checks WHERE ts < ?');
  const stats = db.prepare(`SELECT hand, count(*) AS samples, sum(passed) AS passed,
    (sum(passed)+2.0)/(count(*)+4) AS score, avg(CASE WHEN passed=1 THEN ms END) AS speedMs
    FROM checks WHERE ts>=? GROUP BY hand`);
  const recent = db.prepare(`WITH ranked AS (
    SELECT hand,passed,row_number() OVER (PARTITION BY hand ORDER BY ts DESC,rowid DESC) n
    FROM checks WHERE ts>=?)
    SELECT hand,sum(CASE WHEN n<=5 THEN passed ELSE 0 END) current,
    sum(CASE WHEN n>5 THEN passed ELSE 0 END) previous
    FROM ranked WHERE n<=10 GROUP BY hand HAVING count(*)=10`);
  return {
    record(hand, pass, source='task', ms=null) {
      if (!/^[\w.-]+\/[\w.@:/-]{1,180}$/.test(hand) || typeof pass !== 'boolean') return;
      purge.run(Date.now()-windowMs);
      insert.run(hand,Number(pass),Date.now(),String(source).slice(0,24),Number.isFinite(ms)?Math.round(ms):null);
    },
    list:()=>stats.all(Date.now()-windowMs),
    drops:()=>recent.all(Date.now()-windowMs).filter(r=>r.previous-r.current>=2 && r.current<=2),
    close:()=>db.close(),
  };
}

export function prioritize(order, rows) {
  const ratings = new Map(rows.filter(r=>r.samples>=5).map(r=>[r.hand,{score:r.score, ms:Number.isFinite(r.speedMs)?r.speedMs:Infinity}]));
  const of = id => ratings.get(id) || {score:0.5, ms:Infinity};
  const tiers = new Map();
  for (const e of order) if (!tiers.has(e.tier)) tiers.set(e.tier,tiers.size);
  // Quality first; among equally capable hands, the faster one wins.
  return order.sort((a,b)=>tiers.get(a.tier)-tiers.get(b.tier) || of(b.id).score-of(a.id).score || of(a.id).ms-of(b.id).ms);
}
