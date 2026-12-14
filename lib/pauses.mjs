import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';

export function serviceOf(p) {
  try { return new URL(p.baseUrl).host; } catch { return p.provider || p.id; }
}

// A resource group is what actually shares a quota: the same API host AND the
// same credential. Three configs with three keys on one host are three groups,
// not one; two models behind one key are one group.
export function resourceGroup(p) {
  const host = serviceOf(p);
  const key = String(p.apiKey || '');
  const tag = key ? createHash('sha1').update(key).digest('hex').slice(0, 8) : 'nokey';
  return `${host}#${tag}`;
}

// Model-specific only when explicitly advertised. Unscoped limits stay conservative.
export function quotaKeys(p, model, headers) {
  const provider=p.provider || p.id;
  const service='service:'+serviceOf(p);
  const hand=provider+'/'+model;
  if (!headers) return [provider,hand,service];
  const scope=(headers.get('x-ratelimit-scope') || headers.get('ratelimit-scope') || '').trim().toLowerCase();
  if (scope==='model') return [hand];
  if (['global','service','provider'].includes(scope)) return [service];
  // Unknown scope: conservative provider-wide pause. Narrower scoping is
  // possible (return [hand]) but loses the safety margin when a provider
  // shares one quota across models.
  return [provider];
}

// Both services use the provider ID in the same configuration. No request data.
export function openPauses(file = process.env.ATLAS_QUOTA_DB || join(homedir(), '.atlas', 'pauses.sqlite')) {
  const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite');
  if (file !== ':memory:') mkdirSync(dirname(file), {recursive:true});
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA busy_timeout=250;
    CREATE TABLE IF NOT EXISTS pauses(provider TEXT PRIMARY KEY, until_ms INTEGER NOT NULL);
    DELETE FROM pauses WHERE until_ms <= unixepoch()*1000;`);
  const get = db.prepare('SELECT until_ms FROM pauses WHERE provider=? AND until_ms>?');
  const set = db.prepare(`INSERT INTO pauses VALUES (?,?) ON CONFLICT(provider)
    DO UPDATE SET until_ms=max(until_ms,excluded.until_ms)`);
  return {
    until(id) { return get.get(id, Date.now())?.until_ms || 0; },
    hold(id, until) {
      if (id && Number.isFinite(until) && until>Date.now()) set.run(id,Math.ceil(until));
    },
    close() { db.close(); },
  };
}

export function sharedPauses() {
  let db, warned=false;
  function run(fn) {
    try { db ??= openPauses(); return fn(db); }
    catch (e) {
      if (!warned) console.warn('ATLAS quota store unavailable; local pauses only',e.code);
      warned=true;
      return 0;
    }
  }
  return {until:id=>run(d=>d.until(id)),hold:(id,until)=>run(d=>d.hold(id,until))};
}
