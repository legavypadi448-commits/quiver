#!/usr/bin/env node
/**
 * T3MP3ST LLM ROUTER — one OpenAI-compatible endpoint in front of a pool of
 * high-limit providers, so a long mission never dies because one key hit its cap.
 *
 *   client (T3MP3ST `local` provider) ->  http://127.0.0.1:8790/v1
 *                                            |
 *                                            +-- kiosk / kiosk2 / kiosk3  (3 keys, same free shelf)
 *                                            +-- crow   (free shelf)
 *                                            +-- tokenharbor / tokenharbor2 / tokenharbor3 / tokenharbor4  (4 keys, free shelf)
 *                                            +-- respan (free shelf)
 *                                            +-- internai / samp / radx  (paid-ish, "strong" tier)
 *
 * Behavior:
 *   - POST /v1/chat/completions  -> rotates the pool; on 429 / 5xx / timeout / dead key
 *                                    it cools that entry down and retries the next one.
 *   - model "auto"/"router"/unknown -> the FREE pool (high limits, cheap).
 *   - model "strong"               -> the STRONG pool (slower/harder steps).
 *   - model "orchestrator"/"top"   -> the TOP pool (infinall-bridge frontier
 *                                     models) — they hand tasks DOWN to the
 *                                     strong/free agents below them. Explicit
 *                                     only: never auto-spent, credits are capped.
 *   - model "<provider>/<model>"   -> that exact pool entry.
 *   - GET  /v1/models, GET /health
 *
 * No dependencies. Keys/base URLs are read from the OpenCode config so there is a
 * single source of truth (no secrets are copied into this file).
 */

import { readFileSync, writeFileSync, appendFileSync, renameSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { StringDecoder } from 'node:string_decoder';

// ---------------------------------------------------------------------------
// CONFIG
// ---------------------------------------------------------------------------

const PORT = Number(process.env.ROUTER_PORT || 8790);
const HOST = process.env.ROUTER_HOST || '127.0.0.1';
const REQUEST_TIMEOUT_MS = Number(process.env.ROUTER_TIMEOUT_MS || 180_000);
const COOLDOWN_RATE_LIMIT_MS = Number(process.env.ROUTER_COOLDOWN_429_MS || 90_000);
const COOLDOWN_ERROR_MS = Number(process.env.ROUTER_COOLDOWN_ERR_MS || 30_000);
const COOLDOWN_AUTH_MS = Number(process.env.ROUTER_COOLDOWN_AUTH_MS || 600_000);
const COOLDOWN_DISABLED_MS = Number(process.env.ROUTER_COOLDOWN_DISABLED_MS || 6 * 3600_000); // model retired upstream
const LOG = (process.env.ROUTER_QUIET || '') === '' ? (...a) => console.log('[router]', ...a) : () => {};

// --- usage accounting: буферим локально, флашим в ATLAS (best-effort) ---------
// ATLAS — единая точка учёта расхода. Если он недоступен (нет туннеля) — записи
// копятся в файле и уходят при следующем успешном флаше.
const USAGE_URL = process.env.ROUTER_USAGE_URL || 'http://127.0.0.1:8792/api/usage/report';
const USAGE_FILE = process.env.ROUTER_USAGE_FILE || 'router-usage.jsonl';
const USAGE_FLUSH_MS = Number(process.env.ROUTER_USAGE_FLUSH_MS || 60_000);

function recordUsage(entry, json) {
  const u = json && json.usage;
  const prompt = Number((u && u.prompt_tokens) || 0) || 0;
  const completion = Number((u && u.completion_tokens) || 0) || 0;
  const total = Number((u && u.total_tokens) || 0) || prompt + completion;
  if (!prompt && !completion && !total) return;
  const rec = {
    ts: new Date().toISOString(),
    provider: entry.provider,
    model: entry.model,
    usage: { prompt_tokens: prompt, completion_tokens: completion, total_tokens: total },
  };
  try { appendFileSync(USAGE_FILE, JSON.stringify(rec) + '\n'); } catch {}
}

// Стриминговый ответ: usage приходит в последнем SSE-чанке (OpenAI-совместимый
// формат). Без этого OpenCode-трафик (всегда stream) не попадал в ATLAS вообще.
function usageFromStream(text) {
  let usage = null;
  for (const line of String(text || '').split('\n')) {
    if (!line.startsWith('data:')) continue;
    const payload = line.slice(5).trim();
    if (!payload || payload === '[DONE]') continue;
    try {
      const j = JSON.parse(payload);
      if (j && j.usage) usage = j.usage;
    } catch {}
  }
  return usage;
}

async function flushUsage() {
  // Atomic claim: rename the buffer away first. Records appended while the
  // POST is in flight go to a NEW file and are never clobbered by the flush.
  const flushing = USAGE_FILE + '.flushing';
  try { renameSync(USAGE_FILE, flushing); } catch { return; } // nothing buffered
  let lines = [];
  try { lines = readFileSync(flushing, 'utf8').split('\n').filter(Boolean); } catch {}
  const send = lines.slice(0, 5000);
  const rest = lines.slice(5000);
  const entries = [];
  for (const l of send) { try { entries.push(JSON.parse(l)); } catch {} }
  let ok = entries.length === 0;
  if (entries.length) {
    try {
      const r = await fetch(USAGE_URL, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ entries }) });
      ok = r.ok;
    } catch { /* ATLAS недоступен — вернём записи в буфер */ }
  }
  try {
    if (ok) {
      if (rest.length) appendFileSync(USAGE_FILE, rest.join('\n') + '\n');
      LOG(`usage flushed: ${entries.length} -> ${USAGE_URL}`);
    } else {
      appendFileSync(USAGE_FILE, lines.join('\n') + '\n'); // nothing lost
    }
    rmSync(flushing, { force: true });
  } catch { /* next flush retries */ }
}
flushUsage();
setInterval(flushUsage, USAGE_FLUSH_MS);

// Which models to use per provider, and which tier they belong to.
// FREE  = the free / high-limit shelves. STRONG = wider-context or smarter models.
const POOL_SPEC = {
  free: {
    kiosk: ['deepseek-v4.1-flash-free', 'glm-5.3-flash-free', 'agnes-3.0-flash', 'minimax-m3.1-flash-free'],
    kiosk2: ['deepseek-v4.1-flash-free', 'glm-5.3-flash-free', 'agnes-3.0-flash', 'minimax-m3.1-flash-free'],
    kiosk3: ['deepseek-v4.1-flash-free', 'glm-5.3-flash-free', 'agnes-3.0-flash', 'minimax-m3.1-flash-free'],
    crow: ['mistral-large-4-1t-a52b:free'],
    tokenharbor: ['deepseek-v4-flash:free', 'deepseek-v4.1-flash:free', 'mimo-v2.5:free', 'mimo-v2.6-flash:free'],
    tokenharbor2: ['deepseek-v4-flash:free', 'deepseek-v4.1-flash:free', 'mimo-v2.5:free', 'mimo-v2.6-flash:free'],
    tokenharbor3: ['deepseek-v4-flash:free', 'deepseek-v4.1-flash:free', 'mimo-v2.5:free', 'mimo-v2.6-flash:free'],
    tokenharbor4: ['deepseek-v4-flash:free', 'deepseek-v4.1-flash:free', 'mimo-v2.5:free', 'mimo-v2.6-flash:free'],
    // Experiential Labs: gpt-6.3-astra:free — cost 0, 1.05M context, native tool
    // calls (verified 2026-12-13: no DSML leak, 6/6 rapid calls ok).
    xpl: ['gpt-6.3-astra:free', 'gpt-6-luna:free'],
    xpl2: ['gpt-6.3-astra:free', 'gpt-6-luna:free'],
    // Keyless, no signup; verified 200 + tool call (2026-12-13).
    apisfree: ['free-ai'],
  },
  strong: {
    // Free, tool-capable, 1.05M: verified 200 + atlas_echo on 2026-12-13.
    xpl: ['gpt-6-luna:free'],
    xpl2: ['gpt-6-luna:free'],
    // Имена строго как в /v1/models провайдеров (сверено с healthcheck 2026-12-11: 47/77 ok;
    // у ключа samp только deepseek×2 + subq, у samp2/samp3 нет glm-flash/minimax, но есть gpt-6-luna).
    samp: ['deepseek-v4.1-flash-1017', 'deepseek-v4.1-flash-1017-fast', 'subq-savant-1.4'],
    samp2: ['deepseek-v4.1-flash-1017', 'deepseek-v4.1-flash-1017-fast', 'glm-5.3', 'kimi-k3.1-pro', 'subq-savant-1.4', 'gpt-6-luna'],
    samp3: ['deepseek-v4.1-flash-1017', 'deepseek-v4.1-flash-1017-fast', 'glm-5.3', 'kimi-k3.1-pro', 'subq-savant-1.4', 'gpt-6-luna'],
    internai: ['deepseek-v4.1-flash-1017', 'glm-5.3', 'kimi-k2.6', 'minimax-m3', 'qwen3.8-27b', 'Agents-A1', 'Sage-A1.5', 'intern-s2'],
  },
  // TOP = infinall-bridge (local OpenAI-compatible bridge to Infinall Chat).
  // These are the orchestrators: they should receive planning/tasking calls and
  // give work down to the strong/free agents below. Explicit hint only.
  orchestrator: {
    infinall: ['claude-opus-5-5', 'claude-sonnet-5-5', 'claude-fable-5-2', 'gpt-6.2-astra', 'gpt-6.2-sol', 'FW-GLM-5.3', 'Kimi-K3.1-Pro'],
  },
};

/** Strip // and /* *\/ comments plus trailing commas so a .jsonc file parses as JSON. */
function stripJsonc(src) {
  let out = '';
  let inStr = false;
  let strCh = '';
  for (let i = 0; i < src.length; i++) {
    const c = src[i];
    const n = src[i + 1];
    if (inStr) {
      out += c;
      if (c === '\\') { out += n ?? ''; i++; continue; }
      if (c === strCh) inStr = false;
      continue;
    }
    if (c === '"' || c === "'") { inStr = true; strCh = c; out += c; continue; }
    if (c === '/' && n === '/') { while (i < src.length && src[i] !== '\n') i++; out += '\n'; continue; }
    if (c === '/' && n === '*') { i += 2; while (i < src.length && !(src[i] === '*' && src[i + 1] === '/')) i++; i++; continue; }
    out += c;
  }
  return out.replace(/,(\s*[}\]])/g, '$1');
}

function loadProviderConfig() {
  const candidates = [
    process.env.ROUTER_CONFIG,
    join(homedir(), '.config', 'opencode', 'opencode.jsonc'),
    join(homedir(), '.config', 'opencode', 'opencode.json'),
    join(homedir(), '.opencode', 'opencode.jsonc'),
  ].filter(Boolean);
  for (const p of candidates) {
    try {
      const raw = readFileSync(p, 'utf8');
      let json;
      try { json = JSON.parse(raw); } catch { json = JSON.parse(stripJsonc(raw)); }
      if (json?.provider) return { path: p, providers: json.provider, disabled: json.disabled_providers || [], spec: json.pools || null };
    } catch { /* try next */ }
  }
  throw new Error('No OpenCode provider config found (opencode.jsonc).');
}

function buildPools(providers, disabled = [], spec = null) {
  const pools = { free: [], strong: [], orchestrator: [] };
  const off = new Set(disabled);
  // Pools come from the config when it declares them, so quiver works with any
  // provider set out of the box; POOL_SPEC stays as the built-in default.
  const effective = spec ? { ...pools, ...spec } : POOL_SPEC;
  for (const [tier, byProvider] of Object.entries(effective)) {
    if (!pools[tier]) pools[tier] = [];
    for (const [pid, models] of Object.entries(byProvider)) {
      // A provider disabled in OpenCode must not be resurrected by the router:
      // those keys are retired/quota-dead and only burn rotation slots.
      if (off.has(pid)) continue;
      const def = providers[pid];
      if (!def) continue;
      const baseUrl = (def.options?.baseURL || def.options?.baseUrl || def.options?.base_url || '').replace(/\/+$/, '');
      const apiKey = def.options?.apiKey || '';
      const declared = Object.keys(def.models || {});
      if (!baseUrl || !apiKey) continue;
      for (const m of models) {
        if (declared.length && !declared.includes(m)) continue; // skip models the config no longer lists
        const ml = def.models?.[m]?.limit;
        pools[tier].push({
          id: `${pid}/${m}`, provider: pid, baseUrl, apiKey, model: m, tier,
          limit: ml && Number(ml.context) > 0
            ? { context: Number(ml.context), output: Number(ml.output) || 16384 }
            : null,
        });
      }
    }
  }
  return pools;
}

// ---------------------------------------------------------------------------
// ROUTER STATE
// ---------------------------------------------------------------------------

const { path: cfgPath, providers, disabled, spec } = loadProviderConfig();
const pools = buildPools(providers, disabled, spec);
const all = [...pools.free, ...pools.strong, ...pools.orchestrator];
const byId = new Map(all.map((e) => [e.id, e]));

if (!all.length) {
  console.error('[router] pool is empty — no usable provider/key in', cfgPath);
  process.exit(1);
}

const cooldown = new Map(); // id -> { until, reason }
let pauses, quotaKeys, serviceOf;
const activeServices = new Map();
const service = entry=>serviceOf?.(entry) || entry.provider;
const load = entry=>activeServices.get(service(entry)) || 0;
if (!process.env.ROUTER_CONFIG || process.env.ATLAS_QUOTA_DB) {
  try {
    const atlas=await import('./lib/pauses.mjs');
    pauses=atlas.sharedPauses();
    ({quotaKeys,serviceOf}=atlas);
  }
  catch { LOG('ATLAS unavailable: local cooldown only'); }
}
let cursor = { free: 0, strong: 0, orchestrator: 0 };

// Trial/entitlement expiry from ATLAS's hand registry: an expired hand is
// skipped before it burns a rotation slot with a 402/403.
let handExpiry = new Map();
try {
  const meta = JSON.parse(readFileSync(join(homedir(), '.atlas', 'hand-meta.json'), 'utf8'));
  handExpiry = new Map(Object.entries(meta.hands || {}).map(([id, m]) => [id, m.expires ? Date.parse(m.expires) : 0]));
} catch { /* registry is optional */ }
const handExpired = (id) => { const until = handExpiry.get(id); return !!until && until <= Date.now(); };

// Context contract: the router exposes real per-model windows in /v1/models and
// only routes a request to a hand whose window fits it. Aliases (auto/strong/
// orchestrator) advertise the LARGEST window in their pool — the selector below
// guarantees a fitting hand is chosen, so the advertised size is not a lie.
const DEFAULT_LIMIT = { context: 131072, output: 16384 };
const entryLimit = (e) => (e.limit && e.limit.context > 0 ? e.limit : DEFAULT_LIMIT);

/** Conservative token estimate. ASCII ≈ 4 chars/token; Cyrillic/CJK ≈ 1.5
 *  chars/token (Russian is the common case here, and tokenizers are far less
 *  efficient on it than on English). max_tokens is added because the upstream
 *  window must hold prompt + generated output. */
function estimateTokens(body) {
  let ascii = 0;
  let other = 0;
  const add = (s) => {
    for (let i = 0; i < s.length; i++) {
      if (s.charCodeAt(i) < 128) ascii++;
      else other++;
    }
  };
  const msgs = Array.isArray(body?.messages) ? body.messages : [];
  for (const m of msgs) {
    if (typeof m?.content === 'string') add(m.content);
    else if (m?.content != null) add(JSON.stringify(m.content));
  }
  if (body?.tools) add(JSON.stringify(body.tools));
  if (typeof body?.prompt === 'string') add(body.prompt);
  const out = Number(body?.max_tokens) > 0 ? Number(body.max_tokens) : 0;
  return Math.ceil(ascii / 4 + other / 1.5) + out;
}

function aliasLimit(...tiers) {
  const list = tiers.flatMap((t) => pools[t] || []);
  if (!list.length) return DEFAULT_LIMIT;
  const ctxs = list.map((e) => entryLimit(e).context).filter((n) => n > 0);
  const outs = list.map((e) => entryLimit(e).output).filter((n) => n > 0);
  return {
    context: ctxs.length ? Math.max(...ctxs) : DEFAULT_LIMIT.context,
    output: outs.length ? Math.min(...outs) : DEFAULT_LIMIT.output,
  };
}

// ---------------------------------------------------------------------------
// 200 OK is not success. Free shelves sometimes return the provider's error
// text as the assistant message ("Модель X сейчас недоступна", "Error: 429…").
// Detector mirrors src/llm/index.ts isLikelyErrorMessage: SHORT text matching an
// operational-error template only, so real answers about errors pass through.
// ---------------------------------------------------------------------------
function looksLikeErrorText(content) {
  if (typeof content !== 'string') return false;
  const raw = content.trim();
  if (!raw || raw.length > 600) return false;
  if (/^(?:error|exception|traceback|ошибка)\s*[:：]/i.test(raw)) return true;
  if (/^(?:http[\s/]*)?(?:4\d\d|5\d\d)\b\s*[:：—-]?\s*(?:bad|internal|unauthorized|forbidden|not\s+found|too\s+many|service|gateway|rate|server|ошибка|недоступ)/i.test(raw)) return true;
  if (/^(?:internal\s+server\s+error|bad\s+gateway|service\s+unavailable|gateway\s+time-?out|upstream\s+(?:error|timeout))/i.test(raw)) return true;
  if (/^\s*\{\s*"?(?:error|errors|detail)"?\s*:/i.test(raw) && /"?(?:error|code|message|type)"?\s*:/i.test(raw)) return true;
  if (/\bmodel\b[^.\n]{0,80}\b(?:is\s+)?(?:not\s+available|unavailable|not\s+found|does\s+not\s+exist|has\s+been\s+(?:retired|decommissioned|disabled))/i.test(raw)) return true;
  if (/модель[\s\S]{0,80}?(?:сейчас\s+)?недоступн/i.test(raw)) return true;
  if (/\b(?:rate\s+limit|too\s+many\s+requests|requests?\s+per\s+(?:minute|second))\b[^.\n]{0,40}\b(?:exceeded|reached|hit|retry|try\s+again|slow\s+down|wait)/i.test(raw)) return true;
  if (/\b(?:quota|credits?|balance)\b[^.\n]{0,30}\b(?:exceeded|exhausted|insufficient|depleted|empty)\b/i.test(raw) || /\binsufficient\s+(?:quota|credits|balance|funds)\b/i.test(raw)) return true;
  // Rolling-window plan limits (Unleashed and friends): the provider answers
  // with a polite capacity notice instead of a 429.
  if (/needs more of your .{0,40}capacity/i.test(raw)) return true;
  if (/\b(?:7|7-day|weekly|rolling)\b[^.\n]{0,20}\bcapacity\b/i.test(raw)) return true;
  if (/frees up gradually|you can send it in about|upgrade to .{0,20}plan/i.test(raw)) return true;
  if (/\bpayment\s+required\b/i.test(raw) || /недостаточно\s+(?:средств|квоты|токенов|баланса)/i.test(raw)) return true;
  if (/\b(?:invalid|incorrect|missing|expired|revoked)\s+(?:api[\s_-]?)?key\b/i.test(raw) || /^(?:401\s+)?unauthorized\b/i.test(raw)) return true;
  if (/\b(?:maximum|max)\s+context(?:\s+length)?\b/i.test(raw) || /\bcontext\s+(?:length|window)\b[^.\n]{0,30}\b(?:exceeded|too\s+long|overflow)/i.test(raw) || /\btoo\s+many\s+tokens\b/i.test(raw) || /превыш[а-яё]*[^.\n]{0,30}(?:контекст|лимит)/i.test(raw)) return true;
  return false;
}

/** Returns a short reason when a 200 payload is actually an error, else ''. */
function errorShapedPayload(obj) {
  if (!obj || typeof obj !== 'object') return '';
  if (obj.error) return (typeof obj.error === 'string' ? obj.error : JSON.stringify(obj.error)).slice(0, 200);
  const ch = Array.isArray(obj.choices) ? obj.choices[0] : null;
  if (!ch) return '';
  const msg = ch.message || {};
  const content = typeof msg.content === 'string' ? msg.content.trim() : '';
  if (looksLikeErrorText(content)) return content.slice(0, 200);
  return '';
}

// ---------------------------------------------------------------------------
// DeepSeek V4's native tool-call markup (DSML) sometimes comes back UNCONVERTED:
// the hand answers 200 with finish "stop" and the call sitting in `content`
// (`<｜DSML｜ calls><｜DSML｜ invoke …>`). The client then shows raw markup in
// the chat instead of a tool call. Detected only when the request HAD tools and
// no tool_calls came back, so a normal reply that merely mentions DSML passes.
// ---------------------------------------------------------------------------
const DSML_MARKUP = /<\s*[|｜]\s*(?:DSML|function)\s*[|｜]\s*(?:tool_)?calls\s*>|<\s*[|｜]\s*(?:DSML|function)\s*[|｜]\s*invoke\s+name=/i;

function unparsedToolMarkup(obj) {
  if (!obj || typeof obj !== 'object' || !Array.isArray(obj.choices) || !obj.choices.length) return false;
  const msg = obj.choices[0].message || {};
  if (Array.isArray(msg.tool_calls) && msg.tool_calls.length) return false;
  const content = typeof msg.content === 'string' ? msg.content : '';
  // Only flag it when the markup actually parses into a tool call — a reply that
  // merely talks about tool calls must pass through untouched.
  return content.length > 0 && content.length < 8000 && parseToolCallMarkup(content) !== null;
}

// ---------------------------------------------------------------------------
// STREAM-path transcoder: same DSML leak, but converted instead of forwarded.
// DeepSeek V4 hands sometimes emit the tool call as raw DSML *content* with
// finish "stop". The client would render that markup in the chat, so we hold
// back content deltas only while they still look like the start of a DSML block
// (reasoning and normal text keep streaming live), then replace the block with
// real tool_calls deltas and finish_reason "tool_calls". Anything that does not
// parse falls back to the old pass-through behaviour.
// ---------------------------------------------------------------------------
const DSML_INVOKE_RE = /<\s*[|｜]\s*(?:DSML|function)\s*[|｜]\s*invoke\s+name\s*=\s*"([^"]*)"\s*>([\s\S]*?)<\s*\/[|｜]\s*(?:DSML|function)\s*[|｜]\s*invoke\s*>/gi;
const DSML_PARAM_RE = /<\s*[|｜]\s*(?:DSML|function)\s*[|｜]\s*parameter\s+name\s*=\s*"([^"]*)"(?:\s+string\s*=\s*"([^"]*)")?\s*>([\s\S]*?)<\s*\/[|｜]\s*(?:DSML|function)\s*[|｜]\s*parameter\s*>/gi;
const DSML_CLOSE_CALLS = /<\s*\/[|｜]\s*(?:DSML|function)\s*[|｜]\s*(?:tool_)?calls\s*>/i;

/** True while the content seen so far could still turn into tool-call markup. */
const MARKUP_STARTS = ['<｜DSML', '<|DSML', '<｜tool', '<|tool', '<｜function', '<|function', '<tool_call', '<function', '<:tool', '<:function', '```tool', '```function'];
// Any angle-bracket-ish opener may start markup: ASCII `<`, fullwidth `＜`,
// CJK `〈《`, typographic `‹«`. A reply that begins with one is held until it
// proves to be plain text (or the hold cap below kicks in).
const ANGLE_OPEN = /^[<＜〈《‹«]/;

function mayBecomeToolMarkup(text) {
  const t = text.replace(/^\s+/, '');
  if (!t) return true;
  if (ANGLE_OPEN.test(t)) return true;
  const head = t.slice(0, 12);
  return MARKUP_STARTS.some((p) => p.startsWith(head) || t.startsWith(p));
}

/** Parse a DSML tool-call block into OpenAI [{name, arguments}] pairs. */
function parseDsmlToolCalls(text) {
  if (!DSML_MARKUP.test(text)) return null;
  const calls = [];
  const invokeRe = new RegExp(DSML_INVOKE_RE.source, 'gi');
  let im;
  while ((im = invokeRe.exec(text))) {
    const params = {};
    const paramRe = new RegExp(DSML_PARAM_RE.source, 'gi');
    let pm;
    while ((pm = paramRe.exec(im[2]))) {
      const isString = String(pm[2] ?? 'true').toLowerCase() !== 'false';
      let value = pm[3];
      if (!isString) { try { value = JSON.parse(pm[3]); } catch { /* keep raw */ } }
      params[pm[1]] = value;
    }
    calls.push({ name: im[1], arguments: JSON.stringify(params) });
  }
  return calls.length ? calls : null;
}

// Two more dialects seen from the same hands: `<tool_call> …</tool_call>` and
// `<tool_call name="x">…</tool_call>`. Both carry name + JSON arguments.
const FN_OPEN = /<\s*[|｜:›]?\s*(?:function|tool_call)\s*[|｜]?\s*(?:invoke\s+|call\s+)?(?:name\s*=\s*"([^"]*)")?\s*>/i;
const FN_CLOSE = /<\s*\/\s*[|｜:›]?\s*(?:function|tool_call)\s*[|｜]?\s*(?:invoke\s+|call\s*)?\s*>/i;

function jsonArgs(value) {
  const raw = String(value ?? '').trim();
  if (!raw) return JSON.stringify({});
  try { return JSON.stringify(JSON.parse(raw)); } catch { /* not JSON */ }
  // tolerate an unterminated tail (stream cut mid-arguments)
  for (let cut = raw.length - 1; cut > 0; cut--) {
    if (raw[cut] !== '}' && raw[cut] !== ']' && raw[cut] !== '"' && raw[cut] !== ',') continue;
    try { return JSON.stringify(JSON.parse(raw.slice(0, cut + 1))); } catch { /* next */ }
  }
  return null;
}

/** Best-effort parser for tool calls that arrived as plain text. */
function parsePlainToolCall(text) {
  const t = String(text || '').trim();
  if (!t || !FN_OPEN.test(t)) return null;
  const open = t.match(FN_OPEN);
  // The name may live in the tag (`<tool_call name="x">`) or only inside the
  // JSON body (`<:tool_call>{"name":"x",…}`) — accept both.
  const name = open[1] || (t.match(/name\s*=\s*"([^"]*)"/i) || [])[1] || '';
  const rest = t.slice((open.index || 0) + open[0].length);
  const closeIdx = rest.search(FN_CLOSE);
  const inner = (closeIdx === -1 ? rest : rest.slice(0, closeIdx)).trim();
  const calls = [];
  const named = /^"([^"]+)"\s*:/.exec(inner); // {"name":"x", ...} without the brace
  if (named && !inner.startsWith('{')) {
    const args = jsonArgs(`{${inner}}`);
    if (args) calls.push({ name: named[1], arguments: args });
  } else {
    const obj = jsonArgs(inner);
    if (obj) {
      let parsed;
      try { parsed = JSON.parse(obj); } catch { parsed = null; }
      const fn = parsed && typeof parsed === 'object' && parsed.function && typeof parsed.function === 'object' ? parsed.function : null;
      if (parsed && typeof parsed === 'object' && parsed.name) {
        calls.push({ name: String(parsed.name), arguments: JSON.stringify(parsed.arguments ?? {}) });
      } else if (fn && fn.name) {
        calls.push({ name: String(fn.name), arguments: JSON.stringify(fn.arguments ?? {}) });
      } else if (parsed && typeof parsed === 'object' && name && Object.keys(parsed).length === 1 && 'arguments' in parsed) {
        calls.push({ name, arguments: JSON.stringify(parsed.arguments ?? {}) }); // {"arguments":{…}} wrapper
      } else if (parsed && typeof parsed === 'object' && name) {
        calls.push({ name, arguments: JSON.stringify(parsed) });
      }
    }
  }
  return calls.length ? calls : null;
}

/** Parse whatever tool-call markup the hand produced as text. */
function parseToolCallMarkup(text) {
  return parseDsmlToolCalls(text) || parsePlainToolCall(text);
}

const newCallId = () => `call_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;

/** State machine sitting between an upstream SSE body and the client. */
function makeToolStreamRelay(res, hadTools) {
  const decoder = new StringDecoder('utf8');
  let pending = '';   // bytes not yet split into whole SSE events
  let held = '';      // raw content events waiting for a DSML/plain decision
  let contentBuf = '';
  let state = 'undecided'; // undecided | dsml | plain | raw | awaiting-finish | done
  let tail = '';

  const forward = (raw) => { if (!raw) return; tail += raw; res.write(raw); };
  const emit = (obj) => forward(`data: ${JSON.stringify(obj)}\n\n`);
  const flushHeld = () => { const h = held; held = ''; forward(h); };

  function emitToolCalls(calls) {
    calls.forEach((c, i) => {
      emit({
        choices: [{ index: 0, delta: { tool_calls: [{ index: i, id: newCallId(), type: 'function', function: { name: c.name, arguments: c.arguments } }] } }],
      });
    });
  }

  function finishWithToolCalls(usage) {
    const obj = { choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }] };
    if (usage) obj.usage = usage;
    emit(obj);
    state = 'done';
  }

  /** Settle a held DSML block: 'converted' (tool_calls emitted) or 'fallback'
   * (unparseable — the raw events are released and pass through as before). */
  function resolveDsml() {
    const calls = hadTools ? parseToolCallMarkup(contentBuf) : null;
    if (!calls) {
      state = 'raw';
      flushHeld();
      return 'fallback';
    }
    held = ''; // the raw markup is replaced by the synthesized tool calls
    emitToolCalls(calls);
    state = 'awaiting-finish';
    return 'converted';
  }

  function handleEvent(raw) {
    if (state === 'done') return; // after our own finish: drop the rest
    const norm = raw.replace(/\r\n/g, '\n');
    const dataLines = norm.split('\n').filter((l) => l.startsWith('data:'));
    if (!dataLines.length) { forward(norm); return; } // comments / event: lines
    const payload = dataLines.map((l) => l.slice(5).trim()).join('');
    if (payload === '[DONE]') {
      if (state === 'dsml') resolveDsml();
      if (state === 'awaiting-finish') { finishWithToolCalls(undefined); return; }
      if (state === 'done') return;
      forward(norm);
      return;
    }
    let obj;
    try { obj = JSON.parse(payload); } catch { forward(norm); return; }
    if (obj.error) { forward(norm); return; }
    const choice = Array.isArray(obj.choices) ? obj.choices[0] : null;
    const delta = choice && choice.delta ? choice.delta : null;
    if (!delta) { forward(norm); return; } // usage-only or malformed chunk

    if (Array.isArray(delta.tool_calls) && delta.tool_calls.length) {
      if (state === 'awaiting-finish' || state === 'done') return; // already synthesized
      if (state === 'dsml') { state = 'plain'; flushHeld(); }
      forward(norm);
      return;
    }

    if (typeof delta.content === 'string' && delta.content.length) {
      contentBuf += delta.content;
      if (state === 'plain' || state === 'raw') { forward(norm); return; }
      if (state === 'awaiting-finish') return; // stray text after the call: drop
      if (state === 'undecided' && (!hadTools || !mayBecomeToolMarkup(contentBuf))) {
        state = 'plain';
        flushHeld();
        forward(norm);
        return;
      }
      state = 'dsml';
      held += norm;
      if (DSML_CLOSE_CALLS.test(contentBuf) || FN_CLOSE.test(contentBuf)) resolveDsml();
      else if (contentBuf.length > 16_384) { // hold cap: release rather than stall a long reply
        state = 'plain';
        flushHeld();
      }
      return;
    }

    if (choice.finish_reason) {
      if (state === 'dsml') { resolveDsml(); if (state !== 'awaiting-finish') { forward(norm); return; } }
      if (state === 'awaiting-finish') { finishWithToolCalls(obj.usage); return; }
      forward(norm); // plain pass-through keeps the upstream finish reason
      if (state === 'undecided') state = 'plain';
      return;
    }
    forward(norm); // reasoning / role / everything else streams live
  }

  return {
    write(chunk) {
      pending += typeof chunk === 'string' ? chunk : decoder.write(chunk);
      let i;
      while ((i = pending.indexOf('\n\n')) !== -1) {
        const ev = pending.slice(0, i + 2);
        pending = pending.slice(i + 2);
        handleEvent(ev);
      }
    },
    /** Stream ended: settle any held block, then hand the buffered text back. */
    end() {
      pending += decoder.end();
      if (pending.trim()) handleEvent(pending);
      pending = '';
      if (state === 'dsml') resolveDsml();
      if (state === 'awaiting-finish') finishWithToolCalls(undefined);
      return tail;
    },
    get tail() { return tail; },
  };
}

/** Scan the first SSE event(s) for an error payload before anything is sent. */
function streamErrorShaped(text) {
  const whole = text.trim();
  if (whole.startsWith('{')) {
    try {
      const obj = JSON.parse(whole);
      const bad = errorShapedPayload(obj);
      if (bad) return bad;
    } catch { /* not a single JSON body */ }
  }
  for (const line of text.split(/\r?\n/)) {
    const m = /^data:\s*(\{.*\})\s*$/.exec(line.trim());
    if (!m) continue;
    try {
      const obj = JSON.parse(m[1]);
      const bad = errorShapedPayload(obj);
      if (bad) return bad;
    } catch { /* partial event; the next read completes it */ }
  }
  return '';
}

/** A chat payload with a choices[] entry but no text and no tool calls is unusable. */
function emptyAnswer(obj) {
  // A non-JSON 200 body or an empty choices[] is not an answer.
  if (!obj || typeof obj !== 'object') return true;
  if (!Array.isArray(obj.choices) || !obj.choices.length) return true;
  const msg = obj.choices[0]?.message || {};
  const hasContent = typeof msg.content === 'string' && msg.content.trim().length > 0;
  const hasTools = Array.isArray(msg.tool_calls) && msg.tool_calls.length > 0;
  // Reasoning-only replies are real answers for reasoner hands (subq/kimi):
  // the client renders reasoning_content, so do not park the hand as "empty".
  const hasReasoning = (typeof msg.reasoning_content === 'string' && msg.reasoning_content.trim().length > 0)
    || (typeof msg.reasoning === 'string' && msg.reasoning.trim().length > 0);
  return !hasContent && !hasTools && !hasReasoning;
}

function isCooling(id) {
  const entry=byId.get(id);
  if (entry && pauses) for(const key of quotaKeys(entry,entry.model)) {
    const until=pauses.until(key);
    if(until>(cooldown.get(id)?.until||0)) cooldown.set(id,{until,reason:'quota',key});
  }
  const c = cooldown.get(id);
  if (!c) return false;
  if (Date.now() >= c.until) { cooldown.delete(id); return false; }
  return true;
}

function park(entry, ms, reason, headers) {
  const key=reason==='quota' && quotaKeys && headers ? quotaKeys(entry,entry.model,headers)[0] : entry.provider;
  if (reason==='quota') pauses?.hold(key,Date.now()+ms);
  if (cooldown.get(entry.id)?.until > Date.now()+ms) return;
  cooldown.set(entry.id, { until: Date.now() + ms, reason, key });
  LOG(`park ${entry.id} for ${Math.round(ms / 1000)}s (${reason})`);
}

/** Pick the ordered list of entries to try for this request's model hint. */
function pickOrder(modelHint) {
  const hint = String(modelHint || '').trim();
  if (hint && byId.has(hint)) return [byId.get(hint)];
  const tier = hint === 'strong' || hint === 'architect' ? 'strong'
    : (hint === 'orchestrator' || hint === 'top' || hint === 'infinall') ? 'orchestrator'
    : 'free';
  const order = [];
  const seen = new Set();
  // Always drain the chosen tier first, then fall back to the other tiers so a hard
  // task still runs when the whole free shelf is cooling down (and vice versa).
  // The orchestrator tier is only entered on an explicit top/orchestrator hint —
  // strong/free requests never silently spend infinall credits.
  const tierOrder = tier === 'orchestrator' ? ['orchestrator', 'strong', 'free']
    : tier === 'strong' ? ['strong', 'free']
    : ['free', 'strong'];
  for (const t of tierOrder) {
    const list = pools[t].filter((e) => !handExpired(e.id));
    if (!list.length) continue;
    const start = cursor[t] % list.length;
    const rotated = [];
    for (let i = 0; i < list.length; i++) rotated.push(list[(start + i) % list.length]);
    // Strong leads with the widest window (subq-savant, 4M): a long mission must
    // not die on a 1M hand while the 4M hand sits healthy further down the list.
    // Stable sort keeps the rotation alive between hands of equal window.
    if (t === 'strong') rotated.sort((a, b) => entryLimit(b).context - entryLimit(a).context);
    for (const e of rotated) {
      if (!seen.has(e.id)) { seen.add(e.id); order.push(e); }
    }
    cursor[t] = (start + 1) % list.length;
  }
  return order; // recheck cooldown at dispatch, including explicit hands
}

function quotaPause(headers, limited) {
  let delay = 0;
  const retry = headers.get('retry-after');
  if (retry) delay = /^\d+(\.\d+)?$/.test(retry) ? Number(retry)*1000 : Date.parse(retry)-Date.now();
  if (!Number.isFinite(delay)) delay = 0;
  for (const suffix of ['', '-requests', '-tokens']) {
    if (headers.get('x-ratelimit-remaining'+suffix) !== '0') continue;
    limited = true;
    const reset = headers.get('x-ratelimit-reset'+suffix) || '';
    if (/^\d+$/.test(reset)) {
      const n=Number(reset);
      delay=Math.max(delay, n>1e12?n-Date.now():n>1e9?n*1000-Date.now():n*1000);
    } else if (/^(?:\d+(?:\.\d+)?(?:ms|s|m|h))+$/.test(reset)) {
      let ms=0;
      for (const [,n,unit] of reset.matchAll(/(\d+(?:\.\d+)?)(ms|s|m|h)/g)) ms+=Number(n)*({ms:1,s:1000,m:60000,h:3600000})[unit];
      delay=Math.max(delay,ms);
    }
  }
  // A reset hint may be hours away (daily quota) but is often bogus: cap the
  // pause so a wrong hint costs one cheap retry, not half a day of a live hand.
  const cap = Number(process.env.ROUTER_MAX_QUOTA_MS || 15 * 60_000);
  return limited ? Math.min(delay > 0 ? delay : COOLDOWN_RATE_LIMIT_MS, cap) : 0;
}

/** A capacity notice may name its own reset ("in about 26h 1m"). Honouring it
 *  avoids pointless retries every 15 minutes while the window is still full. */
function capacityPause(text) {
  const m = /(?:in about|try again in|after)\s+(\d+)\s*h(?:ours?)?(?:\s*(\d+)\s*m(?:in)?)?/i.exec(text)
    || /(?:in about|try again in)\s+(\d+)\s*m(?:in)?/i.exec(text);
  if (!m) return 0;
  const ms = m[2] !== undefined
    ? (Number(m[1]) * 3600 + Number(m[2]) * 60) * 1000
    : (/h/i.test(m[0].slice(0, 40)) ? Number(m[1]) * 3600_000 : Number(m[1]) * 60_000);
  return Math.min(ms, 24 * 3600_000);
}

function parkPayload(entry, headers, why) {
  const own = capacityPause(why);
  if (own > 0) park(entry, own, 'quota', headers);
  else if (/\b429\b|rate.limit.exceeded|quota.exceeded|capacity|превышен лимит запросов/i.test(why)) {
    park(entry, quotaPause(headers, true), 'quota', headers);
  } else park(entry, COOLDOWN_ERROR_MS, `error-body: ${why.slice(0, 120)}`);
}

function classify(status, errText) {
  if (status === 429) return { retry: true, ms: COOLDOWN_RATE_LIMIT_MS, reason: '429 rate-limit' };
  if (status === 401 || status === 403) {
    // Entitlement gate ("model_not_granted", "offered to a selected audience"):
    // hours, not minutes, or the hand wastes a rotation slot every 10 minutes.
    if (/model_not_granted|selected audience|not (?:have|includes?) access to (?:this |the )?model|no access/i.test(errText || '')) {
      return { retry: true, ms: COOLDOWN_DISABLED_MS, reason: `model not granted${errText ? `: ${errText.slice(0, 100)}` : ''}` };
    }
    return { retry: true, ms: COOLDOWN_AUTH_MS, reason: `auth ${status}` };
  }
  if (status === 408 || status === 425) return { retry: true, ms: COOLDOWN_ERROR_MS, reason: `transient ${status}` };
  if (status >= 500) return { retry: true, ms: COOLDOWN_ERROR_MS, reason: `server ${status}` };
  if (status === 400 || status === 404 || status === 422) {
    // A retired/renamed model never recovers — park it for hours, not seconds.
    if (/disabl|decommission|retir|not found|does not exist|unknown model|no such model/i.test(errText || '')) {
      return { retry: true, ms: COOLDOWN_DISABLED_MS, reason: `model retired${errText ? `: ${errText.slice(0, 120)}` : ''}` };
    }
    // Only a model-level rejection is worth PARKING this hand. A malformed
    // request (bad tools/params) fails identically everywhere, so the pool must
    // not be cooled down for it. But "identically everywhere" is not guaranteed:
    // providers answer 400 provider_rejected for hand-specific limits too (e.g. a
    // 929k-token prompt the hand's real window cannot hold). Try the next hand
    // WITHOUT parking; handleChat caps these attempts so a genuinely bad payload
    // still fails fast and comes back as the provider's own 4xx.
    if (/unavailable|недоступна|not available|model/i.test(errText || '')) {
      return { retry: true, ms: COOLDOWN_ERROR_MS, reason: `reject ${status}${errText ? `: ${errText.slice(0, 120)}` : ''}` };
    }
    return { retry: true, ms: 0, park: false, reason: `client ${status}` };
  }
  return { retry: false, ms: 0, reason: `http ${status}` };
}

async function callOnce(entry, body, wantStream, signal) {
  const res = await fetch(`${entry.baseUrl}/chat/completions`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${entry.apiKey}`,
    },
    body: JSON.stringify({ ...body, model: entry.model, stream: wantStream }),
    signal,
  });
  return res;
}

// ---------------------------------------------------------------------------
// HTTP HANDLERS
// ---------------------------------------------------------------------------

let quality, workerRequests=0;
async function handleChat(req, res) {
  const raw = await readBody(req);
  let body;
  try { body = JSON.parse(raw || '{}'); } catch { return sendJson(res, 400, { error: { message: 'invalid JSON body' } }); }

  const wantStream = body.stream === true;
  const hadTools = Array.isArray(body.tools) && body.tools.length > 0;
  const fullOrder = pickOrder(body.model);
  // Capacity filter: never hand a long-context request to a model whose window
  // cannot hold it (the old behaviour surfaced as an opaque upstream 400 after
  // the request was already billed). The 0.92 margin covers estimator drift.
  const need = estimateTokens(body);
  const fits = (e) => Math.floor(entryLimit(e).context * 0.92) >= need;
  const order = fullOrder.filter(fits);
  // Keep one in five worker calls on round-robin so newcomers get observations.
  // `architect`: quality-first always (no rotation), so the best measured hand
  // leads while the rest of the pool remains a live fallback.
  if (String(body.model || '') === 'architect' && order.length > 1) {
    try {
      const {openQuality,prioritize} = await import('./lib/quality.mjs');
      quality ??= openQuality();
      prioritize(order,quality.list());
    } catch (e) { LOG('quality unavailable:',e.code); }
  }
  const preferred = req.headers['x-forge-prefer'];
  const choice = order.findIndex(e=>e.id===preferred && e.tier===order[0].tier);
  if (req.headers['x-forge-role']==='worker' && choice>=0 && !isCooling(preferred)) {
    order.unshift(...order.splice(choice,1));
  } else if (req.headers['x-forge-role']==='worker' && order.length>1 && ++workerRequests%5!==0 &&
      (!process.env.ROUTER_CONFIG || process.env.ATLAS_QUALITY_DB)) {
    try {
      const {openQuality,prioritize} = await import('./lib/quality.mjs');
      quality ??= openQuality();
      prioritize(order,quality.list());
    } catch (e) { LOG('quality unavailable:',e.code); }
  }
  if (!order.length) {
    const maxCtx = fullOrder.length
      ? Math.max(...fullOrder.map((e) => entryLimit(e).context))
      : DEFAULT_LIMIT.context;
    return sendJson(res, 413, {
      error: {
        message: `request is ~${need} tokens (prompt + max_tokens), but the largest available window for "${body.model || 'auto'}" is ${maxCtx}. Compact the session or choose a model with a bigger context.`,
        estimated_tokens: need,
        max_context: maxCtx,
      },
    });
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  // An explicitly pinned hand is the caller's choice: still try it once when
  // cooling (desperate final try), instead of answering "no upstream tried".
  const explicit = order.length === 1 && order[0].id === String(body.model || '').trim();
  let lastErr = { status: 502, text: 'no upstream tried' };
  // Client-error fall-through budget: enough to skip a hand that rejects this
  // particular payload, small enough that a malformed request is not replayed
  // across the whole 50+ hand pool.
  let clientRejects = 0;
  // Cover the whole strong tier: the first few hands can share one provider
  // limit (samp subq ×3) and still reject before the hand that can serve it.
  const MAX_CLIENT_REJECTS = 16;
  const tiers=new Map();
  for (const e of order) if (!tiers.has(e.tier)) tiers.set(e.tier,tiers.size);
  const pinned=req.headers['x-forge-role']==='worker'?preferred:null;
  order.sort((a,b)=>tiers.get(a.tier)-tiers.get(b.tier) || Number(b.id===pinned)-Number(a.id===pinned) || load(a)-load(b));
  for (const entry of order) {
    // A pinned hand may override a soft cooldown, but never an authoritative quota pause.
    if (isCooling(entry.id) && !(explicit && cooldown.get(entry.id)?.reason !== 'quota')) continue;
    const group=service(entry);
    activeServices.set(group,load(entry)+1);
    try {
      const upstream = await callOnce(entry, body, wantStream, controller.signal);
      // Retry-After is authoritative for any status (503/502/408 too), not just 429.
      const pause = quotaPause(upstream.headers, upstream.status === 429 || upstream.status >= 500 || upstream.headers.has('retry-after'));
      if (pause) park(entry,pause,'quota',upstream.headers);
      if (!upstream.ok) {
        const text = await safeText(upstream);
        const cls = classify(upstream.status, text);
        lastErr = { status: upstream.status, text };
        if (cls.retry) {
          if (cls.park === false) {
            clientRejects++;
            LOG(`client ${upstream.status} from ${entry.id} (next hand, no park): ${String(text).slice(0, 160)}`);
            if (clientRejects >= MAX_CLIENT_REJECTS) break;
          } else {
            const own = capacityPause(text); // honour "frees up in about 26h" notices
            if (!pause) park(entry, own || cls.ms, own ? 'quota' : cls.reason);
          }
          continue;
        }
        clearTimeout(timer);
        return sendJson(res, upstream.status, { error: { message: text || `upstream ${upstream.status}` } });
      }

      // Success — stream it straight through, or buffer and rewrite `model`.
      if (wantStream) {
        const reader = upstream.body.getReader();
        const streamHeaders = {
          'content-type': upstream.headers.get('content-type') || 'text/event-stream',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        };
        // Hold the first SSE event (or a small whole body) before committing the
        // response: an error event can then be retried on another hand with
        // nothing sent to the client yet.
        let head = Buffer.alloc(0);
        let started = false;
        let headBad = '';
        let passthrough = null;
        // Sits between upstream and client: passes everything through, except a
        // raw DSML tool-call block, which becomes real tool_calls deltas.
        const relay = makeToolStreamRelay(res, hadTools);
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) {
              if (!started) {
                const text = head.toString('utf8');
                try { passthrough = JSON.parse(text); } catch { passthrough = null; }
                headBad = errorShapedPayload(passthrough);
              }
              break;
            }
            const buf = Buffer.from(value);
            if (started) {
              relay.write(buf);
              continue;
            }
            head = Buffer.concat([head, buf]);
            const text = head.toString('utf8');
            if (!/\r?\n\r?\n/.test(text) && head.length < 16_384) continue;
            headBad = streamErrorShaped(text);
            if (headBad) { try { await reader.cancel(); } catch { /* already gone */ } break; }
            res.setHeader('x-router-served-by', entry.id);
            res.writeHead(200, streamHeaders);
            started = true;
            relay.write(head);
            head = Buffer.alloc(0);
          }
        } catch (e) {
          // Upstream died mid-stream: the client must not mistake a truncated
          // body for a complete answer.
          if (started) {
            try {
              relay.write(`data: ${JSON.stringify({ error: { message: 'upstream stream broke' } })}\n\n`);
              relay.write('data: [DONE]\n\n');
            } catch {}
            const tail = relay.end();
            res.end();
            clearTimeout(timer);
            recordUsage(entry, { usage: usageFromStream(tail) });
            LOG(`served ${entry.id} (stream broke: ${String(e?.message || e).slice(0, 80)})`);
            return;
          }
        }
        if (headBad) {
          parkPayload(entry, upstream.headers, headBad);
          lastErr = { status: 502, text: headBad };
          continue;
        }
        if (!started) {
          // Upstream ignored stream:true and returned one JSON body instead.
          if (passthrough) {
            const bad = errorShapedPayload(passthrough)
              || (hadTools && unparsedToolMarkup(passthrough) ? 'unparsed DSML tool markup in content' : '');
            if (bad || emptyAnswer(passthrough)) {
              const why = bad || 'empty answer';
              parkPayload(entry, upstream.headers, why);
              lastErr = { status: 502, text: why };
              continue;
            }
            const text = head.toString('utf8');
            if (text.trim()) {
              res.setHeader('x-router-served-by', entry.id);
              res.writeHead(200, { 'content-type': 'application/json' });
              res.end(text);
              clearTimeout(timer);
              recordUsage(entry, passthrough);
              LOG(`served ${entry.id} (json-for-stream)`);
              return;
            }
          }
          park(entry, COOLDOWN_ERROR_MS, 'empty stream');
          lastErr = { status: 502, text: 'empty stream' };
          continue;
        }
        const tail = relay.end();
        res.end();
        clearTimeout(timer);
        recordUsage(entry, { usage: usageFromStream(tail) });
        LOG(`served ${entry.id} (stream)`);
        return;
      }

      const text = await safeText(upstream);
      let json;
      try { json = JSON.parse(text); } catch { json = null; }
      // A 200 carrying an error text / no answer is a failed hand, not a reply.
      // Same for a tool call left behind as raw DSML markup in the content.
      const bad = errorShapedPayload(json) || (hadTools && unparsedToolMarkup(json) ? 'unparsed DSML tool markup in content' : '');
      if (bad || emptyAnswer(json)) {
        const why = bad || 'empty answer';
        parkPayload(entry, upstream.headers, why);
        lastErr = { status: 502, text: why };
        continue;
      }
      clearTimeout(timer);
      if (json) { json.model = entry.id; json._served_by = entry.id; }
      recordUsage(entry, json);
      LOG(`served ${entry.id}`);
      res.setHeader('x-router-served-by', entry.id);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(json ? JSON.stringify(json) : text);
      return;
    } catch (err) {
      if (controller.signal.aborted) break;
      park(entry, COOLDOWN_ERROR_MS, `network: ${err?.message || err}`);
      lastErr = { status: 502, text: String(err?.message || err) };
      continue;
    } finally {
      activeServices.set(group,load(entry)-1);
    }
  }

  clearTimeout(timer);
  if (order.every(e=>isCooling(e.id)) && order.some(e=>cooldown.get(e.id)?.reason==='quota')) {
    const wait = Math.max(1,Math.ceil((Math.min(...order.map(e=>cooldown.get(e.id).until))-Date.now())/1000));
    res.setHeader('Retry-After',String(wait));
    return sendJson(res,429,{error:{message:'No eligible hand ready',retry_after:wait}});
  }
  const cooled = all.filter((e) => isCooling(e.id)).map((e) => e.id);
  LOG(`ALL ENTRIES FAILED — last=${lastErr.status} ${String(lastErr.text).slice(0, 160)}`);
  // A huge prompt rejected by every live hand is usually a capacity problem, not
  // a malformed request: smaller hands answer 400 while the only hand with a
  // real big window sits out a short quota pause. Tell the caller to wait for it
  // instead of returning a misleading 400.
  if (need > 262_144 && lastErr.status >= 400 && lastErr.status < 500) {
    const coolingFits = order.filter((e) => isCooling(e.id) && cooldown.get(e.id)?.reason === 'quota');
    if (coolingFits.length) {
      const wait = Math.max(1, Math.ceil((Math.min(...coolingFits.map((e) => cooldown.get(e.id).until)) - Date.now()) / 1000));
      res.setHeader('Retry-After', String(wait));
      LOG(`large prompt rejected by live hands — waiting ${wait}s for ${coolingFits.map((e) => e.id).join(', ')}`);
      return sendJson(res, 429, {
        error: { message: `the hands that can take this request are cooling; retry in ${wait}s`, retry_after: wait, last: String(lastErr.text).slice(0, 300) },
      });
    }
  }
  // If the last thing every tried hand said was a client error (400/404/422),
  // keep that status: a 502 hides the provider's real message and makes the
  // caller retry blindly. 5xx/network failures still collapse to 502.
  if (lastErr.status >= 400 && lastErr.status < 500) {
    return sendJson(res, lastErr.status, { error: { message: String(lastErr.text).slice(0, 4000) } });
  }
  sendJson(res, 502, {
    error: { message: `all pool entries failed (last: ${lastErr.status} ${String(lastErr.text).slice(0, 200)})` },
    cooling: cooled,
  });
}

function handleModels(_req, res) {
  const data = all.map((e) => ({
    id: e.id, object: 'model', owned_by: e.provider, tier: e.tier,
    limit: entryLimit(e),
  }));
  // Aliases T3MP3ST / the UI can request without knowing the pool. Their context
  // follows the real fallback chain in pickOrder(); handleChat only picks a hand
  // that fits, so the advertised size is the biggest window actually reachable.
  const free = aliasLimit('free', 'strong'), strong = aliasLimit('strong', 'free'), orch = aliasLimit('orchestrator', 'strong', 'free');
  data.unshift({ id: 'auto', object: 'model', owned_by: 'router', tier: 'free', limit: free });
  data.unshift({ id: 'strong', object: 'model', owned_by: 'router', tier: 'strong', limit: strong });
  data.unshift({ id: 'architect', object: 'model', owned_by: 'router', tier: 'strong', limit: strong });
  data.unshift({ id: 'orchestrator', object: 'model', owned_by: 'router', tier: 'orchestrator', limit: orch });
  sendJson(res, 200, { object: 'list', data });
}

function handleHealth(_req, res) {
  const now = Date.now();
  const entries = all.map((e) => {
    isCooling(e.id);
    const c = cooldown.get(e.id);
    const cooldownMs = c && c.until > now ? c.until - now : 0;
    return { id: e.id, tier: e.tier, cooling: cooldownMs > 0, cooldownMs, reason: cooldownMs ? c.reason : null, expired: handExpired(e.id),
      service:service(e), active:load(e), quotaScope:c?.reason!=='quota'?null:c.key===e.id?'model':c.key?.startsWith('service:')?'service':'config' };
  });
  const hot = entries.filter((e) => !e.cooling).length;
  sendJson(res, 200, {
    ok: hot > 0,
    pool: { total: entries.length, hot, cooling: entries.length - hot },
    free: pools.free.length,
    strong: pools.strong.length,
    orchestrator: pools.orchestrator.length,
    config: cfgPath,
    entries,
  });
}

// ---------------------------------------------------------------------------
// PLUMBING
// ---------------------------------------------------------------------------

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

async function safeText(res) {
  try { return await res.text(); } catch { return ''; }
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  // Headers may already be sent (stream started, then a late error path):
  // writeHead would throw ERR_HTTP_HEADERS_SENT and kill the process.
  if (res.headersSent) { try { res.end(); } catch {} return; }
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) });
  res.end(body);
}

const server = createServer((req, res) => {
  const url = new URL(req.url, `http://${HOST}:${PORT}`);
  if (req.method === 'POST' && (url.pathname === '/v1/chat/completions' || url.pathname === '/chat/completions')) return void handleChat(req, res);
  if (req.method === 'GET' && (url.pathname === '/v1/models' || url.pathname === '/models')) return void handleModels(req, res);
  if (req.method === 'GET' && (url.pathname === '/health' || url.pathname === '/')) return void handleHealth(req, res);
  return void sendJson(res, 404, { error: { message: `no route ${req.method} ${url.pathname}` } });
});

server.listen(PORT, HOST, () => {
  LOG(`listening on http://${HOST}:${PORT}/v1  |  free=${pools.free.length} strong=${pools.strong.length} orchestrator=${pools.orchestrator.length} | config=${cfgPath}`);
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => { LOG('shutting down'); server.close(() => process.exit(0)); });
}
