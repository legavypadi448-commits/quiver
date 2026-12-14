#!/usr/bin/env node
/**
 * test-router-error-200 — pins the "200 OK is not success" contract of llm-router:
 * a provider that answers 200 with an error payload (or an empty chat message)
 * must be parked and the request retried on another hand; if every hand does it,
 * the client gets an honest 502, never the error text disguised as an answer.
 *
 * Uses a mock upstream + a throwaway ROUTER_CONFIG on a private port, so the real
 * router/pool/config is never touched.
 *
 *   node scripts/test-router-error-200.mjs
 * Exit 0 = all assertions pass.
 */
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const REPO = resolve(import.meta.dirname, '..');
const MOCK_PORT = 18891;
const ROUTER_PORT = 18890;

let pass = 0, fail = 0;
const ok = (label, cond, detail) =>
  cond ? (pass++, console.log(`  ✅ ${label}${detail ? ` — ${detail}` : ''}`))
       : (fail++, console.log(`  ❌ ${label}${detail ? ` — ${detail}` : ''}`));

// ── mock upstream: behaviour selected per test via `mode` ────────────────────
let mode = 'json-error';
const mock = createServer((req, res) => {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    let body = {};
    try { body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'); } catch { /* ignore */ }
    const stream = body.stream === true;
    const sse = (obj) => res.write(`data: ${JSON.stringify(obj)}\n\n`);

    if (mode === 'content-error') {
      res.writeHead(200, {'content-type':'application/json'});
      return res.end(JSON.stringify({choices:[{message:{content:'Модель mock-hand сейчас недоступна.'}}]}));
    }
    if (mode === 'capacity-error') {
      // Unleashed-style plan notice: no 429 status, just a capacity message.
      res.writeHead(200, {'content-type':'application/json'});
      return res.end(JSON.stringify({choices:[{message:{content:
        'This request needs more of your Free plan\u2019s 7-day capacity than is left (4% left). It frees up gradually as earlier requests age out, so you can send it in about 26 h 1 min (2026-12-14 22:08 UTC).'}}]}));
    }
    if (mode === 'json-error') {
      // samp-style: transport OK, content is the provider's error text.
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ error: { message: 'Модель mock-hand сейчас недоступна. Открой список моделей.' } }));
    }
    if (mode === 'sse-error') {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      sse({ error: { message: 'rate limit exceeded, retry later' } });
      return res.end();
    }
    if (mode === 'empty') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ choices: [{ index: 0, message: { role: 'assistant', content: '' } }] }));
    }
    // mode === 'ok'
    if (!stream) {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ choices: [{ index: 0, message: { role: 'assistant', content: 'PONG' }, finish_reason: 'stop' }] }));
    }
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
    sse({ choices: [{ index: 0, delta: { role: 'assistant' } }] });
    sse({ choices: [{ index: 0, delta: { content: 'PONG' } }] });
    sse({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] });
    res.write('data: [DONE]\n\n');
    res.end();
  });
});

const tmp = mkdtempSync(join(tmpdir(), 'router-err-'));
const cfg = join(tmp, 'opencode.json');
writeFileSync(cfg, JSON.stringify({
  provider: {
    kiosk: {
      options: { baseURL: `http://127.0.0.1:${MOCK_PORT}/v1`, apiKey: 'test-key' },
      models: { 'deepseek-v4.1-flash-free': { limit: { context: 262144, output: 32768 } } },
    },
  },
}));

let router = null;
const waitForRouter = async () => {
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${ROUTER_PORT}/health`, { signal: AbortSignal.timeout(1000) });
      if (r.ok) return true;
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 200));
  }
  return false;
};

const chat = async (stream) => {
  const r = await fetch(`http://127.0.0.1:${ROUTER_PORT}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'auto', max_tokens: 8, stream, messages: [{ role: 'user', content: 'ping' }] }),
    signal: AbortSignal.timeout(30_000),
  });
  return { status: r.status, body: await r.text(), servedBy: r.headers.get('x-router-served-by'), retryAfter: r.headers.get('retry-after') };
};

try {
  await new Promise((r) => mock.listen(MOCK_PORT, '127.0.0.1', r));
  router = spawn(process.execPath, [join(REPO, 'quiver.mjs')], {
    cwd: REPO,
    env: {
      ...process.env,
      ROUTER_CONFIG: cfg,
      ROUTER_COOLDOWN_ERR_MS:'0',
      ROUTER_COOLDOWN_429_MS:'0',
      ATLAS_QUOTA_DB:'',
      ROUTER_USAGE_FILE:join(tmp,'usage.jsonl'),
      ROUTER_PORT: String(ROUTER_PORT),
      ROUTER_HOST: '127.0.0.1',
      ROUTER_USAGE_URL: 'http://127.0.0.1:9/usage', // fail fast, no side effects
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let routerLog = '';
  router.stdout.on('data', (d) => { routerLog += d; });
  router.stderr.on('data', (d) => { routerLog += d; });

  console.log('\n════ router "200 but error" tests ════\n');
  ok('router booted', await waitForRouter(), routerLog.split('\n').filter(Boolean).slice(-1)[0]);

  // 1. 200 + <RU provider error> on a non-stream request → 502, not an answer.
  mode = 'json-error';
  let r = await chat(false);
  ok('non-stream 200-with-error → 502', r.status === 502, `status=${r.status}`);
  ok('  error text surfaced, not served as content', /недоступна|all pool entries failed/i.test(r.body) && !r.servedBy);

  mode = 'content-error';
  r = await chat(false);
  ok('assistant content containing provider error rejected',r.status===502 && /недоступна/.test(r.body) && !r.servedBy);



  // 2. 200 + SSE error event on a stream request → 502 before any bytes sent.
  mode = 'sse-error';
  r = await chat(true);
  ok('stream 200-with-SSE-error → 502', r.status === 502, `status=${r.status}`);
  ok('  SSE error retried, nothing streamed', /rate limit|all pool entries failed/i.test(r.body));

  // 3. Provider ignores stream:true and returns one JSON error body → 502.
  mode = 'json-error';
  r = await chat(true);
  ok('stream→json 200-with-error → 502', r.status === 502, `status=${r.status}`);

  // 4. 200 with an empty assistant message → 502 (unusable, not an answer).
  mode = 'empty';
  r = await chat(false);
  ok('non-stream empty answer → 502', r.status === 502, `status=${r.status}`);

  // 5. Control: a real 200 answer still passes through (no false positive).
  mode = 'ok';
  r = await chat(false);
  ok('control non-stream answer → 200', r.status === 200 && /PONG/.test(r.body), `status=${r.status}`);
  r = await chat(true);
  ok('control stream answer → 200', r.status === 200 && /PONG/.test(r.body) && !!r.servedBy, `status=${r.status} served-by=${r.servedBy}`);

  // Last: this one parks the only hand for hours, so it must not run earlier.
  // A plan-capacity notice must never reach the client as an answer; the
  // honest reply is 429 + Retry-After from the provider's own reset hint.
  mode = 'capacity-error';
  r = await chat(false);
  ok('plan capacity notice -> 429 with long Retry-After',
    r.status === 429 && Number(r.retryAfter) > 3600 && !r.servedBy,
    `status=${r.status} retry=${r.retryAfter} body=${String(r.body).slice(0, 80)}`);
} finally {
  try { router?.kill(); } catch { /* already gone */ }
  try { mock.close(); } catch { /* already closed */ }
  try { rmSync(tmp, { recursive: true, force: true }); } catch { /* best effort */ }
}

console.log(`\n${fail === 0 ? '✅ ALL PASS' : `❌ ${fail} FAILED`} — ${pass} passed, ${fail} failed\n`);
process.exitCode = fail === 0 ? 0 : 1;
