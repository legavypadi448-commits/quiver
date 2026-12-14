#!/usr/bin/env node
// Manual chat against a running quiver server.
//   node cli.mjs "привет" [--model auto|strong|<hand-id>] [--url http://127.0.0.1:8790/v1]
// Streaming output, like a normal CLI assistant.
const argv = process.argv.slice(2);
const arg = (k, d) => { const i = argv.indexOf(k); return i >= 0 ? argv[i + 1] : d; };
const model = arg('--model', 'auto');
const base = arg('--url', process.env.QUIVER_URL || 'http://127.0.0.1:8790/v1').replace(/\/+$/, '');
const prompt = argv.filter((a, i) => !a.startsWith('--') && argv[i - 1] !== '--model' && argv[i - 1] !== '--url').join(' ');
if (!prompt) {
  console.error('usage: node cli.mjs "prompt" [--model auto|strong|<hand>] [--url http://127.0.0.1:8790/v1]');
  process.exit(1);
}
const r = await fetch(base + '/chat/completions', {
  method: 'POST', headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ model, stream: true, messages: [{ role: 'user', content: prompt }] }),
});
if (!r.ok) {
  console.error(`HTTP ${r.status}: ${(await r.text()).slice(0, 300)}`);
  process.exit(1);
}
const served = r.headers.get('x-router-served-by');
if (served) console.error(`[${served}]`);
let buf = '';
for await (const chunk of r.body) {
  buf += Buffer.from(chunk).toString('utf8');
  let i;
  while ((i = buf.indexOf('\n\n')) >= 0) {
    const event = buf.slice(0, i); buf = buf.slice(i + 2);
    for (const line of event.split('\n')) {
      if (!line.startsWith('data:')) continue;
      const p = line.slice(5).trim();
      if (p === '[DONE]') continue;
      try {
        const d = JSON.parse(p).choices?.[0]?.delta || {};
        if (d.content) process.stdout.write(d.content);
        if (d.reasoning_content) process.stderr.write(d.reasoning_content);
      } catch {}
    }
  }
}
process.stdout.write('\n');
