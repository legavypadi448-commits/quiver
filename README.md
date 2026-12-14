# quiver

One OpenAI-compatible endpoint in front of many providers and models, with
honest quota accounting and rotation. It is the router behind a personal
multi-model agent setup: the agent asks for `auto` or `strong`, quiver picks a
live hand, and a 429 on one provider never fails the request.

## What it does

- OpenAI-compatible `POST /v1/chat/completions` (stream and non-stream) and `GET /v1/models`.
- Pools by intent: `auto` (cheap/free shelf), `strong` (bigger models), `top` (orchestrators).
- Rotation on 429/5xx/network errors; per-hand cooldowns with `Retry-After`,
  `x-ratelimit-*` and scope (`model` / `service` / `provider`) when the provider says so.
- Shared pause memory across restarts (SQLite) so two processes do not hammer a dead key.
- "200 OK is not success": provider error text, empty answers and raw text tool-calls
  (DSML and friends) are detected and retried on another hand.
- Context guard: a request longer than a model's window never goes to that model.
- Optional quality ranking: hands scored by real task results, not by marketing.

## Quick start

```bash
node quiver.mjs            # reads ~/.config/opencode/opencode.jsonc by default
# or
ROUTER_CONFIG=./examples/config.jsonc node quiver.mjs
```

Then point any OpenAI client at it:

```bash
curl http://127.0.0.1:8790/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hi"}]}'
```

Manual chat (streaming CLI) while the server runs:

```bash
node cli.mjs "объясни, что такое resource group" --model strong
```

## Config

`examples/config.jsonc` shows the shape: a `provider` map, each with
`options.baseURL`, `options.apiKey` and a `models` map, plus an optional `pools`
map that assigns provider/models to `free` (`auto`), `strong` (`strong`,
`architect`) and `orchestrator` (`top`). Without `pools`, the built-in
`POOL_SPEC` in `quiver.mjs` is used.

## Tests

```bash
node tests/error-200.test.mjs
```

## Design notes

- Router owns transport: retries, streaming, `Retry-After`, tool-call normalization.
- The pool owns availability: which hand is paused, for how long and why.
- A pinned model is the caller's choice: it is tried once even during a soft
  cooldown, but never during an authoritative quota pause.

## License

MIT
