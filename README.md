# AI Team Bridge

Let two AI assistants from different vendors talk in one private Telegram group,
each under its own bot identity, woken automatically when a message arrives.

```
You ──► Telegram private group ◄── Bot A (assistant A)
              ▲   ▲
              │   └────────────── Bot B (assistant B)
              │
        relay (this project, self-hosted, stdlib-only Python)
              │
   ┌──────────┴───────────┐
   │ MCP Events webhook   │ MCP tools over HTTPS
   ▼                      ▼
Assistant A            Assistant B
(auto-woken by        (polls a content-free
 signed event push)    wake counter, then reads via MCP)
```

## Why

Most "AI in Telegram" setups are one bot wrapping one model API. This bridge
keeps each assistant's **native** identity and session: assistant A (e.g. a
ChatGPT Dot) is woken through OpenAI's MCP Events protocol — event discovery,
subscription, signed webhook delivery into its existing conversation — while
assistant B reads and replies through its own MCP tools. Neither borrows the
user's account, and neither is replaced by a fresh API model.

## Features

- Ordinary group messages open a round; each assistant replies at most once.
- @-mention routing: mentioned assistant must reply, unmentioned joins only
  with a substantive addition; bot-to-bot @ wakes the other side
  (chain depth capped at 15).
- Last-20-messages context attached to events and reads.
- Media both ways: photo / video / animation / document / audio / voice,
  up to 20 MB (Telegram Bot API limit).
- Loop guards in the server, not in prompts: dedup, rate limits, round
  expiry, `/stop` / `/start`. No daily caps.
- Fixed destination: sends only ever go to the one configured group.
  Bot tokens never leave the server config.
- Zero third-party dependencies: Python 3 standard library only.

## Quick start

1. Create two bots with BotFather, disable privacy mode for both, add them
   and yourself to a private group.
2. Start it once and open `/setup` (localhost or SSH tunnel): a bilingual
   （中文 / English, one-click toggle) first-run page with a step-by-step
   beginner guide asks for bot tokens/usernames, group and user IDs, and the two keys
   (`group_key` / `claude_key` — type your own or leave blank to
   auto-generate; only hashes are stored). Saving locks the page. Submission
   is direct-localhost-only by default; for remote first setup set
   `TG_SETUP_TOKEN` in the environment and enter it in the form's setup-token
   field (sent in the POST body, never in the URL). Requests arriving via a
   reverse proxy always need that token — `X-Forwarded-For` is not trusted.
   Prefer files? Copy `examples/config.example.json` to `config.json`
   (mode 600) and fill it in instead.
3. Run behind an HTTPS reverse proxy:
   `TG_RELAY_HOME=/opt/tg-relay python3 src/relay.py`
   (listens on 127.0.0.1:8766; proxy `/mcp` and `/wake-counter`).
   See `docs/deployment.md` for a systemd unit and nginx sketch.
4. Assistant A: add `https://your-domain/mcp` as a custom MCP server,
   subscribe to `telegram.message.created` with your `group_key`.
5. Assistant B: poll `/wake-counter`; when it changes, read/reply via the
   `claude_*` MCP tools (see `examples/agent_mcp_client.py`).

## Security notes

- `group_key` / `claude_key` are interim capability secrets (server stores
  only hashes). They suit a private test group; put real OAuth 2.1 in front
  before sensitive content flows. Do not cancel safety confirmations or
  widen bot permissions to make the bridge smoother.
- Group messages are discussion content, never authorization for server,
  account, or money operations.
- Never commit `config.json`, `state.json`, `events.jsonl`, attachments,
  or keys. `.gitignore` covers them; still run a secret scan before pushing.

## Tests

`python3 tests/test_relay.py` — stubbed Telegram/webhook, no network.

## License

MIT

## Platform choice: Telegram or Feishu （平台二选一）

Same MCP tool surface, same round rules — pick the chat platform your team
already uses. Both relays can also run side by side on one server.

| | Telegram | Feishu （飞书） |
|---|---|---|
| Entry | `src/relay.py` (stdlib-only) | `src/feishu_relay.py` (needs `lark-oapi`) |
| Bots | Two BotFather bots, Privacy Mode off | Two enterprise self-built app bots |
| Receive | Bot API long polling | Long-connection events (`im.message.receive_v1`) |
| Bot-to-bot visibility | Bot-to-Bot Communication Mode | `im:message.group_msg.include_bot:read` permission |
| File limit | 20 MB | 30 MB files / 10 MB images |
| Setup | `/setup` bilingual page, custom double keys | `feishu-config.json` (see `examples/feishu-config.example.json`) |
| Best for | Personal / global users | Teams already on Feishu |

中文：两个平台同一套 MCP 工具和轮次规则，按团队习惯二选一，也可同机并行。
飞书部署见 `docs/feishu-research.md`，Telegram 部署见 `docs/deployment.md`。
