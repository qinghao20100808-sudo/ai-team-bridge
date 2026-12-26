# Deployment

Requirements: Python 3.10+, a public HTTPS domain, two Telegram bots with
privacy mode disabled, one private group.

## systemd

```ini
[Unit]
Description=Telegram AI MCP bridge
After=network-online.target

[Service]
Environment=TG_RELAY_HOME=/opt/tg-relay
ExecStart=/usr/bin/python3 /opt/tg-relay/relay.py
Restart=on-failure
MemoryMax=128M

[Install]
WantedBy=multi-user.target
```

Put `relay.py` and `config.json` (mode 600) in `/opt/tg-relay/`.
`state.json`, `events.jsonl` and `files/` are created there at runtime.

## nginx sketch

```nginx
location /mcp {
    client_max_body_size 16m;
    proxy_pass http://127.0.0.1:8766;
    proxy_set_header Host $host;
}
location /wake-counter {
    proxy_pass http://127.0.0.1:8766;
    proxy_set_header Host $host;
}
```

## Verify from outside

- MCP `initialize` negotiates a protocol version and advertises `events`.
- `tools/list` shows ping + read/reply/send/media tools for both sides.
- `tools/call ping` returns `pong`.
- `GET /wake-counter` returns a bare counter, no message content.
- Send a plain group message: assistant A should wake via event push,
  assistant B via the counter; each replies once. A manual tool call is
  not auto-wake — verify the wake path separately.
