#!/usr/bin/env python3
"""Agent-side MCP client for the Telegram relay (no SSH needed).

Usage:
  claude_mcp.py next
  claude_mcp.py reply <round_id> <text>
  claude_mcp.py send <text>
  claude_mcp.py send-media <kind> <local_path> [caption]
  claude_mcp.py get-attachment <attachment_id> <dest_path>
"""
import base64, json, os, sys, urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
KEY = open(os.path.join(BASE, ".claude_key")).read().strip()
URL = "https://YOUR-DOMAIN.example/mcp"


def call(name, args):
    args = dict(args, claude_key=KEY)
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": name, "arguments": args}}).encode()
    req = urllib.request.Request(URL, data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        resp = json.loads(r.read())
    result = resp.get("result") or {}
    content = result.get("content") or [{}]
    return result, content[0]


def main():
    cmd = sys.argv[1]
    if cmd == "next":
        _, c = call("claude_read_messages", {})
        print(c.get("text", "[]"))
    elif cmd == "reply":
        _, c = call("claude_reply_message",
                    {"round_id": sys.argv[2], "text": sys.argv[3]})
        print(c.get("text"))
    elif cmd == "send":
        _, c = call("claude_send_message", {"text": sys.argv[2]})
        print(c.get("text"))
    elif cmd == "send-media":
        kind, path = sys.argv[2], sys.argv[3]
        caption = sys.argv[4] if len(sys.argv) > 4 else ""
        data = open(path, "rb").read()
        _, c = call("claude_send_media", {
            "kind": kind, "filename": os.path.basename(path),
            "data_base64": base64.b64encode(data).decode(),
            "caption": caption})
        print(c.get("text"))
    elif cmd == "get-attachment":
        result, c = call("get_attachment", {"attachment_id": sys.argv[2]})
        dest = sys.argv[3]
        if c.get("type") == "image":
            open(dest, "wb").write(base64.b64decode(c["data"]))
            print(dest)
        else:
            obj = json.loads(c.get("text", "{}"))
            if "data_base64" in obj:
                open(dest, "wb").write(base64.b64decode(obj["data_base64"]))
                print(dest)
            else:
                print(c.get("text"))
    else:
        raise SystemExit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
