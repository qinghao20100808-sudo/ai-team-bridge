#!/usr/bin/env python3
"""Local tests for relay.py with Telegram + webhook stubbed. No network."""
import base64
import hashlib
import hmac
import json
import os
import shutil
import sys

HOME = "/tmp/tg-relay-test"
shutil.rmtree(HOME, ignore_errors=True)
os.makedirs(HOME)
os.environ["TG_RELAY_HOME"] = HOME
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

GROUP_KEY = "test-group-key-0123456789"
cfg = {
    "chat_id": -100123, "user_id": 42,
    "bot_ids": {"dot": 1001, "Muse": 1002},
    "group_key_sha256": hashlib.sha256(GROUP_KEY.encode()).hexdigest(),
    "bots": {"dot": {"token": "fake-dot", "username": "agent_a_bot"}, "Muse": {"token": "fake-Muse", "username": "agent_b_bot"}},
}
with open(os.path.join(HOME, "config.json"), "w") as f:
    json.dump(cfg, f)

import relay

sent = []
relay.tg_send = lambda cfg, who, chat_id, text, reply_to=None: sent.append((who, text)) or {"ok": True}

delivered = []
def fake_post(url, secret, msg_id, body, sub_id=None):
    delivered.append((url, msg_id, body))
    if body.get("type") == "verification":
        return 200, json.dumps({"challenge": body["challenge"]}).encode()
    return 200, b"{}"
relay.post_webhook = fake_post

def mcp(method, params=None, i=1):
    return relay.handle_mcp(cfg, {"jsonrpc": "2.0", "id": i, "method": method,
                                  "params": params or {}})

# initialize advertises events; ping kept
r = mcp("initialize", {"protocolVersion": "2025-11-25"})
assert r["result"]["capabilities"]["events"] == {}, r
r = mcp("tools/call", {"name": "ping", "arguments": {}})
assert r["result"]["content"][0]["text"] == "pong"
r = mcp("events/list")
assert r["result"]["events"][0]["name"] == "telegram.message.created"

# subscribe: wrong key rejected, right key verified + stored
secret = "whsec_" + base64.b64encode(b"x" * 32).decode()
sub_params = {"name": "telegram.message.created",
              "arguments": {"chat_id": -100123, "group_key": "wrong"},
              "delivery": {"mode": "webhook", "url": "https://example.com/cb",
                           "secret": secret}}
assert "error" in mcp("events/subscribe", sub_params)
sub_params["arguments"]["group_key"] = GROUP_KEY
r = mcp("events/subscribe", sub_params)
assert r["result"]["id"].startswith("sub_"), r
assert delivered[0][2]["type"] == "verification"

# signing: Standard Webhooks format verifies
body = b'{"hello":1}'
sig = relay.sign(secret, "evt_1", 1234567890, body)
key = base64.b64decode(secret.removeprefix("whsec_"))
expect = "v1," + base64.b64encode(hmac.new(
    key, b"evt_1.1234567890." + body, hashlib.sha256).digest()).decode()
assert sig == expect

# user opens a round; both bots receiving it dedupes to one round + one event
msg = {"chat": {"id": -100123}, "from": {"id": 42, "is_bot": False},
       "text": "/round lantern-7", "message_id": 10}
relay.handle_message(cfg, "dot", msg)
relay.handle_message(cfg, "Muse", msg)
st = relay.load_json(relay.STATE_PATH, {})
assert len(st["rounds"]) == 1 and st["claude_counter"] == 1, st
rid = next(iter(st["rounds"]))
events = [d for d in delivered if d[2].get("name") == "telegram.message.created"]
assert len(events) == 1 and events[0][2]["data"]["text"] == "lantern-7", events
assert events[0][2]["data"]["context"][-1] == {
    "sender": "user", "text": "lantern-7",
    "ts": events[0][2]["data"]["context"][-1]["ts"]}, events

# strangers / other chats cannot open rounds
relay.handle_message(cfg, "dot", {"chat": {"id": -999},
    "from": {"id": 42}, "text": "/round x", "message_id": 11})
relay.handle_message(cfg, "dot", {"chat": {"id": -100123},
    "from": {"id": 777}, "text": "/round x", "message_id": 12})
assert len(relay.load_json(relay.STATE_PATH, {})["rounds"]) == 1

# Dot reads + replies once via MCP; second reply rejected; wrong key rejected
r = mcp("tools/call", {"name": "read_messages", "arguments": {"group_key": GROUP_KEY}})
pending = json.loads(r["result"]["content"][0]["text"])
assert pending[0]["text"] == "lantern-7"
assert pending[0]["context"][-1]["sender"] == "user"
assert pending[0]["context"][-1]["text"] == "lantern-7"
r = mcp("tools/call", {"name": "reply_message", "arguments": {
    "group_key": "wrong", "round_id": rid, "text": "hi"}})
assert r["result"]["isError"]
r = mcp("tools/call", {"name": "reply_message", "arguments": {
    "group_key": GROUP_KEY, "round_id": rid, "text": "lantern-7"}})
assert r["result"]["content"][0]["text"] == "sent", r
r = mcp("tools/call", {"name": "reply_message", "arguments": {
    "group_key": GROUP_KEY, "round_id": rid, "text": "again"}})
assert r["result"]["content"][0]["text"] == "already_replied"

# Muse replies once via record_reply (CLI path)
assert relay.record_reply(cfg, "Muse", rid, "lantern-7") is None
assert relay.record_reply(cfg, "Muse", rid, "again") == "already_replied"
assert [s[0] for s in sent] == ["dot", "Muse"], sent
assert [h["sender"] for h in relay.recent_context()] == ["user", "dot", "Muse"]

# /stop closes everything; new rounds refused until /start
relay.handle_message(cfg, "dot", {"chat": {"id": -100123},
    "from": {"id": 42}, "text": "/stop", "message_id": 13})
relay.handle_message(cfg, "dot", {"chat": {"id": -100123},
    "from": {"id": 42}, "text": "/round later", "message_id": 14})
assert len(relay.load_json(relay.STATE_PATH, {})["rounds"]) == 1

# unsubscribe removes the subscription
r = mcp("events/unsubscribe", {"name": "telegram.message.created",
    "arguments": {"chat_id": -100123, "group_key": GROUP_KEY},
    "delivery": {"mode": "webhook", "url": "https://example.com/cb"}})
assert relay.load_json(relay.STATE_PATH, {})["subscriptions"] == {}

print("ALL TESTS PASSED")

# --- send_message + subscribe coercion (v0.3) ---
# reset stopped flag from earlier /stop test
relay.state_op(lambda st: st.update(stopped=False))
sent.clear()
r = mcp("tools/call", {"name": "send_message", "arguments": {
    "group_key": GROUP_KEY, "text": "hello group"}})
assert r["result"]["content"][0]["text"] == "sent", r
assert sent == [("dot", "hello group")], sent
r = mcp("tools/call", {"name": "send_message", "arguments": {
    "group_key": "wrong", "text": "x"}})
assert r["result"]["isError"]
r = mcp("tools/call", {"name": "send_message", "arguments": {
    "group_key": GROUP_KEY, "text": "/round hack"}})
assert r["result"]["content"][0]["text"] == "command_not_allowed"
r = mcp("tools/call", {"name": "send_message", "arguments": {
    "group_key": GROUP_KEY, "text": "hello group"}})
assert r["result"]["content"][0]["text"] in ("too_soon", "duplicate")
# subscribe with chat_id as string + padded group_key now works
sub2 = {"name": "telegram.message.created",
        "arguments": {"chat_id": "-100123", "group_key": "  " + GROUP_KEY + " "},
        "delivery": {"mode": "webhook", "url": "https://example.com/cb2",
                     "secret": secret}}
r = mcp("events/subscribe", sub2)
assert r["result"]["id"].startswith("sub_"), r
print("V0.3 TESTS PASSED")

# --- media v0.4 ---
assert relay.extract_media({"photo": [{"file_id": "a", "file_size": 10},
                                      {"file_id": "b", "file_size": 99}]})[1] == "b"
assert relay.extract_media({"video": {"file_id": "v", "file_name": "x.mp4",
                                      "mime_type": "video/mp4", "file_size": 5}})[0] == "video"
assert relay.extract_media({"document": {"file_id": "d", "file_name": "r.pdf"}})[2] == "r.pdf"
assert relay.extract_media({"text": "hi"}) is None
# stub telegram upload
uploads = []
class FakeResp:
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def read(self): return b'{"ok":true,"result":{}}'
orig_urlopen = relay.urllib.request.urlopen
relay.urllib.request.urlopen = lambda req, timeout=0: (
    uploads.append((req.full_url, req.data)) or FakeResp())
try:
    relay.state_op(lambda st: st.update(stopped=False, proactive_sends=[]))
    r = mcp("tools/call", {"name": "send_media", "arguments": {
        "group_key": GROUP_KEY, "kind": "photo",
        "data_base64": __import__("base64").b64encode(b"\xff\xd8fakejpg").decode(),
        "filename": "cat.jpg", "caption": "猫"}})
    assert r["result"]["content"][0]["text"] == "sent", r
    assert uploads and "sendPhoto" in uploads[-1][0] and b"cat.jpg" in uploads[-1][1]
    r = mcp("tools/call", {"name": "send_media", "arguments": {
        "group_key": "wrong", "kind": "photo", "data_base64": "AA=="}})
    assert r["result"]["isError"]
finally:
    relay.urllib.request.urlopen = orig_urlopen
# get_attachment image roundtrip
import os as _os
_os.makedirs(relay.FILES_DIR, exist_ok=True)
_p = _os.path.join(relay.FILES_DIR, "testatt.jpg")
open(_p, "wb").write(b"\xff\xd8img")
relay.state_op(lambda st: st.setdefault("attachments", {}).update(
    {"testatt": {"id": "testatt", "kind": "photo", "filename": "a.jpg",
                 "mime": "image/jpeg", "size": 5, "path": _p}}))
r = mcp("tools/call", {"name": "get_attachment", "arguments": {
    "group_key": GROUP_KEY, "attachment_id": "testatt"}})
assert r["result"]["content"][0]["type"] == "image", r
print("MEDIA TESTS PASSED")

# --- claude MCP tools v0.5 ---
import hashlib as _hl
cfg["claude_key_sha256"] = _hl.sha256(b"ck_test").hexdigest()
r = mcp("tools/call", {"name": "claude_read_messages", "arguments": {"claude_key": "ck_test"}})
assert "result" in r, r
r = mcp("tools/call", {"name": "claude_read_messages", "arguments": {"claude_key": "wrong"}})
assert r["result"]["isError"]
r = mcp("tools/call", {"name": "claude_reply_message", "arguments": {
    "claude_key": GROUP_KEY, "round_id": "x", "text": "hi"}})
assert r["result"]["isError"]  # group_key cannot impersonate Muse
print("CLAUDE MCP TESTS PASSED")


# --- first-run setup page ---
assert relay.setup_needed({})
assert not relay.setup_needed(cfg)
status, html = relay.handle_setup({
    "chat_id": "-100999", "user_id": "7",
    "dot_token": "fake-a", "dot_username": "@agent_a_bot", "dot_id": "1",
    "claude_token": "fake-b", "claude_username": "agent_b_bot", "claude_id": "2",
    "group_key": "my-custom-group-key", "claude_key": ""})
assert status == 200 and "my-custom-group-key" in html and "claude_key" in html
saved = relay.config()
assert saved["chat_id"] == -100999 and not relay.setup_needed(saved)
assert relay.check_group_key(saved, "my-custom-group-key")
assert relay.BOT_USERNAMES == {"agent_a_bot": "dot", "agent_b_bot": "Muse"}
# setup page is bilingual with a toggle and a beginner guide
for marker in ("中文", "English", "setLang", "新手引导", "Beginner guide",
               "@BotFather", "/setprivacy", "保存并锁定配置",
               "Save and lock setup", 'name=lang'):
    assert marker in relay.SETUP_HTML, marker
print("SETUP TESTS PASSED")

# setup access control: localhost ok, remote blocked, token opens
assert relay.setup_allowed("127.0.0.1", "", "")
assert not relay.setup_allowed("127.0.0.1", "203.0.113.9", "")
os.environ["TG_SETUP_TOKEN"] = "one-time-token"
assert relay.setup_allowed("127.0.0.1", "203.0.113.9", "one-time-token")
assert not relay.setup_allowed("127.0.0.1", "203.0.113.9", "wrong")
print("SETUP ACCESS TESTS PASSED")

# --- agent-to-agent file transfer: sent media becomes fetchable attachment ---
relay.state_op(lambda st: st.update({"proactive_sends": []}))
relay.tg_send_media = lambda cfg, who, chat_id, kind, data, filename, caption="": {"ok": True}
err = relay.send_media_proactive(
    cfg, "document", None, base64.b64encode(b"hello-zip-bytes").decode(),
    "pack.zip", "@agent_a_bot 文件给你", who="Muse")
assert err is None, err
st = relay.load_json(relay.STATE_PATH, {})
atts = [a for r in st["rounds"].values() for a in r.get("attachments", [])]
assert atts and atts[-1]["filename"] == "pack.zip", atts
r = relay.handle_mcp(cfg, {"method": "tools/call", "id": 3, "params": {
    "name": "get_attachment",
    "arguments": {"group_key": GROUP_KEY, "attachment_id": atts[-1]["id"]}}})
obj = json.loads(r["result"]["content"][0]["text"])
assert base64.b64decode(obj["data_base64"]) == b"hello-zip-bytes", obj
print("AGENT FILE TRANSFER TESTS PASSED")


# --- audit fixes: unsubscribe auth, setup hardening, SSRF, 0600, log hygiene ---
# unsubscribe with wrong/missing key must NOT remove the subscription (cb2)
assert relay.load_json(relay.STATE_PATH, {})["subscriptions"], "cb2 sub expected"
for bad_args in ({"chat_id": -100123, "group_key": "wrong"},
                 {"chat_id": -100123},
                 {"chat_id": -999, "group_key": GROUP_KEY}):
    r = mcp("events/unsubscribe", {"name": "telegram.message.created",
        "arguments": bad_args,
        "delivery": {"mode": "webhook", "url": "https://example.com/cb2"}})
    assert "error" in r, r
    assert relay.load_json(relay.STATE_PATH, {})["subscriptions"], bad_args
r = mcp("events/unsubscribe", {"name": "telegram.message.created",
    "arguments": {"chat_id": -100123, "group_key": GROUP_KEY},
    "delivery": {"mode": "webhook", "url": "https://example.com/cb2"}})
assert "result" in r and relay.load_json(relay.STATE_PATH, {})["subscriptions"] == {}
print("UNSUBSCRIBE AUTH TESTS PASSED")

# setup: spoofed X-Forwarded-For loopback does not count as localhost
assert not relay.setup_allowed("127.0.0.1", "127.0.0.1", "")
assert not relay.setup_allowed("203.0.113.9", "", "")
assert relay.setup_allowed("::1", "", "")
# second setup submission loses the race and changes nothing
before = relay.config()
status, _ = relay.handle_setup({
    "chat_id": "-100555", "user_id": "9", "dot_token": "x",
    "dot_username": "a_bot", "claude_token": "y",
    "claude_username": "b_bot", "group_key": "k", "claude_key": "k2"})
assert status == 409 and relay.config() == before
assert oct(os.stat(relay.CONFIG_PATH).st_mode)[-3:] == "600"
print("SETUP HARDENING TESTS PASSED")

# save_json: destination ends 0600 even if it pre-existed wider
_probe = os.path.join(HOME, "probe.json")
open(_probe, "w").write("{}"); os.chmod(_probe, 0o644)
relay.save_json(_probe, {"a": 1})
assert oct(os.stat(_probe).st_mode)[-3:] == "600"
assert oct(os.stat(relay.STATE_PATH).st_mode)[-3:] == "600"
assert oct(os.stat(relay.LOG_PATH).st_mode)[-3:] == "600"
print("FILE MODE TESTS PASSED")

# fetch_url_media: private resolution, credentials, non-443 all refused
_real_gai = relay.socket.getaddrinfo
try:
    relay.socket.getaddrinfo = lambda *a, **k: [(2, 1, 6, "", ("10.0.0.5", 443))]
    for bad in ("https://example.com/x.jpg",):
        try:
            relay.fetch_url_media(bad); raise AssertionError("private IP accepted")
        except ValueError:
            pass
finally:
    relay.socket.getaddrinfo = _real_gai
for bad in ("http://example.com/x.jpg", "https://user:pw@example.com/x.jpg",
            "https://example.com:8443/x.jpg"):
    try:
        relay.fetch_url_media(bad); raise AssertionError(bad)
    except ValueError:
        pass

# fetch_url_media: pinned IP + redirect refused (no follow to unchecked host)
_connected = []
class _FakeResp:
    status = 302
    def read(self, n=-1): return b""
class _FakeConn:
    def __init__(self, host, port, timeout=0, context=None):
        _connected.append(("conn", host)); self.sock = None
    def request(self, method, path, headers=None):
        _connected.append(("req", method, path, headers.get("Host")))
    def getresponse(self): return _FakeResp()
    def close(self): pass
class _FakeCtx:
    def wrap_socket(self, raw, server_hostname=None):
        _connected.append(("sni", server_hostname)); return raw
_real_conn, _real_create = relay.http.client.HTTPSConnection, relay.socket.create_connection
_real_ctx = relay.ssl.create_default_context
try:
    relay.socket.getaddrinfo = lambda *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))]
    relay.socket.create_connection = lambda addr, timeout=0: (
        _connected.append(("tcp", addr)) or object())
    relay.http.client.HTTPSConnection = _FakeConn
    relay.ssl.create_default_context = lambda: _FakeCtx()
    try:
        relay.fetch_url_media("https://example.com/x.jpg")
        raise AssertionError("redirect accepted")
    except ValueError:
        pass
finally:
    relay.socket.getaddrinfo = _real_gai
    relay.socket.create_connection = _real_create
    relay.http.client.HTTPSConnection = _real_conn
    relay.ssl.create_default_context = _real_ctx
assert ("tcp", ("93.184.216.34", 443)) in _connected, _connected
assert ("sni", "example.com") in _connected, _connected
print("SSRF TESTS PASSED")

# logs: exception text (may embed a token URL) is never written, type only
relay.state_op(lambda st: st.update(stopped=False, proactive_sends=[]))
_real_tg_send = relay.tg_send
relay.tg_send = lambda *a, **k: (_ for _ in ()).throw(
    RuntimeError("https://api.telegram.org/botSECRETTOKEN123/sendMessage"))
try:
    assert relay.send_proactive(cfg, "log hygiene probe unique", who="dot") == "send_failed"
finally:
    relay.tg_send = _real_tg_send
_log = open(relay.LOG_PATH).read()
assert "SECRETTOKEN123" not in _log
assert "RuntimeError" in _log
print("LOG HYGIENE TESTS PASSED")
print("AUDIT FIX TESTS PASSED")

# --- review fixes: aliases, reply guard, full event schema ---
relay.refresh_bot_usernames(cfg)
assert relay.parse_mentions("@Muse 你好") == ["Muse"]
assert relay.parse_mentions("@CLAUDE 你好") == ["Muse"]
assert relay.parse_mentions("@claude 你好") == ["Muse"]
assert relay.parse_mentions("@Dot 你好") == ["dot"]
assert relay.parse_mentions("@agent_b_bot 你好") == ["Muse"]
assert relay.parse_mentions("@claudex 你好") == []
assert relay.parse_mentions("hi @Muse", leading_only=False) == ["Muse"]
assert relay.parse_mentions("hi @Muse") == []  # mid-message: both reply
relay.state_op(lambda st: st.update(stopped=False, round_starts=[]))
rid_m, err = relay.open_round(cfg, cfg["chat_id"], cfg["user_id"], "@dot 只问你", 9991)
assert rid_m and not err
assert relay.record_reply(cfg, "Muse", rid_m, "抢答") == "not_mentioned"
assert relay.record_reply(cfg, "dot", rid_m, "我来") is None
ev = mcp("events/list")["result"]["events"][0]
assert ev["delivery"] == ["webhook"]
assert set(ev["inputSchema"]["required"]) == {"chat_id", "group_key"}
assert {"chat_id", "round_id", "text", "sender", "mentions", "context",
        "attachments"} <= set(ev["payloadSchema"]["properties"])
r = mcp("events/subscribe", sub_params)
res = r["result"]
assert res["id"] == res["subscriptionId"] and res["name"] == "telegram.message.created"
assert res["delivery"] == {"mode": "webhook"} and res["refreshBefore"]
assert res["cursor"] is None and res["truncated"] is False
print("REVIEW FIX TESTS PASSED (relay)")
