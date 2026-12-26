#!/usr/bin/env python3
"""Local tests for feishu_relay.py with Feishu HTTP stubbed. No network."""
import base64
import hashlib
import json
import os
import shutil
import sys

HOME = "/tmp/feishu-relay-test"
shutil.rmtree(HOME, ignore_errors=True)
os.makedirs(HOME)
os.environ["FEISHU_RELAY_HOME"] = HOME
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

GROUP_KEY = "test-group-key-0123456789"
CLAUDE_KEY = "test-claude-key-0123456789"
cfg = {
    "chat_id": "oc_test", "user_open_ids": ["ou_user"],
    "bots": {"bot1": {"app_id": "cli_fake1", "app_secret": "fake1",
                      "open_id": "ou_claude"},
             "bot2": {"app_id": "cli_fake2", "app_secret": "fake2",
                      "open_id": "ou_dot"}},
    "group_key_sha256": hashlib.sha256(GROUP_KEY.encode()).hexdigest(),
    "claude_key_sha256": hashlib.sha256(CLAUDE_KEY.encode()).hexdigest(),
}
with open(os.path.join(HOME, "feishu-config.json"), "w") as f:
    json.dump(cfg, f)

import feishu_relay as fr

sent, sent_media = [], []
_seq = [0]
def fake_send(cfg_, who, chat_id, text):
    _seq[0] += 1
    sent.append((who, text))
    return {"message_id": f"om_sent{_seq[0]}"}
def fake_send_media(cfg_, who, chat_id, kind, data, filename, caption=""):
    _seq[0] += 1
    sent_media.append((who, kind, filename, caption))
    return {"message_id": f"om_media{_seq[0]}"}
fr.fs_send = fake_send
fr.fs_send_media = fake_send_media
fr.fs_download_resource = lambda cfg_, who, mid, key, t="file": b"user-file-bytes"

delivered = []
def fake_post(url, secret, msg_id, body, sub_id=None):
    delivered.append(body)
    if body.get("type") == "verification":
        return 200, json.dumps({"challenge": body["challenge"]}).encode()
    return 200, b"{}"
fr.post_webhook = fake_post


def mcp(method, params=None, i=1):
    return fr.handle_mcp(cfg, {"jsonrpc": "2.0", "id": i, "method": method,
                               "params": params or {}})


def call(name, args):
    return mcp("tools/call", {"name": name, "arguments": args})


def ev(mid, sender, text=None, mentions=(), mtype="text", content=None):
    return {"chat_id": "oc_test", "chat_type": "group", "message_id": mid,
            "message_type": mtype,
            "content": content if content is not None
                       else json.dumps({"text": text or ""}),
            "sender_id": sender, "sender_type": "user",
            "mentions": list(mentions)}


# ping / tools surface matches Telegram version
r = call("ping", {})
assert r["result"]["content"][0]["text"] == "pong"
names = [t["name"] for t in mcp("tools/list")["result"]["tools"]]
assert names == ["ping", "read_messages", "reply_message", "send_message",
                 "get_attachment", "send_media", "claude_read_messages",
                 "claude_reply_message", "claude_send_message",
                 "claude_send_media"], names

# subscribe: wrong key rejected, right key verified
secret = "whsec_" + base64.b64encode(b"x" * 32).decode()
sub = {"name": fr.EVENT_NAME, "arguments": {"group_key": "wrong"},
       "delivery": {"mode": "webhook", "url": "https://example.com/cb",
                    "secret": secret}}
assert "error" in mcp("events/subscribe", sub)
sub["arguments"]["group_key"] = GROUP_KEY
assert "subscriptionId" in mcp("events/subscribe", sub)["result"]

# user plain message opens round for both; duplicate delivery deduped
fr.handle_event(cfg, "bot1", ev("om_1", "ou_user", "大家好"))
fr.handle_event(cfg, "bot2", ev("om_1", "ou_user", "大家好"))
pend_dot = json.loads(call("read_messages", {"group_key": GROUP_KEY})
                      ["result"]["content"][0]["text"])
pend_claude = json.loads(call("claude_read_messages", {"claude_key": CLAUDE_KEY})
                         ["result"]["content"][0]["text"])
assert len(pend_dot) == 1 and len(pend_claude) == 1, (pend_dot, pend_claude)
assert pend_dot[0]["context"][-1]["text"] == "大家好"
assert delivered and delivered[-1]["data"]["text"] == "大家好"
rid = pend_dot[0]["round_id"]

# wrong keys rejected
assert call("read_messages", {"group_key": "no"})["result"]["isError"]
assert call("claude_read_messages", {"claude_key": GROUP_KEY})["result"]["isError"]

# one reply per assistant per round; reply @other opens follow-up round
r = call("reply_message", {"group_key": GROUP_KEY, "round_id": rid,
                           "text": "@claude 你来补充"})
assert r["result"]["content"][0]["text"] == "sent", r
r = call("reply_message", {"group_key": GROUP_KEY, "round_id": rid, "text": "again"})
assert r["result"]["content"][0]["text"] == "already_replied"
pend_claude = json.loads(call("claude_read_messages", {"claude_key": CLAUDE_KEY})
                         ["result"]["content"][0]["text"])
follow = [p for p in pend_claude if p["sender"] == "dot"]
assert follow and follow[0]["mentions"] == ["Muse"], pend_claude
# own relay send echoed back via include_bot must not open another round
fr.handle_event(cfg, "bot1", ev(sent and "om_sent1", "ou_dot", "@_user_1 你来补充",
                                mentions=["ou_claude"]))
pend_claude2 = json.loads(call("claude_read_messages", {"claude_key": CLAUDE_KEY})
                          ["result"]["content"][0]["text"])
assert len(pend_claude2) == len(pend_claude)

# user @ only Muse: Dot not woken
fr.state_op(lambda st: st.update(round_starts=[]))
n_delivered = len(delivered)
fr.handle_event(cfg, "bot1", ev("om_2", "ou_user", "@_user_1 只问你",
                                mentions=["ou_claude"]))
pend_dot = json.loads(call("read_messages", {"group_key": GROUP_KEY})
                      ["result"]["content"][0]["text"])
assert all(p["text"] != "@_user_1 只问你" for p in pend_dot)
assert len(delivered) == n_delivered

# user file message: downloaded, attachment on round, fetchable by Dot
fr.state_op(lambda st: st.update(round_starts=[]))
fr.handle_event(cfg, "bot2", ev("om_3", "ou_user", mtype="file",
                content=json.dumps({"file_key": "file_v3_x",
                                    "file_name": "note.txt"})))
pend_dot = json.loads(call("read_messages", {"group_key": GROUP_KEY})
                      ["result"]["content"][0]["text"])
with_att = [p for p in pend_dot if p["attachments"]]
assert with_att, pend_dot
att_id = with_att[0]["attachments"][0]["id"]
r = call("get_attachment", {"group_key": GROUP_KEY, "attachment_id": att_id})
obj = json.loads(r["result"]["content"][0]["text"])
assert base64.b64decode(obj["data_base64"]) == b"user-file-bytes", obj

# agent-to-agent file: Muse sends document @dot -> round carries attachment
fr.state_op(lambda st: st.update(proactive_sends=[], round_starts=[]))
r = call("claude_send_media", {
    "claude_key": CLAUDE_KEY, "kind": "document",
    "data_base64": base64.b64encode(b"hello-zip-bytes").decode(),
    "filename": "pack.zip", "caption": "@dot 文件给你"})
assert r["result"]["content"][0]["text"] == "sent", r
pend_dot = json.loads(call("read_messages", {"group_key": GROUP_KEY})
                      ["result"]["content"][0]["text"])
pack = [p for p in pend_dot if p["attachments"]
        and p["attachments"][0]["filename"] == "pack.zip"]
assert pack, pend_dot
r = call("get_attachment", {"group_key": GROUP_KEY,
                            "attachment_id": pack[0]["attachments"][0]["id"]})
obj = json.loads(r["result"]["content"][0]["text"])
assert base64.b64decode(obj["data_base64"]) == b"hello-zip-bytes", obj

# depth cap: bot-to-bot chain stops at MAX_DEPTH
fr.state_op(lambda st: st.update(round_starts=[]))
rid15, err = fr.open_round(cfg, "@dot 接力", "om_chain", sender="Muse",
                           depth=fr.MAX_DEPTH, mentions=["dot"])
assert rid15 and not err
before = len(fr.load_json(fr.STATE_PATH, {})["rounds"])
assert fr.record_reply(cfg, "dot", rid15, "@claude 继续") is None
after = len(fr.load_json(fr.STATE_PATH, {})["rounds"])
assert after == before, "depth cap must stop the chain"

# /stop closes rounds and blocks new ones; /start reopens
fr.handle_event(cfg, "bot1", ev("om_stop", "ou_user", "/stop"))
rid2, err = fr.open_round(cfg, "hi", "om_x")
assert rid2 is None and err == "stopped"
fr.handle_event(cfg, "bot1", ev("om_start", "ou_user", "/start"))
fr.state_op(lambda st: st.update(round_starts=[]))
rid3, err = fr.open_round(cfg, "hi", "om_y")
assert rid3 and not err

# wake counter advanced for Claude rounds
st = fr.load_json(fr.STATE_PATH, {})
assert st["claude_counter"] >= 3, st["claude_counter"]
# context capped at 20
for i in range(30):
    fr.append_history("user", f"m{i}")
assert len(fr.recent_context()) == 20

# mention rendering produces <at> markup
assert '<at user_id="ou_dot">dot</at>' in fr.render_mentions(cfg, "@dot 你好")

print("FEISHU RELAY TESTS PASSED")

# --- review fixes: aliases, reply guard, full event schema, queue offset ---
assert fr.parse_text_mentions(cfg, "@Muse 你好") == ["Muse"]
assert fr.parse_text_mentions(cfg, "@CLAUDE 你好") == ["Muse"]
assert fr.parse_text_mentions(cfg, "@Dot 你好") == ["dot"]
assert fr.parse_text_mentions(cfg, "@claudex 你好") == []
assert '<at user_id="ou_claude">muse</at>' in fr.render_mentions(cfg, "@Muse 你好")
fr.state_op(lambda st: st.update(stopped=False, round_starts=[]))
rid_m, err = fr.open_round(cfg, "@dot 只问你", "om_mention", mentions=["dot"])
assert rid_m and not err
assert fr.record_reply(cfg, "Muse", rid_m, "抢答") == "not_mentioned"
assert fr.record_reply(cfg, "dot", rid_m, "我来") is None
ev = mcp("events/list")["result"]["events"][0]
assert ev["name"] == "feishu.message.created" and ev["delivery"] == ["webhook"]
assert "group_key" in ev["inputSchema"]["required"]
assert {"chat_id", "round_id", "text", "sender", "mentions", "context",
        "attachments"} <= set(ev["payloadSchema"]["properties"])
secret = "whsec_" + base64.b64encode(b"x" * 32).decode()
r = mcp("events/subscribe", {"name": "feishu.message.created",
        "arguments": {"chat_id": "oc_test", "group_key": GROUP_KEY},
        "delivery": {"mode": "webhook", "url": "https://example.com/cb",
                     "secret": secret}})
res = r["result"]
assert res["id"] == res["subscriptionId"] and res["name"] == "feishu.message.created"
assert res["delivery"] == {"mode": "webhook"} and res["refreshBefore"]
assert res["cursor"] is None and res["truncated"] is False
# queue: persisted offset survives restart, no loss, no replay, partial line held
for p in (fr.QUEUE_PATH, fr.QUEUE_OFFSET_PATH):
    if os.path.exists(p):
        os.unlink(p)
def qline(mid, text):
    return json.dumps({"bot": "bot1", "chat_id": "oc_test", "message_id": mid,
                       "message_type": "text",
                       "content": json.dumps({"text": text}),
                       "sender_id": "ou_user", "mentions": []}) + "\n"
fr.state_op(lambda st: st.update(stopped=False, round_starts=[]))
with open(fr.QUEUE_PATH, "w") as fh:
    fh.write(qline("om_q1", "队列一"))
assert fr.consume_queue_once(cfg) == 1
assert fr.consume_queue_once(cfg) == 0  # restart: offset persisted, no replay
with open(fr.QUEUE_PATH, "a") as fh:
    fh.write(qline("om_q2", "队列二")[:-5])  # partial line, no newline yet
assert fr.consume_queue_once(cfg) == 0
with open(fr.QUEUE_PATH, "a") as fh:
    fh.write(qline("om_q2", "队列二")[-5:])
fr.state_op(lambda st: st.update(round_starts=[]))
assert fr.consume_queue_once(cfg) == 1
words = [r["word"] for r in fr.load_json(fr.STATE_PATH, {})["rounds"].values()]
assert words.count("队列一") == 1 and words.count("队列二") == 1, words
print("REVIEW FIX TESTS PASSED (feishu)")

# --- caption echo dedup: fs_send_media records media+caption message ids ---
import importlib
importlib.reload(fr)
fr._http_multipart = lambda *a, **k: {"code": 0, "data": {"file_key": "fk1"}}
fr._http_json = lambda *a, **k: {"code": 0, "data": {"message_id": "om_media1"}}
fr.fs_send = lambda cfg, who, chat_id, text: {"message_id": "om_caption1"}
fr.tenant_token = lambda cfg, who: "tok"
fr.fs_send_media(cfg, "Muse", cfg["chat_id"], "document", b"x", "a.txt", "@dot hi")
st = fr.load_json(fr.STATE_PATH, {})
assert "om_media1" in st["sent_messages"] and "om_caption1" in st["sent_messages"], st["sent_messages"]
print("CAPTION DEDUP TESTS PASSED")
