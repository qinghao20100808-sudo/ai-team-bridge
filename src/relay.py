#!/usr/bin/env python3
"""Telegram AI MCP bridge: one user + two AI assistants (each its own bot), one private group.

Stdlib only (server memory is tight). One process:
- Long-polls Telegram getUpdates for both bots (tokens stay in server config).
- Serves MCP Streamable HTTP at /mcp: ping, read_messages, reply_message,
  plus OpenAI MCP Events (events/list|subscribe|unsubscribe, signed webhooks).
- Serves GET /wake-counter (bare integer, no content) for Muse's polling hook.
- CLI mode for Muse over SSH: `relay.py claude-next`, `relay.py claude-reply <round_id> <text>`.

Safety model for the minimal test:
- Only the configured chat_id + user_id can open a round with `/round <word>`.
- Each assistant may reply once per round; rounds expire in 10 minutes.
- `/stop` from the user closes the open round. Rate limits on rounds and HTTP.
- MCP read/reply/subscribe require a shared `group_key` (only its SHA-256 is
  stored). This is an interim capability secret for random-word tests, NOT a
  substitute for OAuth before any real content flows.
"""
import base64
import hashlib
import hmac
import html as html_lib
import http.client
import ipaddress
import json
import os
import re
import secrets
import socket
import ssl
import sys
import threading
import time
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.environ.get("TG_RELAY_HOME", "/opt/tg-relay")
CONFIG_PATH = os.path.join(BASE, "config.json")
STATE_PATH = os.path.join(BASE, "state.json")
LOG_PATH = os.path.join(BASE, "events.jsonl")
TG_API = os.environ.get("TG_API_BASE", "https://api.telegram.org")
ROUND_TTL = 600
MIN_ROUND_GAP = 5
SUPPORTED_PROTOCOLS = {"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}
_lock = threading.Lock()
_hits = {}


def now():
    return int(time.time())


def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    # Create the temp file 0600 from the start (config/state hold secrets);
    # os.replace then gives the destination 0600 even if it existed wider.
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f)
            f.flush()
            os.fsync(f.fileno())
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    os.replace(tmp, path)


def config():
    cfg = load_json(CONFIG_PATH, {})
    refresh_bot_usernames(cfg)
    return cfg


def log_event(kind, **fields):
    rec = {"ts": now(), "kind": kind, **fields}
    try:
        fd = os.open(LOG_PATH, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass
    print(json.dumps(rec, ensure_ascii=False), flush=True)


def state_op(fn):
    """Load-modify-save state under lock; fn(state) -> result."""
    with _lock:
        st = load_json(STATE_PATH, {})
        st.setdefault("rounds", {})
        st.setdefault("subscriptions", {})
        st.setdefault("offsets", {})
        st.setdefault("seen_updates", {})
        st.setdefault("claude_counter", 0)
        st.setdefault("round_starts", [])
        st.setdefault("stopped", False)
        st.setdefault("history", [])
        result = fn(st)
        save_json(STATE_PATH, st)
        return result


HISTORY_KEEP = 100
CONTEXT_MESSAGES = 20


def append_history(sender, text):
    text = (text or "").strip()[:500]
    if not text:
        return
    def fn(st):
        st["history"] = (st.get("history", []) +
                         [{"sender": sender, "text": text, "ts": now()}])[-HISTORY_KEEP:]
    state_op(fn)


def recent_context(st=None):
    if st is None:
        st = load_json(STATE_PATH, {})
    return st.get("history", [])[-CONTEXT_MESSAGES:]


def check_claude_key(cfg, key):
    want = cfg.get("claude_key_sha256", "")
    if not want or not key:
        return False
    got = hashlib.sha256(key.encode()).hexdigest()
    return hmac.compare_digest(got, want)


def check_group_key(cfg, key):
    want = cfg.get("group_key_sha256", "")
    if not want or not key:
        return False
    got = hashlib.sha256(key.encode()).hexdigest()
    return hmac.compare_digest(got, want)


# ---------- Telegram ----------
def tg_call(token, method, payload, timeout=35):
    req = urllib.request.Request(
        f"{TG_API}/bot{token}/{method}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def tg_send(cfg, who, chat_id, text, reply_to=None):
    payload = {"chat_id": chat_id, "text": text[:500]}
    if reply_to:
        payload["reply_to_message_id"] = reply_to
    return tg_call(cfg["bots"][who]["token"], "sendMessage", payload, timeout=15)

# ---------- Media (photo/video/file) ----------
FILES_DIR = os.path.join(BASE, "files")
MAX_MEDIA_BYTES = 20 * 1024 * 1024  # Telegram Bot API download limit
MEDIA_KINDS = {"photo": "sendPhoto", "video": "sendVideo",
               "document": "sendDocument", "animation": "sendAnimation",
               "audio": "sendAudio", "voice": "sendVoice"}
KIND_LABEL = {"photo": "图片", "video": "视频", "document": "文件",
              "animation": "动图", "audio": "音频", "voice": "语音"}


def extract_media(msg):
    """Return (kind, file_id, filename, mime, size) or None."""
    if msg.get("photo"):
        ph = max(msg["photo"], key=lambda x: x.get("file_size", 0))
        return ("photo", ph["file_id"], "photo.jpg", "image/jpeg",
                ph.get("file_size", 0))
    for kind in ("video", "animation", "document", "audio", "voice"):
        obj = msg.get(kind)
        if obj:
            return (kind, obj["file_id"],
                    obj.get("file_name") or f"{kind}.bin",
                    obj.get("mime_type") or "application/octet-stream",
                    obj.get("file_size", 0))
    return None


def download_media(cfg, who, kind, file_id, filename, mime, size):
    """Download a Telegram file into FILES_DIR; return attachment meta."""
    if size and size > MAX_MEDIA_BYTES:
        return {"kind": kind, "filename": filename, "mime": mime,
                "size": size, "error": "too_large"}
    token = cfg["bots"][who]["token"]
    info = tg_call(token, "getFile", {"file_id": file_id}, timeout=15)
    file_path = info["result"]["file_path"]
    ext = os.path.splitext(file_path)[1] or os.path.splitext(filename)[1] or ".bin"
    att_id = secrets.token_hex(8)
    os.makedirs(FILES_DIR, exist_ok=True)
    dest = os.path.join(FILES_DIR, att_id + ext)
    req = urllib.request.Request(f"https://api.telegram.org/file/bot{token}/{file_path}")
    total = 0
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.fchmod(fd, 0o600)
    with urllib.request.urlopen(req, timeout=60) as r, os.fdopen(fd, "wb") as f:
        while True:
            chunk = r.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_MEDIA_BYTES:
                f.close(); os.unlink(dest)
                return {"kind": kind, "filename": filename, "mime": mime,
                        "size": total, "error": "too_large"}
            f.write(chunk)
    meta = {"id": att_id, "kind": kind, "filename": filename, "mime": mime,
            "size": total, "path": dest}
    state_op(lambda st: st.setdefault("attachments", {}).update({att_id: meta}))
    log_event("attachment_saved", att_id=att_id, media_kind=kind, size=total)
    return meta


def tg_send_media(cfg, who, chat_id, kind, data, filename, caption="",
                  reply_to=None):
    method = MEDIA_KINDS[kind]
    field = kind
    boundary = "----tgrelay" + secrets.token_hex(8)
    parts = []
    def field_part(name, value):
        return (f"--{boundary}\r\nContent-Disposition: form-data; "
                f'name="{name}"\r\n\r\n{value}\r\n').encode()
    parts.append(field_part("chat_id", str(chat_id)))
    if caption:
        parts.append(field_part("caption", caption[:500]))
    if reply_to:
        parts.append(field_part("reply_to_message_id", str(reply_to)))
    parts.append((f"--{boundary}\r\nContent-Disposition: form-data; "
                  f'name="{field}"; filename="{filename}"\r\n'
                  "Content-Type: application/octet-stream\r\n\r\n").encode())
    parts.append(data)
    parts.append(f"\r\n--{boundary}--\r\n".encode())
    body = b"".join(parts)
    req = urllib.request.Request(
        f"{TG_API}/bot{cfg['bots'][who]['token']}/{method}", data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


def _public_ips(hostname):
    """Resolve hostname; every answer must be a global IP (SSRF guard)."""
    infos = socket.getaddrinfo(hostname, 443, proto=socket.IPPROTO_TCP)
    ips = [i[4][0] for i in infos]
    if not ips or any(not ipaddress.ip_address(ip).is_global for ip in ips):
        raise ValueError("url resolves to non-public address")
    return ips


def fetch_url_media(url):
    """Download media from a public https URL with SSRF guard.

    Connects to the validated IP directly (DNS cannot rebind between check
    and connect), keeps TLS SNI/cert checks on the original hostname, and
    refuses redirects instead of following them to unchecked addresses.
    """
    from urllib.parse import urlparse
    u = urlparse(url)
    if u.scheme != "https" or not u.hostname or u.username or u.password:
        raise ValueError("url must be https without credentials")
    if u.port is not None and u.port != 443:
        raise ValueError("url port must be 443")
    ips = _public_ips(u.hostname)
    ctx = ssl.create_default_context()
    raw = socket.create_connection((ips[0], 443), timeout=60)
    conn = http.client.HTTPSConnection(ips[0], 443, timeout=60, context=ctx)
    conn.sock = ctx.wrap_socket(raw, server_hostname=u.hostname)
    path = u.path or "/"
    if u.query:
        path += "?" + u.query
    try:
        conn.request("GET", path, headers={
            "Host": u.hostname, "User-Agent": "TgRelay/0.5",
            "Accept-Encoding": "identity"})
        resp = conn.getresponse()
        if resp.status != 200:
            # Includes 3xx: never follow a redirect to an unchecked host.
            raise ValueError(f"media fetch status {resp.status}")
        data = resp.read(MAX_MEDIA_BYTES + 1)
    finally:
        conn.close()
    if len(data) > MAX_MEDIA_BYTES:
        raise ValueError("media too large")
    return data


# ---------- Rounds ----------
BOT_USERNAMES = {}


def refresh_bot_usernames(cfg):
    BOT_USERNAMES.clear()
    for who, bot in (cfg.get("bots") or {}).items():
        username = (bot or {}).get("username", "").lstrip("@").lower()
        if username:
            BOT_USERNAMES[username] = who


MENTION_ALIASES = {"muse": "Muse", "claude": "Muse", "dot": "dot"}


def parse_mentions(text, leading_only=True):
    # A mention in the middle of the user's message means both should reply
    # (user rule 2026-12-23); only a leading mention singles one out.
    # Aliases (@Muse/@claude/@dot, any case) work even when bot usernames
    # differ; bot usernames from config are matched too.
    low = (text or "").strip().lower()
    names = {**MENTION_ALIASES, **BOT_USERNAMES}
    found = []
    for name, who in names.items():
        m = re.search(r"@" + re.escape(name) + r"(?![a-z0-9_])", low)
        if m:
            found.append((m.start(), who))
    if not found:
        return []
    if leading_only and min(pos for pos, _ in found) > 0:
        return []
    out = []
    for _, who in sorted(found):
        if who not in out:
            out.append(who)
    return out


def open_round(cfg, chat_id, user_id, word, message_id, sender="user", depth=0, attachments=None):
    mentions = parse_mentions(word)
    def fn(st):
        if st["stopped"]:
            return None, "stopped"
        starts = [t for t in st["round_starts"] if now() - t < 86400]
        if sender == "user" and starts and now() - starts[-1] < MIN_ROUND_GAP:
            return None, "too_soon"
        rid = secrets.token_hex(6)
        st["rounds"][rid] = {
            "id": rid, "chat_id": chat_id, "user_id": user_id, "word": word,
            "message_id": message_id, "created": now(), "expires": now() + ROUND_TTL,
            "replies": {}, "closed": False, "mentions": mentions,
            "sender": sender, "depth": depth, "attachments": attachments or [],
        }
        st["round_starts"] = starts + [now()]
        # Wake Muse only when mentioned or nobody is mentioned.
        if sender != "Muse" and (not mentions or "Muse" in mentions):
            st["claude_counter"] += 1
        return rid, None
    rid, err = state_op(fn)
    if rid:
        log_event("round_opened", round_id=rid, chat_id=chat_id,
                  sender=sender, mentions=mentions, depth=depth)
        # Push to Dot only when mentioned or nobody is mentioned.
        if sender != "dot" and (not mentions or "dot" in mentions):
            deliver_event(cfg, rid, word, sender=sender, mentions=mentions, attachments=attachments or [])
    return rid, err


def record_reply(cfg, who, round_id, text):
    def fn(st):
        rnd = st["rounds"].get(round_id)
        if not rnd:
            return "unknown_round"
        if rnd["closed"] or now() > rnd["expires"]:
            return "round_closed"
        if who in rnd["replies"]:
            return "already_replied"
        if rnd.get("mentions") and who not in rnd["mentions"]:
            return "not_mentioned"
        rnd["replies"][who] = {"text": text[:500], "ts": now()}
        return None
    err = state_op(fn)
    if err:
        return err
    st = load_json(STATE_PATH, {})
    rnd = st["rounds"][round_id]
    try:
        tg_send(cfg, who, rnd["chat_id"], text, reply_to=rnd["message_id"])
    except Exception as e:
        log_event("reply_send_failed", who=who, round_id=round_id, error_type=type(e).__name__)
        return "send_failed"
    log_event("reply_sent", who=who, round_id=round_id)
    append_history(who, text)
    # Bot-to-bot collaboration: mentioning the other bot opens a follow-up
    # round for them (depth-capped so confirmations cannot loop forever).
    other = "dot" if who == "Muse" else "Muse"
    if other in parse_mentions(text, leading_only=False) and rnd.get("depth", 0) < 15:
        open_round(cfg, rnd["chat_id"], rnd["user_id"], text[:500],
                   rnd["message_id"], sender=who, depth=rnd.get("depth", 0) + 1)
    return None


def handle_message(cfg, who, msg):
    chat_id = msg.get("chat", {}).get("id")
    sender = msg.get("from", {})
    text = (msg.get("text") or msg.get("caption") or "").strip()
    media = extract_media(msg)
    if text.startswith("/whoami"):
        # Discovery aid for first setup: logs ids only, never message content.
        log_event("whoami", chat_id=chat_id, sender_id=sender.get("id"),
                  is_bot=bool(sender.get("is_bot")))
        return
    if chat_id != cfg.get("chat_id"):
        return
    if sender.get("id") == cfg.get("user_id") and not sender.get("is_bot"):
        if text.startswith("/stop"):
            def fn(st):
                st["stopped"] = True
                for rnd in st["rounds"].values():
                    rnd["closed"] = True
            state_op(fn)
            log_event("stopped_by_user")
            return
        if text.startswith("/start"):
            state_op(lambda st: st.update(stopped=False))
            log_event("started_by_user")
            return
        # Plain user messages open a round (no /round prefix needed;
        # /round is still accepted for compatibility).
        word = text
        if word.startswith("/round"):
            parts = word.split(maxsplit=1)
            word = parts[1].strip() if len(parts) > 1 else ""
        if media and not word:
            word = f"[{KIND_LABEL.get(media[0], '附件')}]"
        if word and len(word) <= 500:
            # Both bots receive the same message; dedupe on message_id.
            def claim(st):
                key = f"{chat_id}:{msg.get('message_id')}"
                if key in st["seen_updates"]:
                    return False
                st["seen_updates"][key] = now()
                return True
            if state_op(claim):
                atts = []
                if media:
                    try:
                        meta = download_media(cfg, who, *media)
                        atts = [{k: meta.get(k) for k in
                                 ("id", "kind", "filename", "mime", "size", "error")
                                 if meta.get(k) is not None}]
                    except Exception as e:
                        log_event("attachment_download_failed", error_type=type(e).__name__)
                        atts = [{"kind": media[0], "filename": media[2],
                                 "error": "download_failed"}]
                append_history("user", word)
                open_round(cfg, chat_id, sender["id"], word,
                           msg.get("message_id"), attachments=atts)
            return
    # Bot-to-bot: a bot message that commands/replies to the other bot while a
    # round is open is queued as discussion content only, never as authority.
    if sender.get("is_bot") and sender.get("id") in cfg.get("bot_ids", {}).values():
        log_event("bot_message_seen", via=who, sender_id=sender.get("id"))


def poll_bot(cfg, who):
    token = cfg["bots"][who]["token"]
    while True:
        try:
            offset = load_json(STATE_PATH, {}).get("offsets", {}).get(who, 0)
            resp = tg_call(token, "getUpdates",
                           {"offset": offset, "timeout": 25,
                            "allowed_updates": ["message"]}, timeout=35)
            for upd in resp.get("result", []):
                state_op(lambda st, u=upd: st["offsets"].update(
                    {who: max(st["offsets"].get(who, 0), u["update_id"] + 1)}))
                if "message" in upd:
                    handle_message(cfg, who, upd["message"])
        except Exception as e:
            log_event("poll_error", who=who, error_type=type(e).__name__)
            time.sleep(5)


# ---------- MCP Events webhook delivery ----------
def sign(secret, msg_id, ts, body_bytes):
    key = base64.b64decode(secret.removeprefix("whsec_"))
    mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body_bytes, hashlib.sha256)
    return "v1," + base64.b64encode(mac.digest()).decode()


def post_webhook(url, secret, msg_id, body_obj, sub_id=None):
    body = json.dumps(body_obj).encode()
    ts = now()
    headers = {
        "Content-Type": "application/json",
        "webhook-id": msg_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": sign(secret, msg_id, ts, body),
    }
    if sub_id:
        headers["X-MCP-Subscription-Id"] = sub_id
    # SSRF guard: https only, resolve and require public IPs, no redirects.
    from urllib.parse import urlparse
    u = urlparse(url)
    if u.scheme != "https" or not u.hostname or u.username or u.password:
        raise ValueError("callback must be https without credentials")
    if u.port is not None and u.port != 443:
        raise ValueError("callback port must be 443")
    ips = _public_ips(u.hostname)
    ctx = ssl.create_default_context()
    conn = http.client.HTTPSConnection(ips[0], 443, timeout=10, context=ctx)
    conn._http_vsn = 11
    # Preserve SNI / cert hostname while connecting to the validated IP.
    raw = socket.create_connection((ips[0], 443), timeout=10)
    conn.sock = ctx.wrap_socket(raw, server_hostname=u.hostname)
    path = u.path or "/"
    if u.query:
        path += "?" + u.query
    headers["Host"] = u.hostname
    conn.request("POST", path, body=body, headers=headers)
    resp = conn.getresponse()
    data = resp.read(65536)
    conn.close()
    return resp.status, data


def deliver_event(cfg, round_id, word, sender="user", mentions=None, attachments=None):
    st = load_json(STATE_PATH, {})
    for sub_id, sub in list(st.get("subscriptions", {}).items()):
        if sub.get("expires", 0) < now():
            continue
        evt_id = f"evt_{round_id}_{sub_id[:8]}"
        payload = {
            "eventId": evt_id,
            "name": "telegram.message.created",
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "data": {"chat_id": cfg.get("chat_id"), "round_id": round_id,
                     "text": word, "sender": sender,
                     "mentions": mentions or [], "attachments": attachments or [],
                     "context": recent_context(st)},
            "cursor": None,
        }
        for attempt in range(3):
            try:
                status, _ = post_webhook(sub["url"], sub["secret"], evt_id, payload, sub_id)
                log_event("event_delivered", round_id=round_id, status=status,
                          attempt=attempt)
                if 200 <= status < 300 or status in (400, 410, 413):
                    break
            except Exception as e:
                log_event("event_delivery_failed", round_id=round_id,
                          attempt=attempt, error_type=type(e).__name__)
            time.sleep(2 ** attempt)


# ---------- MCP ----------
TOOLS = [
    {"name": "ping", "description": "Connectivity test. Returns pong.",
     "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
     "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False}},
    {"name": "read_messages",
     "description": "Read pending Telegram round messages for Dot. Requires group_key.",
     "inputSchema": {"type": "object", "properties": {
         "group_key": {"type": "string"}},
         "required": ["group_key"], "additionalProperties": False},
     "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False}},
    {"name": "reply_message",
     "description": "Reply once to an open round as the Dot bot. Requires group_key and round_id.",
     "inputSchema": {"type": "object", "properties": {
         "group_key": {"type": "string"}, "round_id": {"type": "string"},
         "text": {"type": "string", "maxLength": 500}},
         "required": ["group_key", "round_id", "text"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "send_message",
     "description": "Send a proactive message as the Dot bot to the one authorized private "
                    "Telegram group. No round_id needed. Requires group_key. "
                    "Rate-limited; cannot target any other chat.",
     "inputSchema": {"type": "object", "properties": {
         "group_key": {"type": "string"},
         "text": {"type": "string", "maxLength": 500}},
         "required": ["group_key", "text"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "get_attachment",
     "description": "Fetch an attachment the user sent in the group, by attachment id "
                    "from the event/read_messages. Images return as image content; "
                    "other files return base64 JSON (<=2MB). Requires group_key.",
     "inputSchema": {"type": "object", "properties": {
         "group_key": {"type": "string"}, "attachment_id": {"type": "string"}},
         "required": ["group_key", "attachment_id"], "additionalProperties": False},
     "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False}},
    {"name": "send_media",
     "description": "Send a photo/video/file as the Dot bot to the one authorized "
                    "private Telegram group. Provide kind plus either a public https "
                    "url or data_base64 with filename. Optional caption. "
                    "Requires group_key. Rate-limited; fixed group only.",
     "inputSchema": {"type": "object", "properties": {
         "group_key": {"type": "string"},
         "kind": {"type": "string", "enum": ["photo", "video", "document", "animation", "audio"]},
         "url": {"type": "string"}, "data_base64": {"type": "string"},
         "filename": {"type": "string"}, "caption": {"type": "string", "maxLength": 500}},
         "required": ["group_key", "kind"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "claude_read_messages",
     "description": "Muse only: read pending Telegram rounds for Muse. Requires claude_key.",
     "inputSchema": {"type": "object", "properties": {
         "claude_key": {"type": "string"}},
         "required": ["claude_key"], "additionalProperties": False},
     "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False}},
    {"name": "claude_reply_message",
     "description": "Muse only: reply once to an open round as the Muse bot. Requires claude_key and round_id.",
     "inputSchema": {"type": "object", "properties": {
         "claude_key": {"type": "string"}, "round_id": {"type": "string"},
         "text": {"type": "string", "maxLength": 500}},
         "required": ["claude_key", "round_id", "text"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "claude_send_message",
     "description": "Muse only: send a proactive message as the Muse bot to the authorized group. Requires claude_key.",
     "inputSchema": {"type": "object", "properties": {
         "claude_key": {"type": "string"}, "text": {"type": "string", "maxLength": 500}},
         "required": ["claude_key", "text"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "claude_send_media",
     "description": "Muse only: send photo/video/file as the Muse bot to the authorized group via url or data_base64. Requires claude_key.",
     "inputSchema": {"type": "object", "properties": {
         "claude_key": {"type": "string"},
         "kind": {"type": "string", "enum": ["photo", "video", "document", "animation", "audio"]},
         "url": {"type": "string"}, "data_base64": {"type": "string"},
         "filename": {"type": "string"}, "caption": {"type": "string", "maxLength": 500}},
         "required": ["claude_key", "kind"], "additionalProperties": False},
     "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
]

SEND_MIN_GAP = 20


def send_proactive(cfg, text, who="dot"):
    """Dot-initiated message to the fixed authorized group only."""
    text = (text or "").strip()
    if not text or len(text) > 500:
        return "bad_text"
    if text.startswith(("/round", "/stop", "/start")):
        return "command_not_allowed"
    digest = hashlib.sha256(text.encode()).hexdigest()
    def fn(st):
        if st.get("stopped"):
            return "stopped"
        sends = [s for s in st.get("proactive_sends", []) if now() - s["ts"] < 86400]
        if sends and now() - sends[-1]["ts"] < SEND_MIN_GAP:
            return "too_soon"
        if any(s["digest"] == digest and now() - s["ts"] < 600 for s in sends):
            return "duplicate"
        st["proactive_sends"] = sends + [{"ts": now(), "digest": digest}]
        return None
    err = state_op(fn)
    if err:
        log_event("send_message_rejected", reason=err)
        return err
    try:
        tg_send(cfg, who, cfg["chat_id"], text)
    except Exception as e:
        log_event("send_message_failed", error_type=type(e).__name__)
        return "send_failed"
    log_event("send_message_sent", length=len(text))
    append_history(who, text)
    other = "Muse" if who == "dot" else "dot"
    if other in parse_mentions(text, leading_only=False):
        open_round(cfg, cfg["chat_id"], cfg.get("user_id", 0), text,
                   None, sender=who, depth=1)
    return None


def send_media_proactive(cfg, kind, url, data_base64, filename, caption, who="dot"):
    if kind not in MEDIA_KINDS or kind == "voice":
        return "bad_kind"
    caption = (caption or "").strip()
    if len(caption) > 500 or caption.startswith(("/round", "/stop", "/start")):
        return "bad_caption"
    try:
        if url:
            data = fetch_url_media(url)
            filename = filename or os.path.basename(url.split("?")[0]) or f"media_{kind}.bin"
        elif data_base64:
            data = base64.b64decode(data_base64)
            filename = filename or f"media_{kind}.bin"
        else:
            return "no_media"
    except Exception as e:
        log_event("send_media_fetch_failed", error_type=type(e).__name__)
        return "fetch_failed"
    if not data or len(data) > MAX_MEDIA_BYTES:
        return "bad_size"
    digest = hashlib.sha256(data).hexdigest()
    def fn(st):
        if st.get("stopped"):
            return "stopped"
        sends = [x for x in st.get("proactive_sends", []) if now() - x["ts"] < 86400]
        if sends and now() - sends[-1]["ts"] < SEND_MIN_GAP:
            return "too_soon"
        if any(x["digest"] == digest and now() - x["ts"] < 600 for x in sends):
            return "duplicate"
        st["proactive_sends"] = sends + [{"ts": now(), "digest": digest}]
        return None
    err = state_op(fn)
    if err:
        log_event("send_media_rejected", reason=err)
        return err
    try:
        tg_send_media(cfg, who, cfg["chat_id"], kind, data, filename, caption)
    except Exception as e:
        log_event("send_media_failed", error_type=type(e).__name__)
        return "send_failed"
    log_event("send_media_sent", media_kind=kind, size=len(data))
    append_history(who, caption or f"[{KIND_LABEL.get(kind, '附件')}]")
    # Store the sent file as an attachment so the other assistant can fetch
    # it via get_attachment (bot-sent media never arrives as an inbound
    # update for the sender, and the caption round must carry it).
    att_id = secrets.token_hex(8)
    os.makedirs(FILES_DIR, exist_ok=True)
    ext = os.path.splitext(filename)[1] or ".bin"
    dest = os.path.join(FILES_DIR, att_id + ext)
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    meta = {"id": att_id, "kind": kind, "filename": filename,
            "mime": "application/octet-stream", "size": len(data), "path": dest}
    state_op(lambda st: st.setdefault("attachments", {}).update({att_id: meta}))
    log_event("attachment_saved", att_id=att_id, media_kind=kind, size=len(data))
    other = "Muse" if who == "dot" else "dot"
    if other in parse_mentions(caption, leading_only=False):
        open_round(cfg, cfg["chat_id"], cfg.get("user_id", 0),
                   caption or f"[{KIND_LABEL.get(kind, '附件')}]",
                   None, sender=who, depth=1,
                   attachments=[{k: meta[k] for k in
                                 ("id", "kind", "filename", "mime", "size")}])
    return None

EVENT_DEF = {
    "name": "telegram.message.created",
    "description": "A new /round message from the user in the designated private Telegram group.",
    "delivery": ["webhook"],
    "inputSchema": {"type": "object", "properties": {
        "chat_id": {"type": "integer"}, "group_key": {"type": "string"}},
        "required": ["chat_id", "group_key"], "additionalProperties": False},
    "payloadSchema": {"type": "object", "properties": {
        "chat_id": {"type": "integer"}, "round_id": {"type": "string"},
        "text": {"type": "string"}, "sender": {"type": "string"},
        "mentions": {"type": "array", "items": {"type": "string"}},
        "context": {"type": "array", "items": {"type": "object",
            "properties": {"sender": {"type": "string"},
                           "text": {"type": "string"},
                           "ts": {"type": "integer"}}}},
        "attachments": {"type": "array", "items": {"type": "object",
            "properties": {"id": {"type": "string"}, "kind": {"type": "string"},
                           "filename": {"type": "string"},
                           "mime": {"type": "string"},
                           "size": {"type": "integer"}}}}},
        "required": ["chat_id", "round_id", "text", "sender"],
        "additionalProperties": False},
}


def rpc_result(i, r):
    return {"jsonrpc": "2.0", "id": i, "result": r}


def rpc_error(i, c, m):
    return {"jsonrpc": "2.0", "id": i, "error": {"code": c, "message": m}}


def tool_text(text, is_error=False):
    return {"content": [{"type": "text", "text": text}], "isError": is_error}


def handle_mcp(cfg, payload):
    method, req_id = payload.get("method"), payload.get("id")
    params = payload.get("params") or {}
    if method and method not in ("tools/list", "events/list", "initialize"):
        # Method-level audit log; never log secrets or message bodies.
        extra = {}
        if method == "tools/call":
            extra["tool"] = params.get("name")
        log_event("mcp_request", method=method, **extra)
    if method == "initialize":
        req = params.get("protocolVersion", "2025-03-26")
        return rpc_result(req_id, {
            "protocolVersion": req if req in SUPPORTED_PROTOCOLS else "2025-06-18",
            "capabilities": {"tools": {"listChanged": False}, "events": {}},
            "serverInfo": {"name": "telegram-ai-mcp-bridge", "version": "0.5.0"}})
    if method == "tools/list":
        return rpc_result(req_id, {"tools": TOOLS})
    # NOTE: do not implement server/discover; the platform falls back to
    # initialize on method-not-found, but rejects our discover schema.
    if method == "ping":
        return rpc_result(req_id, {})
    if method == "events/list":
        return rpc_result(req_id, {"events": [EVENT_DEF]})
    if method == "events/subscribe":
        args = params.get("arguments") or params.get("args") or {}
        delivery = params.get("delivery") or {}
        # Coerce chat_id (clients sometimes send it as a string) and trim key.
        try:
            chat_id = int(args.get("chat_id"))
        except (TypeError, ValueError):
            chat_id = None
        group_key = str(args.get("group_key") or "").strip()
        from urllib.parse import urlparse as _up
        log_event("subscribe_attempt", event=params.get("name"),
                  chat_id=chat_id, chat_id_type=type(args.get("chat_id")).__name__,
                  group_key_present=bool(group_key), group_key_len=len(group_key),
                  delivery_mode=delivery.get("mode"),
                  callback_host=_up(delivery.get("url", "")).hostname,
                  secret_present=bool(delivery.get("secret")))
        if params.get("name") != "telegram.message.created":
            log_event("subscribe_rejected", reason="unknown_event")
            return rpc_error(req_id, -32602, "unknown event")
        if chat_id != cfg.get("chat_id"):
            log_event("subscribe_rejected", reason="chat_id_mismatch")
            return rpc_error(req_id, -32001, "unauthorized subscription")
        if not check_group_key(cfg, group_key):
            log_event("subscribe_rejected", reason="group_key_mismatch")
            return rpc_error(req_id, -32001, "unauthorized subscription")
        url, secret = delivery.get("url", ""), delivery.get("secret", "")
        if delivery.get("mode") != "webhook" or not secret.startswith("whsec_"):
            log_event("subscribe_rejected", reason="bad_delivery")
            return rpc_error(req_id, -32602, "webhook delivery with whsec_ secret required")
        try:
            raw = base64.b64decode(secret.removeprefix("whsec_"))
            assert 24 <= len(raw) <= 64
        except Exception:
            log_event("subscribe_rejected", reason="bad_secret")
            return rpc_error(req_id, -32602, "bad signing secret")
        # Callback verification: signed challenge must be echoed.
        # Docs require X-MCP-Subscription-Id on the verification request too,
        # so derive the deterministic sub_id before verifying.
        sub_id = "sub_" + hashlib.sha256(
            f"{url}|telegram.message.created|{chat_id}".encode()).hexdigest()[:24]
        challenge = secrets.token_urlsafe(24)
        try:
            status, data = post_webhook(
                url, secret, f"msg_verification_{secrets.token_hex(6)}",
                {"type": "verification", "challenge": challenge}, sub_id=sub_id)
            echoed = json.loads(data).get("challenge")
        except Exception as e:
            log_event("callback_verification_failed", error_type=type(e).__name__)
            return {"jsonrpc": "2.0", "id": req_id, "error": {
                "code": -32015, "message": "callback verification failed",
                "data": {"reason": "timeout"}}}
        if not (200 <= status < 300 and hmac.compare_digest(str(echoed), challenge)):
            log_event("callback_verification_failed", status=status)
            return {"jsonrpc": "2.0", "id": req_id, "error": {
                "code": -32015, "message": "callback verification failed",
                "data": {"reason": "challenge_failed"}}}
        ttl_ms = params.get("ttlMs")
        expires = now() + (min(int(ttl_ms) // 1000, 7 * 86400)
                           if isinstance(ttl_ms, (int, float)) and ttl_ms > 0
                           else 7 * 86400)
        state_op(lambda st: st["subscriptions"].update(
            {sub_id: {"url": url, "secret": secret, "expires": expires}}))
        log_event("subscribed", sub_id=sub_id)
        return rpc_result(req_id, {
            "id": sub_id, "subscriptionId": sub_id,
            "name": "telegram.message.created",
            "delivery": {"mode": "webhook"},
            "refreshBefore": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(expires)),
            "cursor": None, "truncated": False})
    if method == "events/unsubscribe":
        args = params.get("arguments") or params.get("args") or {}
        delivery = params.get("delivery") or {}
        try:
            chat_id = int(args.get("chat_id"))
        except (TypeError, ValueError):
            chat_id = None
        group_key = str(args.get("group_key") or "").strip()
        if chat_id != cfg.get("chat_id") or not check_group_key(cfg, group_key):
            log_event("unsubscribe_rejected", reason="unauthorized")
            return rpc_error(req_id, -32001, "unauthorized subscription")
        sub_id = "sub_" + hashlib.sha256(
            f"{delivery.get('url','')}|telegram.message.created|{chat_id}"
            .encode()).hexdigest()[:24]
        state_op(lambda st: st["subscriptions"].pop(sub_id, None))
        log_event("unsubscribed", sub_id=sub_id)
        return rpc_result(req_id, {})
    if method == "tools/call":
        name, args = params.get("name"), params.get("arguments") or {}
        if name == "ping":
            return rpc_result(req_id, tool_text("pong"))
        if name.startswith("claude_"):
            if not check_claude_key(cfg, str(args.get("claude_key") or "").strip()):
                log_event("tool_rejected", tool=name, reason="claude_key_mismatch")
                return rpc_result(req_id, tool_text("unauthorized", True))
            if name == "claude_read_messages":
                st = load_json(STATE_PATH, {})
                pending = [
                    {"round_id": r["id"], "text": r["word"], "created": r["created"],
                     "expires": r["expires"],
                     "dot_reply": r["replies"].get("dot", {}).get("text"),
                     "mentions": r.get("mentions", []),
                     "sender": r.get("sender", "user"),
                     "attachments": r.get("attachments", []),
                     "context": recent_context(st)}
                    for r in st.get("rounds", {}).values()
                    if not r["closed"] and now() <= r["expires"]
                    and "Muse" not in r["replies"]]
                return rpc_result(req_id, tool_text(json.dumps(pending, ensure_ascii=False)))
            if name == "claude_reply_message":
                err = record_reply(cfg, "Muse", args.get("round_id", ""), args.get("text", ""))
                return rpc_result(req_id, tool_text(err or "sent", bool(err)))
            if name == "claude_send_message":
                err = send_proactive(cfg, args.get("text", ""), who="Muse")
                return rpc_result(req_id, tool_text(err or "sent", bool(err)))
            if name == "claude_send_media":
                err = send_media_proactive(cfg, args.get("kind", ""), args.get("url"),
                                           args.get("data_base64"), args.get("filename"),
                                           args.get("caption", ""), who="Muse")
                return rpc_result(req_id, tool_text(err or "sent", bool(err)))
            return rpc_error(req_id, -32602, "unknown tool")
        if name in ("read_messages", "reply_message", "send_message", "get_attachment", "send_media"):
            if not (check_group_key(cfg, str(args.get("group_key") or "").strip())
                    or (name == "get_attachment" and check_claude_key(
                        cfg, str(args.get("claude_key") or "").strip()))):
                log_event("tool_rejected", tool=name, reason="group_key_mismatch")
                return rpc_result(req_id, tool_text("unauthorized", True))
            if name == "send_media":
                err = send_media_proactive(cfg, args.get("kind", ""), args.get("url"),
                                           args.get("data_base64"), args.get("filename"),
                                           args.get("caption", ""))
                return rpc_result(req_id, tool_text(err or "sent", bool(err)))
            if name == "get_attachment":
                st = load_json(STATE_PATH, {})
                meta = st.get("attachments", {}).get(args.get("attachment_id", ""))
                if not meta or not os.path.exists(meta.get("path", "")):
                    return rpc_result(req_id, tool_text("unknown_attachment", True))
                with open(meta["path"], "rb") as fh:
                    raw = fh.read()
                if meta["kind"] == "photo" or meta["mime"].startswith("image/"):
                    return rpc_result(req_id, {"content": [
                        {"type": "image",
                         "data": base64.b64encode(raw).decode(),
                         "mimeType": meta["mime"]}], "isError": False})
                if len(raw) > 2 * 1024 * 1024:
                    return rpc_result(req_id, tool_text(json.dumps(
                        {k: meta[k] for k in ("id", "kind", "filename", "mime", "size")},
                        ensure_ascii=False) + " too_large_for_base64", True))
                return rpc_result(req_id, tool_text(json.dumps(
                    {"filename": meta["filename"], "mime": meta["mime"],
                     "size": meta["size"],
                     "data_base64": base64.b64encode(raw).decode()},
                    ensure_ascii=False)))
            if name == "send_message":
                err = send_proactive(cfg, args.get("text", ""))
                return rpc_result(req_id, tool_text(err or "sent", bool(err)))
            if name == "read_messages":
                st = load_json(STATE_PATH, {})
                pending = [
                    {"round_id": r["id"], "text": r["word"], "created": r["created"],
                     "attachments": r.get("attachments", []),
                     "context": recent_context(st)}
                    for r in st.get("rounds", {}).values()
                    if not r["closed"] and now() <= r["expires"]
                    and "dot" not in r["replies"]]
                return rpc_result(req_id, tool_text(json.dumps(pending, ensure_ascii=False)))
            err = record_reply(cfg, "dot", args.get("round_id", ""), args.get("text", ""))
            return rpc_result(req_id, tool_text(err or "sent", bool(err)))
        return rpc_error(req_id, -32602, "unknown tool")
    return rpc_error(req_id, -32601, "method not found")


# ---------- First-run setup page ----------
def setup_needed(cfg):
    bots = cfg.get("bots") or {}
    return not (cfg.get("chat_id") and cfg.get("group_key_sha256")
                and cfg.get("claude_key_sha256")
                and all((bots.get(w) or {}).get("token") for w in ("dot", "Muse")))


SETUP_HTML = """<!doctype html><html lang=zh-CN><head><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<title>Telegram AI MCP Bridge - 首次配置 / Setup</title>
<style>
body{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;max-width:680px;
margin:32px auto;padding:0 16px 48px;line-height:1.55;color:#1a1a1a}
.top{display:flex;justify-content:space-between;align-items:center;gap:12px}
.lang button{margin:0;padding:6px 14px;border:1px solid #bbb;background:#fff;
cursor:pointer;border-radius:999px}
.lang button.on{background:#1a73e8;color:#fff;border-color:#1a73e8}
.en{display:none}body.lang-en .zh{display:none}body.lang-en .en{display:inline}
.guide{background:#f4f8ff;border:1px solid #c9dcfb;border-radius:12px;
padding:6px 20px 12px;margin:18px 0}
.guide ol{padding-left:22px}.guide li{margin:8px 0}
code{background:#eceff3;padding:1px 6px;border-radius:6px}
label{display:block;margin:16px 0 4px;font-weight:600}
input{width:100%;padding:9px;box-sizing:border-box;margin-top:4px;
border:1px solid #bbb;border-radius:8px;font:inherit}
small{display:block;color:#666;font-weight:400;margin-top:3px}
button[type=submit]{margin-top:24px;padding:11px 26px;font-size:16px;
background:#1a73e8;color:#fff;border:0;border-radius:8px;cursor:pointer}
fieldset{border:1px solid #ddd;border-radius:12px;margin:20px 0;padding:4px 18px 16px}
legend{font-weight:700;padding:0 8px}
</style></head><body>
<div class=top><h2><span class=zh>首次配置</span><span class=en>First-run setup</span></h2>
<div class=lang><button type=button id=btn-zh class=on onclick="setLang('zh')">中文</button>
<button type=button id=btn-en onclick="setLang('en')">English</button></div></div>
<p><span class=zh>只需填一次，保存后本页自动锁定。两个 K 可留空自动生成（保存后只显示一次），也可自己填；服务器只存哈希。Bot Token 不要发给任何人。</span>
<span class=en>Fill this in once; after saving, this page locks itself. Leave the two keys blank to auto-generate them (shown once after saving), or type your own; only hashes are stored. Never share bot tokens.</span></p>

<div class=guide>
<h3><span class=zh>新手引导（照着做，约 5 分钟）</span><span class=en>Beginner guide (about 5 minutes)</span></h3>
<ol>
<li><span class=zh>在 Telegram 里找 <code>@BotFather</code>，发 <code>/newbot</code> 建第一个 Bot：先起名字，再起以 <code>bot</code> 结尾的用户名，复制它给的 Token。再重复一次，建第二个 Bot。</span>
<span class=en>Message <code>@BotFather</code> in Telegram and send <code>/newbot</code> to create the first bot: pick a name, then a username ending in <code>bot</code>, and copy the token it gives you. Repeat for the second bot.</span></li>
<li><span class=zh>仍在 BotFather 里，对两个 Bot 分别发 <code>/setprivacy</code> 并选 <code>Disable</code>，否则它们看不到群里的普通消息。</span>
<span class=en>Still in BotFather, send <code>/setprivacy</code> for each bot and choose <code>Disable</code>, otherwise they cannot see ordinary group messages.</span></li>
<li><span class=zh>新建一个私有群，把两个 Bot 都拉进去。</span>
<span class=en>Create a private group and add both bots to it.</span></li>
<li><span class=zh>拿 ID：你的用户 ID 可私聊 <code>@userinfobot</code> 查看；群 ID 可临时把 <code>@getidsbot</code> 拉进群查看（超级群 ID 以 <code>-100</code> 开头），看完把它移出群。Bot ID 就是 Token 里冒号前面的那串数字。</span>
<span class=en>Get the IDs: message <code>@userinfobot</code> for your user ID; temporarily add <code>@getidsbot</code> to the group to see the group ID (supergroup IDs start with <code>-100</code>), then remove it. A bot ID is the number before the colon in its token.</span></li>
<li><span class=zh>把下面填完保存，然后重启服务，把保存后显示的 <code>group_key</code> 给助手 A、<code>claude_key</code> 给助手 B。本页默认只能在本机或 SSH 隧道里打开；远程配置需先在环境变量设 <code>TG_SETUP_TOKEN</code> 并填到最后一栏。</span>
<span class=en>Fill in the form below and save, restart the service, then give <code>group_key</code> to assistant A and <code>claude_key</code> to assistant B. This page is localhost / SSH-tunnel only by default; for remote setup set <code>TG_SETUP_TOKEN</code> in the environment and enter it in the last field.</span></li>
</ol></div>

<form method=POST action=/setup>
<input type=hidden name=lang id=lang value=zh>
<label><span class=zh>群 ID</span><span class=en>Group chat ID</span>
<input name=chat_id required placeholder=-1001234567890>
<small><span class=zh>引导第 4 步拿到的群 ID，带负号一起填。</span><span class=en>The group ID from step 4, including the minus sign.</span></small></label>
<label><span class=zh>你的 Telegram 用户 ID</span><span class=en>Your Telegram user ID</span>
<input name=user_id required placeholder=123456789>
<small><span class=zh>私聊 @userinfobot 就能看到，是纯数字，不是 @用户名。</span><span class=en>From @userinfobot; digits only, not your @username.</span></small></label>

<fieldset><legend><span class=zh>助手 A 的 Bot</span><span class=en>Assistant A bot</span></legend>
<label>Token <input name=dot_token type=password autocomplete=off required
data-ph-zh="BotFather 给的 Token" data-ph-en="Token from BotFather">
<small><span class=zh>形如 123456:ABC-DEF…，整串复制。</span><span class=en>Looks like 123456:ABC-DEF…; copy the whole string.</span></small></label>
<label><span class=zh>用户名</span><span class=en>Username</span>
<input name=dot_username required placeholder=agent_a_bot>
<small><span class=zh>以 bot 结尾的那个，可带可不带 @。</span><span class=en>The one ending in bot; @ is optional.</span></small></label>
<label><span class=zh>Bot ID（可空）</span><span class=en>Bot ID (optional)</span>
<input name=dot_id placeholder=123456789>
<small><span class=zh>Token 冒号前面的数字，不确定可留空。</span><span class=en>The number before the colon in the token; leave blank if unsure.</span></small></label>
</fieldset>

<fieldset><legend><span class=zh>助手 B 的 Bot</span><span class=en>Assistant B bot</span></legend>
<label>Token <input name=claude_token type=password autocomplete=off required
data-ph-zh="BotFather 给的 Token" data-ph-en="Token from BotFather">
<small><span class=zh>第二个 Bot 的 Token，别和 A 填成同一个。</span><span class=en>The second bot's token; do not reuse A's.</span></small></label>
<label><span class=zh>用户名</span><span class=en>Username</span>
<input name=claude_username required placeholder=agent_b_bot>
<small><span class=zh>以 bot 结尾的那个，可带可不带 @。</span><span class=en>The one ending in bot; @ is optional.</span></small></label>
<label><span class=zh>Bot ID（可空）</span><span class=en>Bot ID (optional)</span>
<input name=claude_id placeholder=123456789>
<small><span class=zh>Token 冒号前面的数字，不确定可留空。</span><span class=en>The number before the colon in the token; leave blank if unsure.</span></small></label>
</fieldset>

<label>group_key <span class=zh>（助手 A 用）</span><span class=en>(for assistant A)</span>
<input name=group_key type=password autocomplete=off
data-ph-zh="留空自动生成" data-ph-en="blank = auto-generate">
<small><span class=zh>新手直接留空，保存后把显示的 K 交给助手 A。</span><span class=en>Beginners: leave blank and give the key shown after saving to assistant A.</span></small></label>
<label>claude_key <span class=zh>（助手 B 用）</span><span class=en>(for assistant B)</span>
<input name=claude_key type=password autocomplete=off
data-ph-zh="留空自动生成" data-ph-en="blank = auto-generate">
<small><span class=zh>新手直接留空，保存后把显示的 K 交给助手 B。</span><span class=en>Beginners: leave blank and give the key shown after saving to assistant B.</span></small></label>
<label><span class=zh>Setup token（仅远程配置时填）</span><span class=en>Setup token (remote setup only)</span>
<input name=setup_token type=password autocomplete=off
data-ph-zh="本机打开请留空" data-ph-en="blank on localhost">
<small><span class=zh>在本机或 SSH 隧道里打开时留空；远程打开时填环境变量 TG_SETUP_TOKEN 的值。</span><span class=en>Leave blank on localhost / SSH tunnel; for remote setup enter the TG_SETUP_TOKEN value.</span></small></label>
<button type=submit><span class=zh>保存并锁定配置</span><span class=en>Save and lock setup</span></button>
</form>
<script>
function setLang(l){
 document.body.className = l === 'en' ? 'lang-en' : '';
 document.documentElement.lang = l === 'en' ? 'en' : 'zh-CN';
 document.getElementById('lang').value = l;
 document.getElementById('btn-zh').className = l === 'zh' ? 'on' : '';
 document.getElementById('btn-en').className = l === 'en' ? 'on' : '';
 document.querySelectorAll('[data-ph-zh]').forEach(function(i){
   i.placeholder = i.getAttribute('data-ph-' + l);});
}
setLang('zh');
</script>
</body></html>"""


_setup_lock = threading.Lock()


def setup_allowed(client_ip, forwarded_for, token):
    """Setup submission: direct localhost, or the install token.

    X-Forwarded-For is never trusted: its presence means the request came
    through a proxy (where client_ip is the proxy, often loopback, and the
    header itself is client-spoofable), so proxied requests always need
    TG_SETUP_TOKEN, submitted in the POST body -- never in the URL, where
    it would land in proxy/access logs.
    """
    want = os.environ.get("TG_SETUP_TOKEN", "")
    if want and token and hmac.compare_digest(token, want):
        return True
    if forwarded_for:
        return False
    return client_ip in ("127.0.0.1", "::1")


def handle_setup(form):
    """Write config.json from setup form. Returns (status, html)."""
    def v(k):
        x = form.get(k, "")
        return (x[0] if isinstance(x, list) else x).strip()
    try:
        chat_id, user_id = int(v("chat_id")), int(v("user_id"))
    except ValueError:
        return 400, "chat_id / user_id must be numbers"
    group_key = v("group_key") or secrets.token_urlsafe(24)
    claude_key = v("claude_key") or secrets.token_urlsafe(24)
    cfg = {
        "chat_id": chat_id, "user_id": user_id,
        "bot_ids": {"dot": int(v("dot_id") or 0), "Muse": int(v("claude_id") or 0)},
        "group_key_sha256": hashlib.sha256(group_key.encode()).hexdigest(),
        "claude_key_sha256": hashlib.sha256(claude_key.encode()).hexdigest(),
        "bots": {
            "dot": {"token": v("dot_token"), "username": v("dot_username").lstrip("@")},
            "Muse": {"token": v("claude_token"), "username": v("claude_username").lstrip("@")},
        },
    }
    if setup_needed(cfg):
        return 400, "missing required fields"
    os.makedirs(BASE, exist_ok=True)
    # Claim setup atomically: concurrent first-run submissions serialize
    # here and only the first writes config; the rest get 409.
    with _setup_lock:
        if not setup_needed(config()):
            return 409, "setup already completed"
        save_json(CONFIG_PATH, cfg)  # created 0600 by save_json
    log_event("setup_completed")
    if v("lang") == "en":
        head = "Saved. Setup is now locked."
        body = ("Restart the service, then give each assistant its key "
                "(shown once, store them safely):")
    else:
        head = "已保存，配置页已锁定。"
        body = ("重启服务后，把下面两个 K 分别交给对应助手"
                "（只显示这一次，请妥善保存）：")
    return 200, (f"<!doctype html><meta charset=utf-8><h2>{head}</h2>"
                 f"<p>{body}</p>"
                 f"<p>group_key: <code>{html_lib.escape(group_key)}</code></p>"
                 f"<p>claude_key: <code>{html_lib.escape(claude_key)}</code></p>")


class Handler(BaseHTTPRequestHandler):
    server_version = "TgRelay/0.5"

    def log_message(self, fmt, *args):
        pass

    def _rate_limited(self):
        t = time.monotonic()
        q = _hits.setdefault(self.client_address[0], deque())
        while q and t - q[0] > 60:
            q.popleft()
        q.append(t)
        return len(q) > 120

    def _json(self, status, obj):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _html(self, status, html):
        body = html.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/setup" and setup_needed(config()):
            if not (setup_allowed(self.client_address[0],
                                  self.headers.get("X-Forwarded-For", ""), "")
                    or os.environ.get("TG_SETUP_TOKEN")):
                self._html(403, "Setup is localhost-only. Set TG_SETUP_TOKEN "
                                "in the environment for remote first setup; "
                                "the token is entered in the setup form.")
                return
            self._html(200, SETUP_HTML)
        elif path == "/wake-counter":
            st = load_json(STATE_PATH, {})
            self._json(200, {"counter": st.get("claude_counter", 0)})
        elif path == "/mcp":
            self._json(405, rpc_error(None, -32000, "POST only"))
        else:
            self._json(404, rpc_error(None, -32000, "not found"))

    def do_POST(self):
        if self.path.split("?")[0] == "/setup":
            if not setup_needed(config()):
                self._json(404, rpc_error(None, -32000, "setup locked"))
                return
            from urllib.parse import parse_qs
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if 0 < length <= 65536 else b""
            form = parse_qs(raw.decode("utf-8", "replace"))
            _token = (form.get("setup_token", [""])[0]
                      or self.headers.get("X-Setup-Token", ""))
            if not setup_allowed(self.client_address[0],
                                 self.headers.get("X-Forwarded-For", ""), _token):
                self._json(403, rpc_error(None, -32000, "setup is localhost-only"))
                return
            status, html = handle_setup(form)
            self._html(status, html)
            return
        if self.path.split("?")[0] != "/mcp":
            self._json(404, rpc_error(None, -32000, "not found"))
            return
        if self._rate_limited():
            self._json(429, rpc_error(None, -32000, "rate limited"))
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > 16 * 1024 * 1024:
            self._json(413, rpc_error(None, -32000, "bad body size"))
            return
        try:
            payload = json.loads(self.rfile.read(length))
        except Exception:
            self._json(400, rpc_error(None, -32700, "parse error"))
            return
        if isinstance(payload, dict) and "id" not in payload:
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if not isinstance(payload, dict):
            self._json(400, rpc_error(None, -32600, "invalid request"))
            return
        self._json(200, handle_mcp(config(), payload))


def main():
    cfg = config()
    if len(sys.argv) > 1 and sys.argv[1] == "claude-next":
        st = load_json(STATE_PATH, {})
        pending = [
            {"round_id": r["id"], "text": r["word"], "created": r["created"],
             "expires": r["expires"],
             "dot_reply": r["replies"].get("dot", {}).get("text"),
             "mentions": r.get("mentions", []), "sender": r.get("sender", "user"),
             "attachments": [
                 {**a, "path": load_json(STATE_PATH, {}).get("attachments", {})
                  .get(a.get("id", ""), {}).get("path")}
                 for a in r.get("attachments", [])]}
            for r in st.get("rounds", {}).values()
            if not r["closed"] and now() <= r["expires"] and "Muse" not in r["replies"]]
        print(json.dumps(pending, ensure_ascii=False))
        return
    if len(sys.argv) > 3 and sys.argv[1] == "claude-send-media":
        # claude-send-media <kind> <server_path> [caption]
        kind, path = sys.argv[2], sys.argv[3]
        caption = sys.argv[4] if len(sys.argv) > 4 else ""
        if kind not in MEDIA_KINDS or not os.path.exists(path):
            print("bad_kind_or_path"); raise SystemExit(1)
        with open(path, "rb") as fh:
            data = fh.read()
        if len(data) > MAX_MEDIA_BYTES:
            print("too_large"); raise SystemExit(1)
        tg_send_media(cfg, "Muse", cfg["chat_id"], kind, data,
                      os.path.basename(path), caption)
        log_event("send_media_sent", who="Muse", media_kind=kind, size=len(data))
        print("sent")
        return
    if len(sys.argv) > 3 and sys.argv[1] == "claude-reply":
        err = record_reply(cfg, "Muse", sys.argv[2], sys.argv[3])
        print(err or "sent")
        raise SystemExit(1 if err else 0)
    os.makedirs(BASE, exist_ok=True)
    for who in ("dot", "Muse"):
        if cfg.get("bots", {}).get(who, {}).get("token"):
            threading.Thread(target=poll_bot, args=(cfg, who), daemon=True).start()
    host = os.environ.get("TG_RELAY_HOST", "127.0.0.1")
    port = int(os.environ.get("TG_RELAY_PORT", "8766"))
    print(f"tg-relay listening {host}:{port}", flush=True)
    ThreadingHTTPServer((host, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
