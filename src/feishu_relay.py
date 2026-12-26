#!/usr/bin/env python3
"""Feishu (Lark) AI MCP bridge: one user + two AI assistants, one group.

Same kernel rules as the Telegram relay (relay.py): rounds, one reply per
assistant per round, dedupe, /stop, depth-capped bot-to-bot @, last-20
context, dual keys (group_key for Dot, claude_key for Muse), attachments
fetchable via get_attachment, MCP Events webhook push for Dot, and a bare
GET /wake-counter for Muse's polling hook.

Platform layer is Feishu instead of Telegram:
- Two enterprise self-built app bots receive im.message.receive_v1 over
  lark-oapi long connections. The SDK shares a global event loop, so each
  bot runs in its own subprocess (`feishu_relay.py --ws bot1|bot2`) and
  appends normalized events to a JSONL queue the main process consumes.
- Sending uses tenant_access_token (cached) + im/v1/messages; media is
  uploaded first (im/v1/images <=10MB, im/v1/files <=30MB), then sent.
- Inbound file/image resources are downloaded via
  im/v1/messages/{message_id}/resources/{file_key} and stored as
  attachments on the round so the other assistant can fetch them.

Config: feishu-config.json in FEISHU_RELAY_HOME (default /opt/tg-relay):
  {"chat_id": "oc_...", "user_open_ids": ["ou_..."],
   "bots": {"bot1": {"app_id": "...", "app_secret": "...", "open_id": "ou_..."},
            "bot2": {...}},
   "roles": {"Muse": "bot1", "dot": "bot2"},          # optional
   "group_key_sha256": "...", "claude_key_sha256": "..."}
Secrets live only in that server-side file (0600). Never log them.
"""
import base64
import hashlib
import hmac
import http.client
import ipaddress
import json
import mimetypes
import os
import re
import secrets
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.environ.get("FEISHU_RELAY_HOME", "/opt/tg-relay")
CONFIG_PATH = os.path.join(BASE, "feishu-config.json")
STATE_PATH = os.path.join(BASE, "feishu-state.json")
LOG_PATH = os.path.join(BASE, "feishu-relay-events.jsonl")
QUEUE_PATH = os.path.join(BASE, "feishu-queue.jsonl")
QUEUE_OFFSET_PATH = os.path.join(BASE, "feishu-queue.offset")
FILES_DIR = os.path.join(BASE, "feishu-files")
FS_API = os.environ.get("FEISHU_API_BASE", "https://open.feishu.cn")
ROUND_TTL = 600
MIN_ROUND_GAP = 5
MAX_DEPTH = 15
MAX_MEDIA_BYTES = 20 * 1024 * 1024
HISTORY_KEEP = 100
CONTEXT_MESSAGES = 20
SUPPORTED_PROTOCOLS = {"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}
EVENT_NAME = "feishu.message.created"
_lock = threading.Lock()
_hits = {}
_token_cache = {}  # bot key -> (token, expires_at)
_token_lock = threading.Lock()


def now():
    return int(time.time())


def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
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
    return load_json(CONFIG_PATH, {})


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
    with _lock:
        st = load_json(STATE_PATH, {})
        for key, default in (("rounds", {}), ("subscriptions", {}),
                             ("seen_messages", {}), ("sent_messages", {}),
                             ("attachments", {}), ("claude_counter", 0),
                             ("round_starts", []), ("stopped", False),
                             ("history", []), ("proactive_sends", [])):
            st.setdefault(key, default)
        result = fn(st)
        save_json(STATE_PATH, st)
        return result


def append_history(sender, text):
    text = (text or "").strip()[:500]
    if not text:
        return
    state_op(lambda st: st.update(history=(st.get("history", []) +
             [{"sender": sender, "text": text, "ts": now()}])[-HISTORY_KEEP:]))


def recent_context(st=None):
    if st is None:
        st = load_json(STATE_PATH, {})
    return st.get("history", [])[-CONTEXT_MESSAGES:]


def _check_key(cfg, field, key):
    want = cfg.get(field, "")
    if not want or not key:
        return False
    return hmac.compare_digest(hashlib.sha256(key.encode()).hexdigest(), want)


def check_group_key(cfg, key):
    return _check_key(cfg, "group_key_sha256", key)


def check_claude_key(cfg, key):
    return _check_key(cfg, "claude_key_sha256", key)


# ---------- identity mapping ----------
def role_bot(cfg, who):
    """Assistant role ('Muse'/'dot') -> config bot key ('bot1'/'bot2')."""
    return (cfg.get("roles") or {}).get(who, {"Muse": "bot1", "dot": "bot2"}[who])


def bot_role(cfg, bot_key):
    for who in ("Muse", "dot"):
        if role_bot(cfg, who) == bot_key:
            return who
    return None


def role_open_id(cfg, who):
    return (cfg.get("bots", {}).get(role_bot(cfg, who), {}) or {}).get("open_id", "")


def open_id_role(cfg, open_id):
    for who in ("Muse", "dot"):
        if open_id and role_open_id(cfg, who) == open_id:
            return who
    return None


# ---------- Feishu HTTP (stubbed in tests) ----------
def _http_json(method, url, token=None, payload=None, timeout=20):
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(
        url, method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def _http_multipart(url, token, fields, file_field, filename, data, timeout=60):
    boundary = "----feishu" + secrets.token_hex(8)
    body = b""
    for k, v in fields.items():
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f"name=\"{k}\"\r\n\r\n{v}\r\n").encode()
    mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    body += (f"--{boundary}\r\nContent-Disposition: form-data; "
             f"name=\"{file_field}\"; filename=\"{filename}\"\r\n"
             f"Content-Type: {mime}\r\n\r\n").encode() + data + b"\r\n"
    body += f"--{boundary}--\r\n".encode()
    req = urllib.request.Request(url, method="POST", data=body, headers={
        "Authorization": "Bearer " + token,
        "Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def _http_bytes(url, token, timeout=60):
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def tenant_token(cfg, who):
    bot_key = role_bot(cfg, who)
    with _token_lock:
        tok, exp = _token_cache.get(bot_key, (None, 0))
        if tok and exp - now() > 300:
            return tok
        bot = cfg["bots"][bot_key]
        r = _http_json("POST", f"{FS_API}/open-apis/auth/v3/tenant_access_token/internal",
                       payload={"app_id": bot["app_id"],
                                "app_secret": bot["app_secret"]})
        if r.get("code") != 0:
            raise RuntimeError(f"tenant_token code={r.get('code')}")
        tok = r["tenant_access_token"]
        _token_cache[bot_key] = (tok, now() + int(r.get("expire", 7200)))
        return tok


ALIASES = {"Muse": ("muse", "claude"), "dot": ("dot",)}


def render_mentions(cfg, text):
    """@Muse/@claude/@dot (or @bot1/@bot2) -> Feishu <at> markup."""
    for who in ("Muse", "dot"):
        oid = role_open_id(cfg, who)
        if not oid:
            continue
        for alias in ALIASES[who] + (role_bot(cfg, who),):
            text = re.sub(r"@" + re.escape(alias) + r"(?![A-Za-z0-9_])",
                          f'<at user_id="{oid}">{alias}</at>', text,
                          flags=re.IGNORECASE)
    return text


def parse_text_mentions(cfg, text):
    """Roles mentioned via @claude/@dot/@botN or existing <at> markup."""
    found = []
    low = (text or "").lower()
    for who in ("Muse", "dot"):
        oid = role_open_id(cfg, who)
        if (any(re.search(r"@" + re.escape(a) + r"(?![a-z0-9_])", low)
                for a in ALIASES[who] + (role_bot(cfg, who),))
                or (oid and f'user_id="{oid}"' in text)):
            found.append(who)
    return found


def fs_send(cfg, who, chat_id, text):
    payload = {"receive_id": chat_id, "msg_type": "text",
               "content": json.dumps({"text": render_mentions(cfg, text)},
                                     ensure_ascii=False)}
    r = _http_json("POST", f"{FS_API}/open-apis/im/v1/messages?receive_id_type=chat_id",
                   token=tenant_token(cfg, who), payload=payload)
    if r.get("code") != 0:
        raise RuntimeError(f"send code={r.get('code')}")
    return r.get("data", {})


def _file_type(filename, kind):
    ext = os.path.splitext(filename)[1].lower().lstrip(".")
    if kind == "video" or ext == "mp4":
        return "mp4"
    if kind == "audio" or ext in ("opus", "ogg"):
        return "opus"
    return {"pdf": "pdf", "doc": "doc", "docx": "doc", "xls": "xls",
            "xlsx": "xls", "ppt": "ppt", "pptx": "ppt"}.get(ext, "stream")


def fs_send_media(cfg, who, chat_id, kind, data, filename, caption=""):
    token = tenant_token(cfg, who)
    if kind == "photo":
        r = _http_multipart(f"{FS_API}/open-apis/im/v1/images", token,
                            {"image_type": "message"}, "image", filename, data)
        if r.get("code") != 0:
            raise RuntimeError(f"image upload code={r.get('code')}")
        msg_type, content = "image", {"image_key": r["data"]["image_key"]}
    else:
        r = _http_multipart(f"{FS_API}/open-apis/im/v1/files", token,
                            {"file_type": _file_type(filename, kind),
                             "file_name": filename}, "file", filename, data)
        if r.get("code") != 0:
            raise RuntimeError(f"file upload code={r.get('code')}")
        msg_type, content = "file", {"file_key": r["data"]["file_key"]}
    r = _http_json("POST", f"{FS_API}/open-apis/im/v1/messages?receive_id_type=chat_id",
                   token=token,
                   payload={"receive_id": chat_id, "msg_type": msg_type,
                            "content": json.dumps(content)})
    if r.get("code") != 0:
        raise RuntimeError(f"media send code={r.get('code')}")
    result = r.get("data", {})
    remember_sent(result.get("message_id"))
    if caption:
        # Feishu file/image messages carry no caption; send it as follow-up
        # text so the @mention is visible in the group.
        try:
            cap = fs_send(cfg, who, chat_id, caption)
            remember_sent(cap.get("message_id"))
        except Exception as e:
            log_event("caption_send_failed", error_type=type(e).__name__)
    return result


def fs_download_resource(cfg, who, message_id, file_key, res_type="file"):
    url = (f"{FS_API}/open-apis/im/v1/messages/{message_id}"
           f"/resources/{file_key}?type={res_type}")
    return _http_bytes(url, tenant_token(cfg, who))


def remember_sent(message_id):
    if message_id:
        state_op(lambda st: st["sent_messages"].update({message_id: now()}))


# ---------- rounds ----------
def open_round(cfg, word, message_id, sender="user", depth=0, attachments=None,
               mentions=None):
    if mentions is None:
        mentions = parse_text_mentions(cfg, word)
    def fn(st):
        if st["stopped"]:
            return None, "stopped"
        starts = [t for t in st["round_starts"] if now() - t < 86400]
        if sender == "user" and starts and now() - starts[-1] < MIN_ROUND_GAP:
            return None, "too_soon"
        rid = secrets.token_hex(6)
        st["rounds"][rid] = {
            "id": rid, "chat_id": cfg.get("chat_id"), "word": word,
            "message_id": message_id, "created": now(),
            "expires": now() + ROUND_TTL, "replies": {}, "closed": False,
            "mentions": mentions, "sender": sender, "depth": depth,
            "attachments": attachments or [],
        }
        st["round_starts"] = starts + [now()]
        if sender != "Muse" and (not mentions or "Muse" in mentions):
            st["claude_counter"] += 1
        return rid, None
    rid, err = state_op(fn)
    if rid:
        log_event("round_opened", round_id=rid, sender=sender,
                  mentions=mentions, depth=depth)
        if sender != "dot" and (not mentions or "dot" in mentions):
            deliver_event(cfg, rid, word, sender=sender, mentions=mentions,
                          attachments=attachments or [])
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
    rnd = load_json(STATE_PATH, {})["rounds"][round_id]
    try:
        sent = fs_send(cfg, who, rnd["chat_id"], text)
        remember_sent(sent.get("message_id"))
    except Exception as e:
        log_event("reply_send_failed", who=who, round_id=round_id,
                  error_type=type(e).__name__)
        return "send_failed"
    log_event("reply_sent", who=who, round_id=round_id)
    append_history(who, text)
    other = "dot" if who == "Muse" else "Muse"
    if other in parse_text_mentions(cfg, text) and rnd.get("depth", 0) < MAX_DEPTH:
        open_round(cfg, text[:500], rnd["message_id"], sender=who,
                   depth=rnd.get("depth", 0) + 1, mentions=[other])
    return None


KIND_LABEL = {"photo": "图片", "video": "视频", "document": "文件",
              "audio": "音频"}


def store_attachment(kind, filename, data):
    att_id = secrets.token_hex(8)
    os.makedirs(FILES_DIR, exist_ok=True)
    ext = os.path.splitext(filename)[1] or ".bin"
    dest = os.path.join(FILES_DIR, att_id + ext)
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    meta = {"id": att_id, "kind": kind, "filename": filename,
            "mime": mimetypes.guess_type(filename)[0] or "application/octet-stream",
            "size": len(data), "path": dest}
    state_op(lambda st: st["attachments"].update({att_id: meta}))
    log_event("attachment_saved", att_id=att_id, media_kind=kind, size=len(data))
    return {k: meta[k] for k in ("id", "kind", "filename", "mime", "size")}


def _event_media(ev):
    """Normalized event -> (kind, file_key, filename, res_type) or None."""
    mt = ev.get("message_type")
    try:
        content = json.loads(ev.get("content") or "{}")
    except Exception:
        content = {}
    if mt == "image" and content.get("image_key"):
        return "photo", content["image_key"], "image.png", "image"
    if mt == "file" and content.get("file_key"):
        return "document", content["file_key"], content.get("file_name", "file.bin"), "file"
    if mt == "media" and content.get("file_key"):
        return "video", content["file_key"], content.get("file_name", "video.mp4"), "file"
    if mt == "audio" and content.get("file_key"):
        return "audio", content["file_key"], "audio.opus", "file"
    return None


def _event_text(ev):
    try:
        content = json.loads(ev.get("content") or "{}")
    except Exception:
        return ""
    return (content.get("text") or "").strip()


def handle_event(cfg, via_bot, ev):
    """ev: normalized dict from a WS subprocess. via_bot: 'bot1'/'bot2'."""
    chat_id = ev.get("chat_id")
    if cfg.get("chat_id") and chat_id != cfg["chat_id"]:
        return
    message_id = ev.get("message_id")
    sender_id = ev.get("sender_id")
    sender_role = open_id_role(cfg, sender_id)
    text = _event_text(ev)
    # Feishu renders @bot as @_user_N placeholders; mentions carry open_ids.
    mention_roles = [r for r in (open_id_role(cfg, oid)
                                 for oid in ev.get("mentions", [])) if r]
    if sender_role:  # a bot spoke (seen via include_bot permission)
        st = load_json(STATE_PATH, {})
        if message_id in st.get("sent_messages", {}):
            return  # our own relay send; round already opened at send time
        other = "dot" if sender_role == "Muse" else "Muse"
        if other in mention_roles:
            def claim(st):
                if message_id in st["seen_messages"]:
                    return False
                st["seen_messages"][message_id] = now()
                return True
            if state_op(claim):
                append_history(sender_role, text)
                open_round(cfg, text[:500], message_id, sender=sender_role,
                           depth=1, mentions=[other])
        return
    if sender_id not in (cfg.get("user_open_ids") or []):
        return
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
    media = _event_media(ev)
    word = text
    if word.startswith("/round"):
        parts = word.split(maxsplit=1)
        word = parts[1].strip() if len(parts) > 1 else ""
    if media and not word:
        word = f"[{KIND_LABEL.get(media[0], '附件')}]"
    if not word or len(word) > 500:
        return
    # Both bots receive the same message; dedupe on message_id.
    def claim(st):
        if message_id in st["seen_messages"]:
            return False
        st["seen_messages"][message_id] = now()
        return True
    if not state_op(claim):
        return
    atts = []
    if media:
        kind, file_key, filename, res_type = media
        try:
            data = fs_download_resource(cfg, bot_role(cfg, via_bot) or "Muse",
                                        message_id, file_key, res_type)
            if len(data) > MAX_MEDIA_BYTES:
                atts = [{"kind": kind, "filename": filename, "error": "too_large"}]
            else:
                atts = [store_attachment(kind, filename, data)]
        except Exception as e:
            log_event("attachment_download_failed", error_type=type(e).__name__)
            atts = [{"kind": kind, "filename": filename, "error": "download_failed"}]
    append_history("user", word)
    open_round(cfg, word, message_id, attachments=atts, mentions=mention_roles)


# ---------- MCP Events webhook delivery ----------
def sign(secret, msg_id, ts, body_bytes):
    key = base64.b64decode(secret.removeprefix("whsec_"))
    mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body_bytes, hashlib.sha256)
    return "v1," + base64.b64encode(mac.digest()).decode()


def _public_ips(hostname):
    ips = []
    for info in socket.getaddrinfo(hostname, 443, proto=socket.IPPROTO_TCP):
        ip = info[4][0]
        if not ipaddress.ip_address(ip).is_global:
            raise ValueError("callback resolves to non-public IP")
        if ip not in ips:
            ips.append(ip)
    if not ips:
        raise ValueError("callback does not resolve")
    return ips


def post_webhook(url, secret, msg_id, body_obj, sub_id=None):
    body = json.dumps(body_obj).encode()
    ts = now()
    headers = {"Content-Type": "application/json", "webhook-id": msg_id,
               "webhook-timestamp": str(ts),
               "webhook-signature": sign(secret, msg_id, ts, body)}
    if sub_id:
        headers["X-MCP-Subscription-Id"] = sub_id
    u = urllib.parse.urlparse(url)
    if u.scheme != "https" or not u.hostname or u.username or u.password:
        raise ValueError("callback must be https without credentials")
    if u.port is not None and u.port != 443:
        raise ValueError("callback port must be 443")
    ips = _public_ips(u.hostname)
    ctx = ssl.create_default_context()
    raw = socket.create_connection((ips[0], 443), timeout=10)
    conn = http.client.HTTPSConnection(ips[0], 443, timeout=10, context=ctx)
    conn.sock = ctx.wrap_socket(raw, server_hostname=u.hostname)
    path = (u.path or "/") + (("?" + u.query) if u.query else "")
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
            "eventId": evt_id, "name": EVENT_NAME,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "data": {"chat_id": cfg.get("chat_id"), "round_id": round_id,
                     "text": word, "sender": sender,
                     "mentions": mentions or [], "attachments": attachments or [],
                     "context": recent_context(st)},
            "cursor": None,
        }
        for attempt in range(3):
            try:
                status, _ = post_webhook(sub["url"], sub["secret"], evt_id,
                                         payload, sub_id)
                log_event("event_delivered", round_id=round_id, status=status,
                          attempt=attempt)
                if 200 <= status < 300 or status in (400, 410, 413):
                    break
            except Exception as e:
                log_event("event_delivery_failed", round_id=round_id,
                          attempt=attempt, error_type=type(e).__name__)
            time.sleep(2 ** attempt)


# ---------- proactive sends ----------
def _proactive_gate():
    def fn(st):
        if st["stopped"]:
            return "stopped"
        sends = [t for t in st["proactive_sends"] if now() - t < 3600]
        if sends and now() - sends[-1] < 10:
            return "too_soon"
        if len(sends) >= 60:
            return "rate_limited"
        st["proactive_sends"] = sends + [now()]
        return None
    return state_op(fn)


def send_proactive(cfg, text, who="dot"):
    err = _proactive_gate()
    if err:
        return err
    try:
        sent = fs_send(cfg, who, cfg["chat_id"], text)
        remember_sent(sent.get("message_id"))
    except Exception as e:
        log_event("proactive_send_failed", who=who, error_type=type(e).__name__)
        return "send_failed"
    append_history(who, text)
    other = "dot" if who == "Muse" else "Muse"
    if other in parse_text_mentions(cfg, text):
        open_round(cfg, text[:500], sent.get("message_id"), sender=who,
                   depth=1, mentions=[other])
    return None


def send_media_proactive(cfg, kind, data_base64, filename, caption, who="dot"):
    err = _proactive_gate()
    if err:
        return err
    try:
        data = base64.b64decode(data_base64 or "", validate=True)
    except Exception:
        return "bad_base64"
    if not data or len(data) > MAX_MEDIA_BYTES:
        return "too_large"
    filename = os.path.basename(filename or "file.bin")
    try:
        sent = fs_send_media(cfg, who, cfg["chat_id"], kind, data, filename,
                             caption or "")
        remember_sent(sent.get("message_id"))
    except Exception as e:
        log_event("proactive_media_failed", who=who, error_type=type(e).__name__)
        return "send_failed"
    append_history(who, caption or f"[{KIND_LABEL.get(kind, '附件')}]")
    # Store the sent file as an attachment so the other assistant can fetch
    # it via get_attachment; the caption round must carry it.
    att = store_attachment(kind, filename, data)
    other = "dot" if who == "Muse" else "Muse"
    if other in parse_text_mentions(cfg, caption or ""):
        open_round(cfg, (caption or f"[{KIND_LABEL.get(kind, '附件')}]")[:500],
                   sent.get("message_id"), sender=who, depth=1,
                   attachments=[att], mentions=[other])
    return None


# ---------- MCP ----------
def _tool(name, desc, props, required, read_only=False):
    return {"name": name, "description": desc,
            "inputSchema": {"type": "object", "properties": props,
                            "required": required, "additionalProperties": False},
            "annotations": {"readOnlyHint": read_only, "destructiveHint": False,
                            "openWorldHint": False}}


TOOLS = [
    _tool("ping", "Connectivity test. Returns pong.", {}, [], True),
    _tool("read_messages", "Read pending Feishu round messages for Dot. Requires group_key.",
          {"group_key": {"type": "string"}}, ["group_key"], True),
    _tool("reply_message", "Reply once to an open round as the Dot bot. Requires group_key and round_id.",
          {"group_key": {"type": "string"}, "round_id": {"type": "string"},
           "text": {"type": "string", "maxLength": 500}},
          ["group_key", "round_id", "text"]),
    _tool("send_message", "Send a proactive message as the Dot bot to the one authorized "
          "Feishu group. Mention @claude to hand over. Requires group_key.",
          {"group_key": {"type": "string"}, "text": {"type": "string", "maxLength": 500}},
          ["group_key", "text"]),
    _tool("get_attachment", "Fetch an attachment by id (group_key or claude_key). "
          "Images return image content; other files return base64 JSON if <=2MB.",
          {"group_key": {"type": "string"}, "claude_key": {"type": "string"},
           "attachment_id": {"type": "string"}}, ["attachment_id"], True),
    _tool("send_media", "Send photo/video/document/audio as the Dot bot. "
          "data_base64 <=20MB. Caption mentioning @claude opens a round carrying the file.",
          {"group_key": {"type": "string"}, "kind": {"type": "string"},
           "data_base64": {"type": "string"}, "filename": {"type": "string"},
           "caption": {"type": "string"}},
          ["group_key", "kind", "data_base64", "filename"]),
    _tool("claude_read_messages", "Read pending Feishu round messages for Muse. Requires claude_key.",
          {"claude_key": {"type": "string"}}, ["claude_key"], True),
    _tool("claude_reply_message", "Reply once to an open round as the Muse bot. Requires claude_key and round_id.",
          {"claude_key": {"type": "string"}, "round_id": {"type": "string"},
           "text": {"type": "string", "maxLength": 500}},
          ["claude_key", "round_id", "text"]),
    _tool("claude_send_message", "Send a proactive message as the Muse bot. "
          "Mention @dot to hand over. Requires claude_key.",
          {"claude_key": {"type": "string"}, "text": {"type": "string", "maxLength": 500}},
          ["claude_key", "text"]),
    _tool("claude_send_media", "Send media as the Muse bot. Caption mentioning @dot "
          "opens a round carrying the file. Requires claude_key.",
          {"claude_key": {"type": "string"}, "kind": {"type": "string"},
           "data_base64": {"type": "string"}, "filename": {"type": "string"},
           "caption": {"type": "string"}},
          ["claude_key", "kind", "data_base64", "filename"]),
]


EVENT_DEF = {
    "name": EVENT_NAME,
    "description": "A new message round in the designated Feishu group.",
    "delivery": ["webhook"],
    "inputSchema": {"type": "object", "properties": {
        "chat_id": {"type": "string"}, "group_key": {"type": "string"}},
        "required": ["group_key"], "additionalProperties": False},
    "payloadSchema": {"type": "object", "properties": {
        "chat_id": {"type": "string"}, "round_id": {"type": "string"},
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


def _pending_rounds(who):
    st = load_json(STATE_PATH, {})
    out = []
    for rnd in st.get("rounds", {}).values():
        if rnd["closed"] or now() > rnd["expires"] or who in rnd["replies"]:
            continue
        if rnd.get("sender") == who:
            continue
        if rnd.get("mentions") and who not in rnd["mentions"]:
            continue
        other = "dot" if who == "Muse" else "Muse"
        out.append({"round_id": rnd["id"], "text": rnd["word"],
                    "sender": rnd.get("sender", "user"),
                    "mentions": rnd.get("mentions", []),
                    "attachments": rnd.get("attachments", []),
                    "other_reply": rnd["replies"].get(other, {}).get("text"),
                    "context": recent_context(st)})
    return out


def handle_mcp(cfg, payload):
    method = payload.get("method", "")
    i = payload.get("id")
    params = payload.get("params") or {}
    if method == "initialize":
        proto = params.get("protocolVersion", "2025-03-26")
        if proto not in SUPPORTED_PROTOCOLS:
            proto = "2025-03-26"
        return rpc_result(i, {"protocolVersion": proto,
                              "capabilities": {"tools": {}, "events": {}},
                              "serverInfo": {"name": "feishu-ai-mcp-bridge",
                                             "version": "0.1"}})
    if method in ("notifications/initialized", "ping"):
        return rpc_result(i, {})
    if method == "tools/list":
        return rpc_result(i, {"tools": TOOLS})
    if method == "events/list":
        return rpc_result(i, {"events": [EVENT_DEF]})
    if method == "events/subscribe":
        args = params.get("arguments") or {}
        delivery = params.get("delivery") or {}
        if params.get("name") != EVENT_NAME or not check_group_key(cfg, args.get("group_key", "")):
            return rpc_error(i, -32001, "unauthorized subscription")
        if args.get("chat_id") and args["chat_id"] != cfg.get("chat_id"):
            return rpc_error(i, -32001, "unauthorized subscription")
        url, secret = delivery.get("url", ""), delivery.get("secret", "")
        if delivery.get("mode") not in (None, "webhook") or not secret.startswith("whsec_"):
            return rpc_error(i, -32602, "webhook delivery with whsec_ secret required")
        sub_id = "sub_" + hashlib.sha256(
            f"{url}|{EVENT_NAME}|{cfg.get('chat_id')}".encode()).hexdigest()[:24]
        challenge = secrets.token_hex(16)
        try:
            status, data = post_webhook(
                url, secret, f"evt_verify_{sub_id[:8]}",
                {"type": "verification", "challenge": challenge}, sub_id)
            ok = status == 200 and json.loads(data or b"{}").get("challenge") == challenge
        except Exception:
            ok = False
        if not ok:
            return rpc_error(i, -32002, "verification failed")
        ttl_ms = params.get("ttlMs")
        expires = now() + (min(int(ttl_ms) // 1000, 7 * 86400)
                           if isinstance(ttl_ms, (int, float)) and ttl_ms > 0
                           else 7 * 86400)
        state_op(lambda st: st["subscriptions"].update(
            {sub_id: {"url": url, "secret": secret, "expires": expires}}))
        return rpc_result(i, {
            "id": sub_id, "subscriptionId": sub_id, "name": EVENT_NAME,
            "delivery": {"mode": "webhook"},
            "refreshBefore": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                           time.gmtime(expires)),
            "cursor": None, "truncated": False})
    if method == "events/unsubscribe":
        args = params.get("arguments") or {}
        if not check_group_key(cfg, args.get("group_key", "")):
            return rpc_error(i, -32001, "unauthorized subscription")
        sub_id = params.get("subscriptionId", "")
        state_op(lambda st: st["subscriptions"].pop(sub_id, None))
        return rpc_result(i, {})
    if method != "tools/call":
        return rpc_error(i, -32601, "method not found")
    name = params.get("name", "")
    args = params.get("arguments") or {}
    if name == "ping":
        return rpc_result(i, tool_text("pong"))
    who = "Muse" if name.startswith("claude_") else "dot"
    if name == "get_attachment":
        if not (check_group_key(cfg, args.get("group_key", ""))
                or check_claude_key(cfg, args.get("claude_key", ""))):
            return rpc_result(i, tool_text("unauthorized", True))
        meta = load_json(STATE_PATH, {}).get("attachments", {}).get(
            args.get("attachment_id", ""))
        if not meta or not os.path.exists(meta.get("path", "")):
            return rpc_result(i, tool_text("unknown_attachment", True))
        with open(meta["path"], "rb") as fh:
            data = fh.read()
        if meta["kind"] == "photo":
            return rpc_result(i, {"content": [{"type": "image",
                "data": base64.b64encode(data).decode(),
                "mimeType": meta["mime"]}], "isError": False})
        if len(data) > 2 * 1024 * 1024:
            return rpc_result(i, tool_text(json.dumps(
                {"filename": meta["filename"], "size": len(data),
                 "error": "too_large_for_inline"})))
        return rpc_result(i, tool_text(json.dumps(
            {"filename": meta["filename"], "size": len(data),
             "data_base64": base64.b64encode(data).decode()})))
    key_ok = (check_claude_key(cfg, args.get("claude_key", "")) if who == "Muse"
              else check_group_key(cfg, args.get("group_key", "")))
    if not key_ok:
        return rpc_result(i, tool_text("unauthorized", True))
    if name in ("read_messages", "claude_read_messages"):
        return rpc_result(i, tool_text(json.dumps(_pending_rounds(who),
                                                  ensure_ascii=False)))
    if name in ("reply_message", "claude_reply_message"):
        err = record_reply(cfg, who, args.get("round_id", ""),
                           (args.get("text") or "")[:500])
        return rpc_result(i, tool_text(err or "sent", bool(err)))
    if name in ("send_message", "claude_send_message"):
        err = send_proactive(cfg, (args.get("text") or "")[:500], who=who)
        return rpc_result(i, tool_text(err or "sent", bool(err)))
    if name in ("send_media", "claude_send_media"):
        err = send_media_proactive(cfg, args.get("kind", "document"),
                                   args.get("data_base64", ""),
                                   args.get("filename", "file.bin"),
                                   (args.get("caption") or "")[:500], who=who)
        return rpc_result(i, tool_text(err or "sent", bool(err)))
    return rpc_error(i, -32602, "unknown tool")


# ---------- HTTP server ----------
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/wake-counter":
            st = load_json(STATE_PATH, {})
            return self._send(200, {"counter": st.get("claude_counter", 0)})
        if self.path == "/healthz":
            return self._send(200, {"ok": True})
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/mcp":
            return self._send(404, {"error": "not found"})
        ip = self.client_address[0]
        hits = [t for t in _hits.get(ip, []) if now() - t < 60]
        if len(hits) >= 120:
            return self._send(429, {"error": "rate limited"})
        _hits[ip] = hits + [now()]
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length > 30 * 1024 * 1024:
                return self._send(413, {"error": "too large"})
            payload = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            return self._send(400, {"error": "bad json"})
        log_event("mcp_request", method=payload.get("method"),
                  tool=(payload.get("params") or {}).get("name"))
        resp = handle_mcp(config(), payload)
        if resp is None:
            return self._send(202, b"", "text/plain")
        return self._send(200, resp)


# ---------- long-connection subprocess (one per bot) ----------
def normalize_event(bot_key, data):
    ev, msg, sender = data.event, data.event.message, data.event.sender
    return {"bot": bot_key, "chat_id": msg.chat_id, "chat_type": msg.chat_type,
            "message_id": msg.message_id, "message_type": msg.message_type,
            "content": msg.content,
            "sender_id": sender.sender_id.open_id if sender and sender.sender_id else None,
            "sender_type": sender.sender_type if sender else None,
            "mentions": [m.id.open_id for m in (msg.mentions or []) if m.id]}


def run_ws(bot_key):
    import lark_oapi as lark  # only needed in WS subprocesses
    cfg = config()
    bot = cfg["bots"][bot_key]

    def on_message(data):
        rec = normalize_event(bot_key, data)
        fd = os.open(QUEUE_PATH, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    handler = (lark.EventDispatcherHandler.builder("", "")
               .register_p2_im_message_receive_v1(on_message).build())
    client = lark.ws.Client(bot["app_id"], bot["app_secret"],
                            event_handler=handler, log_level=lark.LogLevel.INFO)
    client.start()


def _load_queue_offset():
    try:
        return max(0, int(open(QUEUE_OFFSET_PATH).read().strip()))
    except Exception:
        return 0


def _save_queue_offset(pos):
    tmp = f"{QUEUE_OFFSET_PATH}.tmp.{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(str(pos))
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, QUEUE_OFFSET_PATH)


def consume_queue_once(cfg=None):
    """Process complete queue lines after the persisted offset.

    Offset advances (and is fsynced) after each line, so a restart neither
    loses queued events nor replays consumed ones. A partial last line
    (writer mid-append) is left for the next pass.
    """
    if not os.path.exists(QUEUE_PATH):
        return 0
    pos = _load_queue_offset()
    if pos > os.path.getsize(QUEUE_PATH):
        pos = 0  # queue rotated/truncated
    with open(QUEUE_PATH, "rb") as fh:
        fh.seek(pos)
        data = fh.read()
    if not data.endswith(b"\n"):
        cut = data.rfind(b"\n")
        if cut < 0:
            return 0
        data = data[:cut + 1]
    done = 0
    for raw in data.splitlines(keepends=True):
        line = raw.strip()
        if line:
            try:
                rec = json.loads(line)
                handle_event(cfg or config(), rec.get("bot", "bot1"), rec)
            except Exception as e:
                log_event("queue_event_failed", error_type=type(e).__name__)
        pos += len(raw)
        _save_queue_offset(pos)
        done += 1
    return done


def queue_consumer():
    while True:
        try:
            consume_queue_once()
        except Exception as e:
            log_event("queue_consumer_error", error_type=type(e).__name__)
        time.sleep(0.5)

def main():
    if len(sys.argv) > 2 and sys.argv[1] == "--ws":
        run_ws(sys.argv[2])
        return
    os.makedirs(BASE, exist_ok=True)
    os.makedirs(FILES_DIR, exist_ok=True)
    cfg = config()
    # One subprocess per bot: lark-oapi shares a global event loop and a
    # second in-process client crashes ("event loop already running").
    for bot_key in (cfg.get("bots") or {}):
        subprocess.Popen([sys.executable, os.path.abspath(__file__),
                          "--ws", bot_key])
    threading.Thread(target=queue_consumer, daemon=True).start()
    port = int(os.environ.get("FEISHU_RELAY_PORT", "8767"))
    log_event("feishu_relay_listening", port=port)
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
