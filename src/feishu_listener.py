#!/usr/bin/env python3
"""Feishu long-connection listener (联调版): log im.message.receive_v1 events."""
import json
import os
import threading
import time

import lark_oapi as lark

BASE = os.environ.get("FEISHU_BASE", "/opt/tg-relay")
CFG = json.load(open(os.path.join(BASE, "feishu-config.json")))
LOG = os.path.join(BASE, "feishu-events.jsonl")
lock = threading.Lock()


def log_event(bot, data):
    ev = data.event
    msg = ev.message
    sender = ev.sender
    rec = {
        "ts": int(time.time()), "bot": bot,
        "chat_id": msg.chat_id, "chat_type": msg.chat_type,
        "message_id": msg.message_id, "message_type": msg.message_type,
        "content": msg.content,
        "sender_id": sender.sender_id.open_id if sender and sender.sender_id else None,
        "sender_type": sender.sender_type if sender else None,
        "mentions": [m.id.open_id for m in (msg.mentions or []) if m.id],
    }
    with lock:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(json.dumps(rec, ensure_ascii=False), flush=True)


def run_bot(name, cfg):
    handler = (lark.EventDispatcherHandler.builder("", "")
               .register_p2_im_message_receive_v1(lambda d: log_event(name, d))
               .build())
    client = lark.ws.Client(cfg["app_id"], cfg["app_secret"],
                            event_handler=handler, log_level=lark.LogLevel.INFO)
    client.start()


import sys
name = sys.argv[1] if len(sys.argv) > 1 else "bot1"
run_bot(name, CFG["bots"][name])
