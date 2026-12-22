#!/usr/bin/env python3
"""User service for rental-watch; one lock, scheduler and durable outbox."""
from __future__ import annotations

import argparse
import fcntl
import re
import json
import logging

import os
from pathlib import Path
import time
from datetime import UTC, datetime, timedelta

import httpx

from . import telemetry
from .control import validate_profile
from .core import DEFAULT_DB_PATH, RentalStore
from .render import _units
from .worker import tick, provider_batches
from .telemetry import emit, event, exception_fields, report_failure, prune_private_diagnostics


def _rich_body(message):
    def flatten(nodes):
        for node in nodes:
            if isinstance(node, list):
                yield from flatten(node)
            else:
                yield node

    blocks = []
    for block in message["blocks"]:
        parts = []
        for node in flatten([block["text"]]):
            if isinstance(node, str):
                if parts and isinstance(parts[-1], str):
                    parts[-1] += node
                elif node:
                    parts.append(node)
            elif node["type"] == "url":
                parts.append(("url", "".join(flatten([node["text"]])), node["url"]))
            elif node["type"] == "button":
                action = node["button"]
                parts.append(("button", "".join(flatten([action["text"]])), action["callback_data"], action["style"]))
            else:
                parts.append(None)
        blocks.append((block["type"], parts))
    return blocks


def send(text, current, *, token, target, single_page=False, buttons=None, entities=None, rich_message=None):
    """Send once, except for a plain fallback after a definite rich rejection."""
    started = time.monotonic()
    result = dict(send_stage="preflight", reason_code="invalid_payload", confirmed=False, not_sent=True)
    # HTTP libraries log request URLs containing the credential, even at INFO.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.CRITICAL)
        logging.getLogger(name).disabled = True
    try:
        if not current():
            result["reason_code"] = "inactive_delivery"
            return result
        if not isinstance(text, str) or not text.strip() or _units(text) > 3500:
            return result
        if not isinstance(token, str) or not re.fullmatch(r"[1-9][0-9]{4,19}:[A-Za-z0-9_-]{30,}", token):
            result["reason_code"] = "invalid_token"
            return result
        chat, thread = target.get("chatId"), target.get("threadId")
        if (type(chat) not in {str, int} or not re.fullmatch(r"-?[1-9][0-9]{0,19}", str(chat))
                or type(thread) not in {str, int} or not re.fullmatch(r"[1-9][0-9]{0,19}", str(thread))):
            result["reason_code"] = "invalid_target"
            return result
        target_ids = dict(chat_id=int(chat), message_thread_id=int(thread))
        payload = dict(**target_ids, text=text,
                       link_preview_options={"is_disabled": True})
        if buttons:
            payload["reply_markup"] = {"inline_keyboard": buttons}
        if entities:
            payload["entities"] = entities
        requests = [("sendMessage", payload)]
        if rich_message:
            requests.insert(0, ("sendRichMessage", target_ids | {"rich_message":rich_message}))
        with httpx.Client(timeout=30, follow_redirects=False, trust_env=False) as client:
            for method, request in requests:
                if not current():
                    result.update(reason_code="inactive_delivery", not_sent=True)
                    return result
                result.update(send_stage="http", reason_code="http_failed", not_sent=False)
                try:
                    response = client.post(f"https://api.telegram.org/bot{token}/{method}", json=request)
                except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                    result.update(connection_failed=True, **exception_fields(exc, stage="http"))
                    return result
                result.update(http_status=response.status_code, send_stage="provider_ack", reason_code="invalid_response")
                if len(response.content) > 65536:
                    return result
                data = response.json()
                if not isinstance(data, dict):
                    return result
                if method == "sendRichMessage" and data.get("ok") is False:
                    code = data.get("error_code")
                    if type(code) is not int or not 400 <= code <= 599 or code != response.status_code or data.get("result") is not None:
                        return result
                    if code == 400:
                        continue
                break
        if type(data.get("error_code")) is int and 100 <= data["error_code"] <= 599:
            result["provider_error_code"] = data["error_code"]
        if data.get("ok") is False:
            # An explicit API rejection did not send; settle without automatic retries.
            result.update(not_sent=True, reason_code="telegram_rejected")
            return result
        message = data.get("result")
        if response.status_code != 200 or data.get("ok") is not True or not isinstance(message, dict):
            return result
        recipient = message.get("chat")
        if (type(message.get("message_id")) is not int or not 0 < message["message_id"] < 10**20
                or not isinstance(recipient, dict) or type(recipient.get("id")) is not int
                or recipient["id"] != int(chat) or type(message.get("message_thread_id")) is not int
                or message["message_thread_id"] != int(thread)):
            result["reason_code"] = "receipt_mismatch"
            return result
        if method == "sendRichMessage":
            matches = (isinstance(message.get("rich_message"), dict)
                       and _rich_body(message["rich_message"]) == _rich_body(rich_message)
                       and not message.get("reply_markup"))
        else:
            matches = (message.get("text") == text
                       and (not buttons or message.get("reply_markup") == payload["reply_markup"])
                       and (not entities or all(entry in (message.get("entities") or []) for entry in entities)))
        if not matches:
            result["reason_code"] = "receipt_mismatch"
            return result
        result.update(confirmed=True, reason_code="ok", message_id=str(message["message_id"]))
        if method == "sendRichMessage":
            result["inline_hide"] = True
        return result
    except Exception as exc:
        result.update(exception_fields(exc, stage=result["send_stage"]))
        return result
    finally:
        if not result["confirmed"]:
            result.setdefault("stage", result["send_stage"])
            result.setdefault("error_type", "unknown")
        result["duration_ms"] = round((time.monotonic() - started) * 1000)


def write_snapshot(path, data):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False) + "\n")
    temporary.chmod(0o600)
    temporary.replace(path)


def run(*, state, db, target, once=False, heartbeat=None, host=None, profile=None, diagnostics=None):
    telemetry.PRIVATE_DIAGNOSTIC_DIR = (diagnostics or state / "diagnostics").absolute()
    os.umask(0o077)
    state.mkdir(parents=True, exist_ok=True)
    lock = (state / "worker.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    store = RentalStore(db)
    store.migrate()
    if profile is not None:
        config = validate_profile(json.loads(profile.read_text()))
        try:
            _, active = store.active_profile("temporary")
        except ValueError as exc:
            if str(exc) != "unknown_profile":
                raise
            active = None
        if active != config:
            store.save_profile("temporary", config)
    token = os.environ.get("RENTAL_WATCH_TELEGRAM_BOT_TOKEN")
    delivery_enabled = os.environ.get("RENTAL_WATCH_DELIVERY_ENABLED") == "true"
    sender = (lambda text, current, **kwargs: send(text, current, token=token, target=target, **kwargs)) if delivery_enabled else None
    current = {}
    logger, providers = telemetry.start(current, host=host) if host else (None, ())
    previous_state = None
    retention_day = None
    try:
        while True:
            started = time.monotonic()
            now = datetime.now(UTC)
            prune_private_diagnostics()
            if retention_day != now.date():
                store.prune_before((now - timedelta(days=30)).isoformat(), now=now.isoformat())
                retention_day = now.date()
            snapshot = tick(store, now=now, sender=sender, delivery_enabled=delivery_enabled, batches=provider_batches,
                            mastercard_db=os.environ.get("RENTAL_WATCH_MASTERCARD_DB"))
            snapshot["delivery_enabled"] = delivery_enabled
            snapshot["independent_monitor_configured"] = heartbeat is not None
            if heartbeat is not None:
                snapshot["heartbeat_sent"] = heartbeat(failure=snapshot["level"] == "fail")
            current.clear()
            current.update(snapshot)
            write_snapshot(state / "health.json", snapshot)
            # Freshness and increasing queue age are measured every tick, not state transitions.
            meaningful_state = {k: v for k, v in snapshot.items()
                                if k not in {"generated_at_utc", "oldest_delivery_age_seconds"}}
            if meaningful_state != previous_state:
                emit(logger, snapshot, None, time.monotonic() - started)
                print(json.dumps({"event": "rental.tick", "level": snapshot["level"],
                                  "profiles": {k: v["state"] for k, v in snapshot["profiles"].items()}}, ensure_ascii=False), flush=True)
                previous_state = meaningful_state
            if once:
                break
            time.sleep(30)
    except Exception as exc:
        # Do not renew health after a failed tick; systemd and heartbeat detect the stop.
        fields = exception_fields(exc, stage="tick")
        report_failure(fields)
        event("rental.tick.failed", **fields)
        print(json.dumps({"event": "rental.tick.failed", **fields}), flush=True)
        raise SystemExit(1) from None
    finally:
        for provider in providers:
            try:
                provider.force_flush(timeout_millis=500)
                provider.shutdown()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--state", type=Path, default=DEFAULT_DB_PATH.parent)
    args = parser.parse_args()
    target = {"chatId": os.getenv("RENTAL_WATCH_CHAT_ID"), "threadId": os.getenv("RENTAL_WATCH_THREAD_ID")}
    if os.getenv("RENTAL_WATCH_DELIVERY_ENABLED") == "true" and (
            not all(target.values()) or not os.getenv("RENTAL_WATCH_TELEGRAM_BOT_TOKEN")):
        parser.error("Telegram delivery requires a token, chat ID and thread ID")
    run(state=args.state, db=args.state / DEFAULT_DB_PATH.name, target=target, once=args.once, profile=args.profile)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        fields = exception_fields(exc, stage="startup")
        print(json.dumps({"event": "rental.startup.failed", **fields}), flush=True)
        raise SystemExit(1) from None
