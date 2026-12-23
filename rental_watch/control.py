"""Validated commands for the existing SQLite worker queue (no Telegram receiver)."""
from __future__ import annotations

import json
from calendar import monthrange
import hashlib
import re
from datetime import date, datetime, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

from . import airbnb
from .core import RentalStore, _json, _utc, utc_now, _price_drop_threshold


SOURCE_ADAPTERS = {"airbnb": airbnb}


def connected_sources(config: Mapping[str, Any]) -> list[str]:
    return [source for source in SOURCE_ADAPTERS if source in config.get("sources", [])]


def validate_profile(config: Mapping[str, Any]) -> dict[str, Any]:
    """Reject the whole edit before enqueue; never infer stay dates."""
    result = dict(config)
    allowed = {
        "budget_usd", "checkin", "checkout", "guests", "sources", "paused",
        "districts", "bedrooms", "min_area_m2", "furnished", "pets", "parking",
        "guarantees", "include_incomplete", "schedule", "timezone", "property_type",
        "mode", "budget_currency", "include_gc", "notifications_enabled", "show_airbnb_comparison",
        "budget_amount", "price_drop_threshold_usd",
        "required_sources", "metadata_interval_hours",
        "housing_type", "months_ahead", "rolling_start_date", "room_type", "price_max",
    }
    if set(result) - allowed:
        raise ValueError("unsupported_profile_field")
    for field in ("checkin", "checkout", "guests", "months_ahead", "rolling_start_date", "districts", "guarantees", "bedrooms", "min_area_m2", "furnished", "pets", "parking", "housing_type", "include_incomplete"):
        if result.get(field, ...) is None:
            result.pop(field)
    if result.get("housing_type") not in {None, "apartment", "house", "studio"}:
        raise ValueError("invalid_housing_type")
    try:
        budget = result.get("budget_amount", result.get("budget_usd"))
        amount = Decimal(budget)
    except (KeyError, TypeError, InvalidOperation, ValueError):
        raise ValueError("invalid_budget") from None
    if not isinstance(budget, str) or len(budget) > 64 or not amount.is_finite() or not 0 < amount <= 100000000:
        raise ValueError("invalid_budget")
    _price_drop_threshold(result.get("price_drop_threshold_usd", "10"))
    if result.get("mode", "monthly") not in {"monthly", "temporary"}:
        raise ValueError("invalid_mode")
    if re.fullmatch(r"[A-Z]{3}", result.get("budget_currency", "USD")) is None:
        raise ValueError("invalid_currency")
    if "budget_amount" not in result and result.get("budget_currency", "USD") != "USD":
        raise ValueError("budget_amount_required_for_non_usd")
    if result.get("include_gc", True) is not True:
        raise ValueError("mandatory_expenses_must_be_included")
    for name in ("paused", "furnished", "pets", "parking", "include_incomplete", "notifications_enabled", "show_airbnb_comparison"):
        if name in result and type(result[name]) is not bool:
            raise ValueError("invalid_boolean")
    for name in ("guests", "bedrooms", "min_area_m2"):
        if name in result and (type(result[name]) is not int or result[name] < (1 if name == "guests" else 0) or result[name] > 10000):
            raise ValueError("invalid_number")
    if "months_ahead" in result:
        if type(result["months_ahead"]) is not int or not 1 <= result["months_ahead"] <= 6:
            raise ValueError("invalid_months_ahead")
        if result.get("mode") != "temporary":
            raise ValueError("stay_fields_require_temporary_profile")
        if "checkin" in result or "checkout" in result:
            raise ValueError("conflicting_stay_modes")
        result.setdefault("guests", 2)
    interval = result.get("metadata_interval_hours", 2)
    if type(interval) is not int or interval not in (1, 2, 3):
        raise ValueError("invalid_metadata_interval_hours")
    if "rolling_start_date" in result:
        if "months_ahead" not in result:
            raise ValueError("rolling_start_date_requires_months_ahead")
        try:
            if date.fromisoformat(result["rolling_start_date"]).isoformat() != result["rolling_start_date"]:
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("invalid_rolling_start_date") from None
    checkin, checkout = result.get("checkin"), result.get("checkout")
    if result.get("mode") == "monthly" and any(field in result for field in ("checkin", "checkout", "guests")):
        raise ValueError("stay_fields_require_temporary_profile")
    if (checkin is None) != (checkout is None):
        raise ValueError("invalid_stay_dates")
    if checkin is not None:
        try:
            if date.fromisoformat(checkin).isoformat() != checkin or date.fromisoformat(checkout).isoformat() != checkout or checkout <= checkin:
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("invalid_stay_dates") from None
        if "guests" not in result:
            raise ValueError("missing_guests")
    for name in ("sources", "required_sources", "districts", "guarantees", "schedule"):
        if name in result:
            values = result[name]
            if not isinstance(values, list) or len(values) > 32 or any(not isinstance(x, str) or not x or len(x) > 80 or any(ord(c) < 32 for c in x) for x in values):
                raise ValueError("invalid_list")
            if len(values) != len(set(values)):
                raise ValueError("duplicate_value")
    if not result.get("sources"):
        raise ValueError("missing_sources")
    if any(re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", source) is None for source in result["sources"]):
        raise ValueError("invalid_source_id")
    if any(re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", x) is None for x in result.get("schedule", [])):
        raise ValueError("invalid_schedule")
    if result.get("timezone", "America/Montevideo") != "America/Montevideo":
        raise ValueError("unsupported_timezone")
    if result.get("property_type", "entire_home_apt") not in ("entire_home_apt", "room", "any"):
        raise ValueError("unsupported_property_type")
    if result.get("room_type", "Entire home/apt") not in (None, "Entire home/apt", "Private room"):
        raise ValueError("invalid_room_type")
    if result.get("price_max") is not None and (type(result["price_max"]) is not int or result["price_max"] < 0):
        raise ValueError("invalid_price_max")
    return result


def search_stays(config: Mapping[str, Any], now: datetime) -> list[dict[str, Any]]:
    """Rolling dates belong to jobs; legacy fixed profiles keep their own dates."""
    if "months_ahead" not in config:
        return [{k: config[k] for k in ("checkin", "checkout", "guests") if k in config}]
    config = validate_profile(config)
    local = now.astimezone(ZoneInfo("America/Montevideo"))
    month = local.year * 12 + local.month - 1
    day = 1
    if "rolling_start_date" in config:
        anchor = date.fromisoformat(config["rolling_start_date"])
        day = anchor.day
        month = max(month, anchor.year * 12 + anchor.month - 1)
        year, number = divmod(month, 12)
        if date(year, number + 1, min(day, monthrange(year, number + 1)[1])) < local.date():
            month += 1
    else:
        month += 1
    starts = [date((month + offset) // 12, (month + offset) % 12 + 1,
                   min(day, monthrange((month + offset) // 12, (month + offset) % 12 + 1)[1]))
              for offset in range(config["months_ahead"] + 1)]
    return [{"checkin": start.isoformat(), "checkout": end.isoformat(), "guests": config["guests"]}
            for start, end in zip(starts, starts[1:])]


def search_job_key(prefix: str, stay: Mapping[str, Any]) -> str:
    return prefix + (":" + _json([stay["checkin"], stay["checkout"], stay["guests"]])
                     if stay.get("checkin") else "")


def execute_command(
    store: RentalStore, *, user_id: str, owner_ids: frozenset[str],
    target_chat: str, expected_chat: str, thread_id: str, expected_thread: str,
    profile_id: str, action: str, expected_version: int | None = None,
    patch: Mapping[str, Any] | None = None, now: str | None = None,
    intent_key: str | None = None,
) -> dict[str, Any]:
    """One atomic owner command; host replies, jobs retain audit/search work."""
    if not isinstance(user_id, str) or re.fullmatch(r"[1-9]\d{0,19}", user_id) is None or user_id not in owner_ids:
        raise PermissionError("unauthorized_sender")
    if not expected_chat or target_chat != expected_chat or not expected_thread or thread_id != expected_thread:
        raise PermissionError("wrong_target")
    if profile_id not in {"monthly", "temporary"} or action not in {"status", "set", "pause", "resume", "check"}:
        raise ValueError("invalid_command")
    if action != "status" and (type(expected_version) is not int or expected_version < 1):
        raise ValueError("version_required")
    if action == "set":
        if not isinstance(patch, dict) or not patch or {"mode", "required_sources", "notifications_enabled", "paused"} & patch.keys():
            raise ValueError("invalid_patch")
    elif patch is not None:
        raise ValueError("unexpected_patch")
    stamp = _utc(now or utc_now())
    if intent_key is not None:
        # UI intents expire before terminal jobs can be pruned by retention.
        if action != "check" or not isinstance(intent_key, str) or re.fullmatch(r"[a-z0-9]{6,8}\.[A-Za-z0-9_-]{8}:[1-9]\d{0,19}", intent_key) is None:
            raise ValueError("invalid_panel_intent")
        issued = int(intent_key.split(".", 1)[0], 36)
        age = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() - issued
        if not 0 <= age < 86400:
            raise ValueError("expired_panel_intent")
    from .worker import latest_profile_search

    checked_at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    with store.transaction() as conn:
        row = conn.execute("SELECT active_version,config_json FROM profiles JOIN profile_versions ON profiles.profile_id=profile_versions.profile_id AND profiles.active_version=profile_versions.version WHERE profiles.profile_id=?", (profile_id,)).fetchone()
        if row is None:
            raise ValueError("missing_profile")
        version, config = row[0], json.loads(row[1])
        previous_search = latest_profile_search(conn, name=profile_id, version=version, config=config, now=checked_at) if action == "check" else None
        payload = {"profile_id": profile_id, "expected_version": expected_version,
                   "action": action, "patch": patch, "actor_id": user_id}
        if intent_key is not None:
            if version != expected_version:
                raise ValueError("stale_profile_version")
            payload.update(panel_intent=intent_key, chat_id=target_chat, thread_id=thread_id)
        # One panel consumes Check across profile/version changes, while keeping the version guard above.
        identity = {k: payload[k] for k in ("panel_intent", "chat_id", "thread_id", "actor_id")} if intent_key is not None else payload
        key = "control:" + (uuid4().hex if action == "check" and intent_key is None else hashlib.sha256(_json(identity).encode()).hexdigest())
        previous = conn.execute("SELECT last_error FROM jobs WHERE job_key=?", (key,)).fetchone() if action != "status" else None
        outcome = "view"
        if previous:
            outcome = "already_applied"
        elif action != "status":
            if version != expected_version:
                raise ValueError("stale_profile_version")
            if action == "check":
                outcome = "paused" if config.get("paused") else "enqueued"
                if outcome == "enqueued":
                    stays = search_stays(config, datetime.fromisoformat(stamp.replace("Z", "+00:00")))
                    pending = {_json(json.loads(row["payload_json"]).get("stay", stays[0] if "months_ahead" not in config else None)): row["job_key"]
                               for row in conn.execute("SELECT job_key,payload_json FROM jobs WHERE kind='search' AND state IN ('pending','leased') AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=? ORDER BY job_id DESC", (profile_id, version))}
                    # Freeze group membership without changing reused jobs or their leases.
                    payload["search_job_keys"] = []
                    for stay in stays:
                        job_key = pending.get(_json(stay))
                        if job_key is None:
                            job_key = search_job_key("search:" + key, stay)
                            conn.execute("INSERT INTO jobs(job_key,kind,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) VALUES(?,'search',?,'pending',?,?,?)", (job_key, _json({"profile_id": profile_id, "profile_version": version, "stay": stay}), stamp, stamp, stamp))
                        payload["search_job_keys"].append(job_key)
            else:
                updated = validate_profile(config | patch) if action == "set" else config | {"paused": action == "pause"}
                outcome = "unchanged"
                if updated != config:
                    config = updated
                    version += 1
                    conn.execute("INSERT INTO profile_versions(profile_id,version,config_json,created_at_utc) VALUES(?,?,?,?)", (profile_id, version, _json(config), stamp))
                    conn.execute("UPDATE profiles SET active_version=?,updated_at_utc=? WHERE profile_id=?", (version, stamp, profile_id))
                    # Unsent incident transitions survive filter edits; leased sends stay fail-closed.
                    incidents = conn.execute("SELECT * FROM delivery_outbox WHERE profile_id=? AND state='pending' AND json_extract(payload_json,'$.kind')='incident'", (profile_id,)).fetchall()
                    for incident in incidents:
                        notice = json.loads(incident["payload_json"])
                        if notice.get("source") not in connected_sources(config):
                            continue
                        notice["profile_version"] = version
                        notice_key = hashlib.sha256(f"{incident['message_key']}:{version}".encode()).hexdigest()
                        conn.execute("INSERT OR IGNORE INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) VALUES(?,?,?,?,'pending',?,?,?)", (notice_key, profile_id, version, _json(notice), incident["run_after_utc"], incident["created_at_utc"], stamp))
                        conn.execute("UPDATE delivery_outbox SET state='cancelled',updated_at_utc=? WHERE message_key=?", (stamp, incident["message_key"]))
                    conn.execute("UPDATE jobs SET state='failed',last_error='stale_profile_version',updated_at_utc=? WHERE kind='search' AND state='pending' AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')!=?", (stamp, profile_id, version))
                    outcome = "applied"
            conn.execute("INSERT INTO jobs(job_key,kind,payload_json,state,run_after_utc,created_at_utc,updated_at_utc,last_error) VALUES(?,'control',?,'complete',?,?,?,?)", (key, _json(payload), stamp, stamp, stamp, outcome))
        queued = conn.execute("SELECT COUNT(*) FROM jobs WHERE kind='search' AND state IN ('pending','leased') AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=?", (profile_id, version)).fetchone()[0]
        latest = previous_search if action == "check" else latest_profile_search(
            conn, name=profile_id, version=version, config=config, now=checked_at)
        return {"profile_id": profile_id, "version": version, "config": config, "outcome": outcome,
                "status": {"queued_searches": queued, "connected_sources": connected_sources(config),
                           "latest_run": latest}}


def notify_source(store: RentalStore, *, profile_id: str, profile_version: int,
                  source: str, healthy: bool, reason: str, now: str | None = None,
                  cooldown_seconds: int = 86400, delivery_enabled: bool = True) -> str | None:
    """Persist transition and its existing outbox message together; one reminder."""
    from .core import _reason

    _reason(source)
    _reason(reason)
    if not delivery_enabled:
        return None
    stamp = _utc(now or utc_now())
    with store.transaction() as conn:
        active = conn.execute("SELECT active_version FROM profiles WHERE profile_id=?", (profile_id,)).fetchone()
        if active is None or active[0] != profile_version:
            return None
        previous = conn.execute("SELECT * FROM source_incidents WHERE profile_id=? AND source=?", (profile_id, source)).fetchone()
        generation = previous["generation"] if previous else 0
        reminders = previous["reminders"] if previous else 0
        success = stamp if healthy else previous["last_success_at_utc"] if previous else None
        notified = previous["notified_at_utc"] if previous else None
        event = None
        if not healthy and (previous is None or not previous["degraded"]):
            generation += 1
            reminders = 0
            event = "degraded"
        elif healthy and previous is not None and previous["degraded"]:
            event = "recovered"
        elif not healthy and reminders == 0 and notified is not None:
            due = datetime.fromisoformat(notified.replace("Z", "+00:00")) + timedelta(seconds=cooldown_seconds)
            if datetime.fromisoformat(stamp.replace("Z", "+00:00")) >= due:
                reminders = 1
                event = "reminder"
        if event:
            notified = stamp
            payload = {"kind": "incident", "event": event, "source": source,
                       "reason": reason, "last_success_at_utc": success,
                       "observed_at_utc": stamp, "profile_version": profile_version}
            key = hashlib.sha256(f"{profile_id}:{profile_version}:incident:{source}:{generation}:{event}".encode()).hexdigest()
            conn.execute(
                "INSERT OR IGNORE INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) VALUES(?,?,? ,?,'pending',?,?,?)",
                (key, profile_id, profile_version, _json(payload), stamp, stamp, stamp),
            )
        conn.execute(
            "INSERT INTO source_incidents(profile_id,source,degraded,generation,reminders,notified_at_utc,last_success_at_utc) VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(profile_id,source) DO UPDATE SET degraded=excluded.degraded,generation=excluded.generation,reminders=excluded.reminders,notified_at_utc=excluded.notified_at_utc,last_success_at_utc=excluded.last_success_at_utc",
            (profile_id, source, int(not healthy), generation, reminders, notified, success),
        )
        return event
