"""One scheduled/search queue owner; providers remain disabled until authorised."""
from __future__ import annotations

import json
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Callable
from zoneinfo import ZoneInfo

from .core import RentalStore, _json, _utc, run_worker, source_stages, build_digest, qualify_monthly_total
from .render import render_digest, render_incident, render_object_delivery, rich_object_hide, group_offers
from .control import SOURCE_ADAPTERS, connected_sources, notify_source, search_stays, search_job_key
from . import telemetry
from .visibility import for_delivery, hidden_identities, suppressed

try:
    import python_trace as tracing
except ModuleNotFoundError as exc:
    if exc.name != "python_trace":
        raise
    from contextlib import nullcontext

    class tracing:
        @staticmethod
        def span(name, **fields):
            return nullcontext()

        @staticmethod
        def attribute(span, key, value):
            pass

        @staticmethod
        def event(name, **fields):
            pass

        @staticmethod
        def current_identity():
            return None


REQUIRED_SOURCES = ("mercadolibre", "infocasas", "gallito", "airbnb")
GRACE_SECONDS = 300
GROUP_WAIT_SECONDS_PER_STAY = 300


def schedule_slots(config: dict, now: datetime) -> list[datetime]:
    local = now.astimezone(ZoneInfo("America/Montevideo"))
    return sorted(local.replace(hour=int(hour), minute=int(minute), second=0, microsecond=0) + timedelta(days=day)
                  for day in (-1, 0, 1) for hour, minute in (s.split(":") for s in config.get("schedule", [])))


def disabled_batches(config: dict) -> list[dict]:
    return [{"source": source, "pages": [], "coverage_status": "failed",
             "stop_reason": "source_access_unapproved"} for source in REQUIRED_SOURCES]


def metadata_idle(store: RentalStore, now: datetime) -> bool:
    with store.connect() as conn:
        if conn.execute("SELECT 1 FROM jobs WHERE kind IN ('search','airbnb_details') AND state IN ('pending','leased') LIMIT 1").fetchone():
            return False
        if conn.execute("SELECT 1 FROM delivery_outbox WHERE state IN ('pending','leased') LIMIT 1").fetchone():
            return False
        profiles = conn.execute("SELECT profile_id,active_version FROM profiles").fetchall()
    for profile in profiles:
        config = store.profile(profile["profile_id"], profile["active_version"])
        if not config.get("paused") and any(-GRACE_SECONDS < (slot - now).total_seconds() <= 60
                                             for slot in schedule_slots(config, now)):
            return False
    return True


def metadata_backlog(store, conn, *, name, config, now, mastercard_db=None, recovery_listing=None):
    """Rank retained identities; prices only prioritize the current saved selection."""
    from .airbnb import metadata_complete, shared_room_ids
    history = [dict(row) for row in conn.execute(
        "SELECT kind,payload_json,created_at_utc,updated_at_utc,state,last_error FROM jobs "
        "WHERE kind IN ('airbnb_metadata','airbnb_details') ORDER BY job_id")]
    attempted, attempt_errors, last_batch = {}, {}, ""
    for row in history:
        data = json.loads(row["payload_json"])
        times = data.get("attempted_at", {}).copy()
        reserved_without_probe_counter = data.get("detail_api_reserved", 0) and not (
            row["kind"] == "airbnb_metadata" and data.get("metadata_429_pending") and data.get("detail_api_requests") == 0
        )
        if not times and (data.get("detail_api_requests", 0) or reserved_without_probe_counter):
            # Older interrupted batches cannot identify which reserved IDs were fetched.
            times = {lid: row["updated_at_utc"] for lid in data.get("listing_ids", [])}
        for lid in data.get("completed_ids", []):
            times.setdefault(lid, data.get("price_completed_at", {}).get(lid, row["updated_at_utc"]))
        for lid, at in times.items():
            if at >= attempted.get(lid, ""):
                attempted[lid] = at
                attempt_errors[lid] = row["last_error"] if lid not in data.get("completed_ids", []) else None
        if row["kind"] == "airbnb_metadata":
            last_batch = max(last_batch, row["created_at_utc"], row["updated_at_utc"], *times.values())
    current = set()
    _, budget = qualify_monthly_total(str(config.get("budget_amount", config.get("budget_usd", "1000"))),
        config.get("budget_currency", "USD"), fees_known=1, total_complete=1,
        max_usd="100000000", mastercard_db=mastercard_db, as_of=now.date())
    if budget is not None:
        for stay in search_stays(config, now):
            rows = [dict(row) for row in conn.execute(
                "SELECT o.*,l.property_type,l.title,l.original_url,l.canonical_url,l.details_json,"
                "json_extract(l.details_snapshot_json,'$.data.room_type') AS airbnb_room_type FROM "
                "(SELECT o.*,ROW_NUMBER() OVER (PARTITION BY o.source,o.listing_id ORDER BY "
                "o.observed_at_utc DESC,o.observation_id DESC) position FROM listing_observations o "
                "JOIN runs r USING(run_id) WHERE r.profile_id=? AND o.checkin=? AND o.checkout=? AND o.guests=?) o "
                "JOIN listings l USING(source,listing_id) WHERE position=1 AND o.source='airbnb'",
                (name, stay.get("checkin"), stay.get("checkout"), stay.get("guests")))]
            for version in {row["profile_version"] for row in rows}:
                payload, _, _ = build_digest(store, run_id="saved", profile_version=version,
                    config=config | stay, profile_config=config, expected=["airbnb"], run_status="partial",
                    baseline={}, digest_type="manual", digest_group_key=None, scheduled_events=False,
                    budget_usd=budget, mastercard_db=mastercard_db, coverage=[],
                    observations=[row for row in rows if row["profile_version"] == version])
                current.update(item["listing_id"] for field in
                    ("qualified", "preliminary_under_budget", "needs_clarification") for item in payload[field])
    cutoff = _utc(now - timedelta(days=7))
    candidates = {}
    rate_limited_candidate = None
    counts = dict(remaining=0, eligible=0, deferred=0, complete=0, retry_wait=0,
                  deferred_unknown_type=0, deferred_incomplete=0, deferred_unavailable=0, deferred_error=0)
    shared = shared_room_ids(conn)
    for row in conn.execute("SELECT listing_id,property_type,details_json "
                            "FROM listings WHERE source='airbnb'"):
        if row["listing_id"] in shared:
            continue
        if metadata_complete(row["property_type"], json.loads(row["details_json"])):
            counts["complete"] += 1
            continue
        counts["remaining"] += 1
        lid = row["listing_id"]
        if attempted.get(lid, "") >= cutoff:
            if lid == recovery_listing and attempt_errors.get(lid) == "http_429":
                rate_limited_candidate = lid
            counts["deferred"] += 1
            counts["retry_wait"] += 1
            reason = ("unavailable" if attempt_errors.get(lid) == "unavailable" else
                      "error" if attempt_errors.get(lid) else
                      "unknown_type" if row["property_type"] == "type_unknown" else "incomplete")
            counts["deferred_" + reason] += 1
            continue
        candidates[lid] = (row["property_type"] != "type_unknown", lid not in current,
                           attempted.get(lid, ""), int(lid) if lid.isdecimal() else 0, lid)
    eligible = sorted(candidates, key=candidates.get)
    if not eligible and rate_limited_candidate is not None:
        eligible.append(rate_limited_candidate)
        for key in ("deferred", "retry_wait", "deferred_error"):
            counts[key] -= 1
    counts["eligible"] = len(eligible)
    return eligible, counts, last_batch


def metadata_next_batch(config, last_batch, retry_at):
    if retry_at and last_batch < retry_at:
        return retry_at
    if last_batch:
        return _utc(datetime.fromisoformat(last_batch.replace("Z", "+00:00"))
                    + timedelta(hours=config.get("metadata_interval_hours", 2)))
    return None


def enqueue_metadata(store: RentalStore, *, now: datetime, mastercard_db=None) -> None:
    """One overdue batch, never a backlog of missed slots or a catch-up burst."""
    stamp = _utc(now)
    from .airbnb import METADATA_REQUEST_LIMIT, metadata_429_recovery, metadata_cooldown
    if not metadata_idle(store, now) or metadata_cooldown(store, stamp):
        return
    with store.connect() as conn:
        if conn.execute("SELECT 1 FROM jobs WHERE kind='airbnb_metadata' AND state IN ('pending','leased') LIMIT 1").fetchone():
            return
        _, retry_at, recovery_listing = metadata_429_recovery(store, conn)
        profiles = [dict(row) for row in conn.execute("SELECT profile_id,active_version FROM profiles")]
        for profile in profiles:
            name, version = profile["profile_id"], profile["active_version"]
            config = store.profile(name, version)
            if config.get("paused") or config.get("mode") != "temporary" or "airbnb" not in config.get("sources", []):
                continue
            candidates, counts, last_batch = metadata_backlog(store, conn, name=name, config=config,
                now=now, mastercard_db=mastercard_db, recovery_listing=recovery_listing)
            next_batch = metadata_next_batch(config, last_batch, retry_at)
            if next_batch and stamp < next_batch:
                continue
            selected = candidates[:METADATA_REQUEST_LIMIT]
            if selected:
                store.enqueue_job(f"airbnb-metadata:{name}:{version}:{stamp}", "airbnb_metadata", {
                    "profile_id": name, "profile_version": version, "slot_at_utc": stamp,
                    "listing_ids": selected, "config": {}, "metadata_backlog": True,
                    "backlog": counts}, now=stamp)
                break


def provider_batches(config: dict) -> list[dict]:
    return [SOURCE_ADAPTERS[source].fetch(config) for source in connected_sources(config)]


def current_search_group(conn, *, name: str, version: int, config: dict, now: datetime) -> tuple[str, datetime]:
    """Health and incidents share the latest logical search owner."""
    latest = conn.execute("SELECT job_key,payload_json,created_at_utc FROM jobs WHERE kind='search' AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=? ORDER BY created_at_utc DESC,job_id DESC LIMIT 1", (name, version)).fetchone()
    manual = conn.execute("SELECT job_key,created_at_utc FROM jobs WHERE kind='control' AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.expected_version')=? AND json_array_length(payload_json,'$.search_job_keys')>0 ORDER BY created_at_utc DESC,job_id DESC LIMIT 1", (name, version)).fetchone()
    previous = max((slot for slot in schedule_slots(config, now) if slot <= now), default=None)
    origin = previous
    prefix = f"scheduled:{name}:{version}:{_utc(previous)}" if previous else ""
    if latest:
        data = json.loads(latest["payload_json"])
        job_origin = datetime.fromisoformat(data.get("scheduled_at_utc", latest["created_at_utc"]).replace("Z", "+00:00"))
        if origin is None or job_origin >= origin:
            prefix, origin = latest["job_key"].rsplit(":", 1)[0], job_origin
    if manual and (origin is None or manual["created_at_utc"] >= _utc(origin)):
        prefix = "search:" + manual["job_key"]
        origin = datetime.fromisoformat(manual["created_at_utc"].replace("Z", "+00:00"))
    return prefix, origin or now


def run_search_result(conn, run, sources, *, coverage=None):
    if not run:
        return None
    if run["run_id"].startswith("job-"):
        job = conn.execute("SELECT state FROM jobs WHERE job_id=? AND kind='search'",
                           (run["run_id"].removeprefix("job-"),)).fetchone()
        if job and job["state"] != "complete":
            return {"status": "failed" if job["state"] == "failed" else "running", "finished_at_utc": None}
    if coverage is None:
        coverage = {row["source"]: dict(row) | source_stages(conn, dict(row)) for row in conn.execute(
            "SELECT * FROM source_run_coverage WHERE run_id=?", (run["run_id"],)) if row["source"] in sources}
    complete = bool(sources) and all(
        coverage.get(source, {}).get("search_coverage", {}).get("status") == "complete" for source in sources)
    finished = [coverage.get(source, {}).get("finished_at_utc") for source in sources] if run["status"] != "running" else []
    status = run["status"] if run["status"] in {"failed", "running"} else "complete" if complete else "partial"
    return {"status": status, "finished_at_utc": max(finished) if finished and all(finished) else None}


def digest_search_results(conn, payload, sources):
    """Project saved search evidence by exact, persisted run and stay."""
    by_stay = {}
    for run_id in payload.get("member_run_ids") or [payload.get("run_id")]:
        run = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if run:
            stay = json.loads(run["stay_json"])
            result = run_search_result(conn, run, sources)
            if result["finished_at_utc"] or result["status"] in {"failed", "running"}:
                by_stay[_json(stay)] = result
    if payload.get("digest_group"):
        rows = payload.get("search_coverage", [])
        members = payload.get("member_jobs", [])
        for index, row in enumerate(rows):
            if not isinstance(row, dict) or not row.get("stay"):
                continue
            stay_key = _json(row["stay"])
            # Both arrays are recorded in the same stay order, including in object messages.
            member = members[index] if len(members) == len(rows) else None
            job = conn.execute("SELECT state FROM jobs WHERE job_id=? AND kind='search'",
                               (member["job_id"],)).fetchone() if member else None
            state = job["state"] if job else member["state"] if member else None
            if state == "failed":
                by_stay[stay_key] = {"status": "failed"}
            elif state not in {None, "complete"}:
                by_stay[stay_key] = {"status": "running"}
            elif sources == ["airbnb"] and row.get("status"):
                by_stay.setdefault(stay_key, {"status": row["status"]})
    elif sources:
        active_coverage = {row.get("source"): row for row in payload.get("coverage", []) if isinstance(row, dict)}
        complete = all(active_coverage.get(source, {}).get("status") == "complete" for source in sources)
        status = payload.get("search_status") or ("complete" if complete else None)
        if status:
            by_stay.setdefault(_json(payload.get("stay", {})), {"status": status})
    return by_stay


def latest_profile_search(conn, *, name, version, config, now, group=None):
    """Use one current-version status projection for panel and command responses."""
    if "months_ahead" in config:
        if group is None:
            prefix, _ = current_search_group(conn, name=name, version=version, config=config, now=now)
            group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=now)
        if not any(month["last_run"] for month in group["stays"]):
            return None
        failed = any(row["search_availability"] == "failed" for row in group["sources"].values())
        times = [month["search_result"]["finished_at_utc"] if month["search_result"] else None for month in group["stays"]]
        return {"status": "failed" if failed else "complete" if group["last_good_at_utc"] else "partial",
                "finished_at_utc": max(times) if group["jobs_terminal"] and all(times) else None}
    run = conn.execute("SELECT run_id,status,started_at_utc,finished_at_utc,stay_json FROM runs "
                       "WHERE profile_id=? AND profile_version=? ORDER BY started_at_utc DESC LIMIT 1",
                       (name, version)).fetchone()
    return dict(run) | run_search_result(conn, run, connected_sources(config)) if run else None


def search_group(conn, *, name: str, version: int, config: dict, prefix: str, origin: datetime) -> dict:
    """Only exact jobs from this logical search can prove source recovery."""
    months, jobs = [], []
    expected = connected_sources(config)
    control = conn.execute("SELECT payload_json,created_at_utc FROM jobs WHERE kind='control' AND job_key=?", (prefix.removeprefix("search:"),)).fetchone() if prefix.startswith("search:") else None
    keys = json.loads(control["payload_json"]).get("search_job_keys") if control else None
    manual_keys = {}
    if keys is not None:
        requested_at = datetime.fromisoformat(control["created_at_utc"].replace("Z", "+00:00"))
        manual_keys = {_json(stay): key for stay, key in zip(search_stays(config, requested_at), keys)}
    for stay in search_stays(config, origin):
        job_key = manual_keys.get(_json(stay), search_job_key(prefix, stay))
        job = conn.execute("SELECT job_id,state,last_error,lease_until_utc,created_at_utc FROM jobs WHERE job_key=? AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=?",
                           (job_key, name, version)).fetchone()
        jobs.append(job)
        run = conn.execute("SELECT * FROM runs WHERE run_id=?", (f"job-{job['job_id']}" if job else "",)).fetchone()
        coverage = {r["source"]: dict(r) for r in conn.execute("SELECT * FROM source_run_coverage WHERE run_id=?", (run["run_id"] if run else "",))}
        coverage = {source: row | source_stages(conn, row) for source, row in coverage.items() if source in expected}
        months.append({"stay": stay, "job_key": job_key, "job": dict(job) if job else None, "last_run": dict(run) if run else None, "sources": coverage,
                       "search_result": run_search_result(conn, run, expected, coverage=coverage),
                       "complete_sources": sum(r["search_coverage"]["status"] == "complete" for r in coverage.values())})
    sources = {}
    failure = next((job["last_error"] or "run_failed" for job in jobs if job and job["state"] == "failed" and job["last_error"] != "stay_expired"), None)
    for source in expected:
        rows = [month["sources"].get(source, {}) for month in months]
        available_rows = [r.get("search_availability") == "available" for r in rows]
        failed_coverage = next((r for r in rows if r.get("search_availability") == "failed"), None)
        complete = all(job and job["state"] == "complete" and row.get("status") == "complete" for job, row in zip(jobs, rows))
        available = all(job and job["state"] == "complete" and ok for job, ok in zip(jobs, available_rows))
        search_rows = [r.get("search_coverage", {}) for r in rows]
        search_status = "failed" if failure or failed_coverage else "complete" if available and all(r.get("status") == "complete" for r in search_rows) else "partial" if available else "pending"
        search_reason = next((r.get("reason") for r in search_rows if r.get("status") == "partial"), None)
        search_reason = search_reason or next((r.get("reason") for r in search_rows if r.get("reason")), None)
        if failed_coverage and failure in {None, "sources_unavailable"}:
            search_reason = failed_coverage["search_coverage"]["reason"] or "incomplete_coverage"
        elif failure:
            search_reason = failure
        details = [r.get("details_status", "unknown") for r in rows]
        sources[source] = {"status": "failed" if failure or failed_coverage else "complete" if complete else "partial" if available else "pending",
                           "reason": search_reason,
                           "search_availability": "failed" if failure or failed_coverage else "available" if available else "pending",
                           "search_coverage": {"status": search_status, "reason": search_reason},
                           "details_status": next((value for value in ("failed", "budget_deferred", "pending", "unknown") if value in details), "complete"),
                           "received_count": sum(r.get("received_count", 0) for r in rows)}
    search_complete = sum(r["search_coverage"]["status"] == "complete" for r in sources.values())
    good = bool(sources) and search_complete == len(sources) and all(
        month["search_result"] and month["search_result"]["status"] == "complete"
        and month["search_result"]["finished_at_utc"] for month in months)
    return {"jobs_complete": all(job and job["state"] == "complete" for job in jobs),
            "jobs_terminal": all(job and job["state"] in {"complete", "failed"} for job in jobs),
            "has_jobs": any(jobs),
            "sources": sources, "stays": months, "complete_sources": search_complete,
            "last_good_at_utc": max(m["search_result"]["finished_at_utc"] for m in months) if good else None}


def finalize_digest_group(store: RentalStore, *, name: str, version: int, config: dict,
                          prefix: str, origin: datetime, now: datetime, delivery_enabled: bool = True, mastercard_db=None) -> bool:
    """Replace this terminal rolling search group's staged month outboxes with durable header/object messages."""
    with store.connect() as conn:
        group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=origin)
        deadline = origin + timedelta(seconds=GROUP_WAIT_SECONDS_PER_STAY * len(group["stays"]))
        if not group["jobs_terminal"]:
            if now < deadline:
                return False
            stamp = _utc(now)
            for month in group["stays"]:
                job = month["job"]
                if job is None:
                    conn.execute(
                        "INSERT OR IGNORE INTO jobs(job_key,kind,payload_json,state,run_after_utc,last_error,created_at_utc,updated_at_utc) "
                        "VALUES(?,'search',?,'failed',?,'group_member_missing',?,?)",
                        (month["job_key"], json.dumps({"profile_id": name, "profile_version": version, "stay": month["stay"]}, separators=(",", ":")), stamp, _utc(origin), stamp),
                    )
                elif job["state"] == "pending" or (job["state"] == "leased" and job["lease_until_utc"] <= stamp):
                    conn.execute(
                        "UPDATE jobs SET state='failed',last_error='group_wait_timeout',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? "
                        "WHERE job_id=? AND state IN ('pending','leased')",
                        (stamp, job["job_id"]),
                    )
                elif job["state"] == "leased":
                    return False
            group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=origin)
            if not group["jobs_terminal"]:
                return False
        if not delivery_enabled:
            return True
        members = [month["job"] for month in group["stays"]]
        run_ids = [f"job-{job['job_id']}" for job in members if job and job["state"] == "complete"]
        rows = conn.execute(
            "SELECT message_key,payload_json FROM delivery_outbox WHERE profile_id=? AND profile_version=? "
            "AND state='pending' AND json_extract(payload_json,'$.digest_group_key')=? "
            "AND coalesce(json_extract(payload_json,'$.digest_group'),0)=0 ORDER BY created_at_utc",
            (name, version, prefix),
        ).fetchall()
        rows = [{"message_key": row["message_key"], "payload": json.loads(row["payload_json"]),
                 "suppressed": suppressed(conn, row["message_key"])} for row in rows]
        hidden = hidden_identities(conn)
        details_jobs = {run_id: [dict(job) | {"payload": json.loads(job["payload_json"])} for job in conn.execute(
            "SELECT state,last_error,payload_json FROM jobs WHERE kind='airbnb_details' "
            "AND json_extract(payload_json,'$.run_id')=?", (run_id,))] for run_id in run_ids}
        for row in rows:
            staged = row["payload"]
            event_ids = {item["listing_id"] for field in ("qualified", "preliminary_under_budget")
                         for item in staged.get(field, []) if item["source"] == "airbnb"}
            for job in details_jobs.get(staged["run_id"], []):
                data = job["payload"]
                unfinished = set(data["listing_ids"]) - set(data.get("completed_ids", []))
                if now < deadline and job["state"] in {"pending", "leased"} and unfinished & event_ids:
                    return False
    payloads = []
    if rows:
        _, budget_usd = qualify_monthly_total(
            str(config.get("budget_amount", config.get("budget_usd", "1000"))),
            config.get("budget_currency", "USD"), fees_known=1, total_complete=1, max_usd="100000000", mastercard_db=mastercard_db)
    for row in rows:
        staged = row["payload"]
        stay = staged.get("stay", {})
        run_id = staged["run_id"]
        baseline = store.digest_baseline(name, version, stay, now=_utc(now)) if staged.get("digest_type") == "evening" else {}
        if staged.get("notification_events"):
            # Freeze novelty, but retain comparable delivered quotes for a refined price basis.
            history = store.digest_baseline(name, version, stay, now=_utc(now), run_id=run_id, group_key=prefix)
            baseline = {(item["source"], item["listing_id"]): {} for item in store.run_observations(run_id)}
            for field in ("qualified", "preliminary_under_budget"):
                for item in staged.get(field, []):
                    identity = (item["source"], item["listing_id"])
                    if item.get("delta_kind") == "new":
                        baseline.pop(identity, None)
                    elif item.get("delta_kind") == "price_decreased":
                        baseline[identity] = history.get(identity, {**item, "quote_amount": item["previous_quote_amount"]})
        with store.connect() as conn:
            run = conn.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()
        fresh, _, _ = build_digest(
            store, run_id=run_id, profile_version=version, config=config | stay,
            profile_config=config, expected=connected_sources(config),
            run_status=run["status"], baseline=baseline, digest_type=staged["digest_type"],
            digest_group_key=prefix, scheduled_events=bool(staged.get("notification_events")),
            budget_usd=budget_usd, mastercard_db=mastercard_db, allow_new=True, hidden=hidden | row["suppressed"])
        for field in ("qualified", "preliminary_under_budget", "needs_clarification"):
            for item in fresh[field]:
                if item["source"] != "airbnb" or (item["total_complete"] and item["extra_fees_known"]):
                    continue
                relevant = [job for job in details_jobs.get(run_id, [])
                            if item["listing_id"] in (job["payload"].get("listing_ids", [])
                                                      + job["payload"].get("completed_ids", [])
                                                      + [e["listing_id"] for e in job["payload"].get("http_400_errors", [])])]
                item["details_reason"] = (
                    "incomplete" if any(item["listing_id"] in job["payload"].get("completed_ids", []) for job in relevant) else
                    "failed" if any(any(e["listing_id"] == item["listing_id"] for e in job["payload"].get("http_400_errors", [])) for job in relevant) else
                    "timeout" if any(job["state"] in {"pending", "leased"} for job in relevant) else
                    "budget" if any(job["last_error"] == "details_budget_deferred" for job in relevant) else
                    "session_stopped" if any(job["last_error"] in {"details_session_stopped", "details_http_400_limit"} for job in relevant) else
                    "failed" if any(job["state"] == "failed" for job in relevant) else
                    "incomplete" if relevant or item.get("details") else "not_selected")
        payloads.append(fresh)
    digest_type = "evening" if origin.astimezone(ZoneInfo("America/Montevideo")).hour >= 12 else "morning"
    scheduled_events = prefix.startswith("scheduled:") and config.get("mode") == "temporary"
    if not payloads and (scheduled_events or group["jobs_complete"]):
        return True
    grouped = {
        "digest_group": True, "digest_type": digest_type, "digest_group_key": prefix,
        "notification_events": scheduled_events,
        "run_id": "digest:" + prefix, "member_run_ids": run_ids,
        "member_jobs": [{"job_id": job["job_id"], "state": job["state"]} for job in members if job],
        "slot_at_utc": _utc(origin), "trigger": "scheduled" if prefix.startswith("scheduled:") else "manual",
        "stays": [month["stay"] for month in group["stays"]],
        "search_coverage": [{"stay": month["stay"],
                             "unique_count": month["sources"].get("airbnb", {}).get("unique_count"),
                             "status": "failed" if month["job"]["state"] == "failed" else
                             month["sources"].get("airbnb", {}).get("search_coverage", {}).get("status", "unknown")}
                            for month in group["stays"]],
        "budget_usd": payloads[0].get("budget_usd") if payloads else str(config.get("budget_amount", config.get("budget_usd", "1000"))),
        "guests": config.get("guests", 2),
        "run_status": "complete" if group["last_good_at_utc"] else "incomplete",
        **{field: [] for field in ("qualified", "preliminary_under_budget", "needs_clarification", "over_budget", "excluded_property")},
    }
    member_keys = [row["message_key"] for row in rows]
    for payload in payloads:
        stay = payload.get("stay")
        for field in ("qualified", "preliminary_under_budget", "needs_clarification", "over_budget", "excluded_property"):
            grouped[field].extend({**item, "stay": stay} for item in payload.get(field, []) if isinstance(item, dict))
    batch_key = "digest-group:" + prefix
    messages = []
    if scheduled_events:
        fields = ("qualified", "preliminary_under_budget", "needs_clarification", "over_budget", "excluded_property")
        for identity, offers in group_offers(grouped):
            selected = {id(offer) for _, offer in offers}
            message = {**grouped, "delivery_unit": "object", "listing_identity": list(identity),
                       "stays": [stay for stay in grouped["stays"] if any(offer.get("stay") == stay for _, offer in offers)],
                       **{field: [offer for offer in grouped[field] if id(offer) in selected] for field in fields}}
            messages.append((json.dumps(identity, separators=(",", ":")), message))
        header = render_digest({**grouped, "delivery_unit": "header"})
        if not messages:
            with store.transaction() as conn:
                for key in member_keys:
                    conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error='superseded_by_group',updated_at_utc=? "
                                 "WHERE message_key=? AND state='pending'", (_utc(now), key))
            return True
        grouped = {**grouped, "delivery_unit": "header", "header_format": "compact",
                   "message_text": header[0], **{field: [] for field in fields}}
    key = store.enqueue_digest_group(name, version, grouped, batch_key=batch_key,
                                     member_keys=member_keys, messages=messages, now=_utc(now))
    return key is not None


def comparison_type_counts(conn, run_ids):
    # A shared-room marker from any stay resolves the listing for the whole morning.
    return conn.execute("""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE unresolved) FROM (
            SELECT l.property_type='type_unknown'
                   AND COALESCE(json_extract(l.details_snapshot_json,'$.data.room_type'), '') != 'Shared room'
                   AND NOT MAX(COALESCE(json_extract(o.filter_attributes_json,'$.airbnb_shared_room'), 0)) AS unresolved
            FROM listing_observations o JOIN listings l USING(source,listing_id)
            WHERE o.source='airbnb' AND o.run_id IN (SELECT value FROM json_each(?))
            GROUP BY o.listing_id
        )""", (_json(run_ids),)).fetchone()


def finalize_airbnb_comparison(store: RentalStore, *, now: datetime, mastercard_db=None) -> None:
    version, config = store.active_profile("temporary")
    if config.get("paused") or not config.get("notifications_enabled", True):
        return
    rows = []
    run_ids = []
    _, budget_usd = qualify_monthly_total(
        str(config.get("budget_amount", config.get("budget_usd", "1000"))),
        config.get("budget_currency", "USD"), fees_known=1, total_complete=1,
        max_usd="100000000", mastercard_db=mastercard_db)
    with store.connect() as conn:
        origin_stamp = conn.execute(
            "SELECT max(json_extract(payload_json,'$.scheduled_at_utc')) FROM jobs "
            "WHERE kind='search' AND created_at_utc>=? AND json_extract(payload_json,'$.profile_id')='temporary' "
            "AND json_extract(payload_json,'$.profile_version')=? "
            "AND json_extract(payload_json,'$.scheduled_airbnb_search')='compare'",
            (_utc(now - timedelta(hours=1)), version),
        ).fetchone()[0]
        if origin_stamp is None:
            return
        origin = datetime.fromisoformat(origin_stamp.replace("Z", "+00:00"))
        if not timedelta(0) <= now - origin < timedelta(hours=1):
            return
        if conn.execute(
            "SELECT 1 FROM delivery_outbox WHERE profile_id='temporary' "
            "AND json_extract(payload_json,'$.comparison_slot')=? "
            "AND (profile_version>=? OR attempts>0) LIMIT 1", (origin_stamp, version)
        ).fetchone():
            return
        prefix = f"scheduled:temporary:{version}:{origin_stamp}"
        stays = search_stays(config, origin)
        deadline = origin + timedelta(seconds=GROUP_WAIT_SECONDS_PER_STAY * len(stays))
        for stay in stays:
            job = conn.execute("SELECT job_id,state,payload_json FROM jobs WHERE job_key=?",
                               (search_job_key(prefix, stay),)).fetchone()
            if (not job or job["state"] not in {"complete", "failed"}) and now < deadline:
                return
            if job:
                run_ids.append(f"job-{job['job_id']}")
            comparison = (json.loads(job["payload_json"]).get("search_comparison") or {}
                          if job and job["state"] in {"complete", "failed"} else {})
            additional_ids = set(comparison.pop("additional_ids", []))
            if job and job["state"] == "complete" and "variant_status" in comparison and budget_usd is not None:
                run_id = f"job-{job['job_id']}"
                pending = bool(additional_ids) and any(
                    additional_ids.intersection(set(data["listing_ids"]) - set(data.get("completed_ids", [])))
                    for (raw,) in conn.execute(
                        "SELECT payload_json FROM jobs WHERE kind='airbnb_details' AND state IN ('pending','leased') "
                        "AND json_extract(payload_json,'$.run_id')=?", (run_id,)
                    )
                    for data in (json.loads(raw),)
                )
                if pending and now < deadline:
                    return
                observations = [row for row in store.run_observations(run_id)
                                if row["source"] == "airbnb" and row["listing_id"] in additional_ids] if additional_ids else []
                payload, _, _ = build_digest(store, run_id=run_id, profile_version=version,
                    config=config | stay, profile_config=config, expected=["airbnb"], run_status="partial",
                    baseline={}, digest_type="morning", digest_group_key=None, scheduled_events=False,
                    budget_usd=budget_usd, mastercard_db=mastercard_db, observations=observations, coverage=[])
                comparison.update(qualified=len(payload["qualified"]),
                                  preliminary=len(payload["preliminary_under_budget"]),
                                  details_pending=bool(pending))
            rows.append({"stay": stay, **comparison})
        total, unknown = comparison_type_counts(conn, run_ids)
    if rows:
        day = origin.astimezone(ZoneInfo("America/Montevideo")).date()
        store.enqueue_delivery("temporary", version, {"kind": "airbnb_comparison", "comparison_slot": origin_stamp,
                                                      "rows": rows, "unique_count": total, "unknown_type_count": unknown},
                               batch_key=f"airbnb-comparison:{day}", now=_utc(now))


def tick(store: RentalStore, *, now: datetime, batches: Callable = disabled_batches,
         sender: Callable | None = None, delivery_enabled: bool = True, mastercard_db=None, clock: Callable = lambda: datetime.now(UTC)) -> dict:
    """Injected fixtures/sender exercise this same path without a live fixture switch."""
    from .airbnb import enrich, log_http_error, process_details

    def details_clock():
        return _utc(clock())

    stamp = _utc(now)
    if batches is provider_batches:
        process_details(store, now=details_clock(), clock=details_clock)
    with store.connect() as conn:
        profiles = [dict(row) for row in conn.execute("SELECT profile_id,active_version FROM profiles")]
    for profile in profiles:
        name, version = profile["profile_id"], profile["active_version"]
        config = store.profile(name, version)
        if config.get("paused"):
            continue
        for slot in schedule_slots(config, now):
            if 0 <= (now - slot).total_seconds() < GRACE_SECONDS:
                mode = {}
                if (name == "temporary" and "months_ahead" in config and "airbnb" in config.get("sources", [])
                        and config.get("room_type", "Entire home/apt") is None and config.get("property_type") == "any"):
                    first_slot = slot.strftime("%H:%M") == min(config["schedule"])
                    mode["scheduled_airbnb_search"] = "compare" if first_slot else "c"
                for stay in search_stays(config, slot):
                    prefix = f"scheduled:{name}:{version}:{_utc(slot)}"
                    key = search_job_key(prefix, stay) if "months_ahead" in config else prefix
                    store.enqueue_job(key, "search", {"profile_id": name, "profile_version": version,
                                                      "scheduled_at_utc": _utc(slot), "stay": stay, **mode}, now=stamp)
    job = store.claim_job(now=_utc(clock()), kind="search")
    if job:
        data = json.loads(job["payload_json"])
        search_comparison = search_price = None
        name, version = data["profile_id"], data["profile_version"]
        active, config = store.active_profile(name)
        admitted = clock()
        error = None
        origin = datetime.fromisoformat(data.get("scheduled_at_utc", job["created_at_utc"]).replace("Z", "+00:00"))
        stay = data.get("stay")
        if stay is None and "months_ahead" not in config:
            stay = search_stays(config, origin)[0]
        if active != version or config.get("paused"):
            error = "inactive_profile"
        elif stay not in search_stays(config, origin):
            error = "invalid_job_stay"
        elif ("months_ahead" in config and stay not in search_stays(config, admitted)) or (stay.get("checkin") and stay["checkin"] < admitted.astimezone(ZoneInfo("America/Montevideo")).date().isoformat()):
            error = "stay_expired"
        elif data.get("scheduled_at_utc") and not (0 <= (datetime.fromisoformat(job["created_at_utc"].replace("Z", "+00:00")) - origin).total_seconds() < GRACE_SECONDS):
            # Grace limits admission, not the time spent behind another queued month.
            error = "scheduled_run_expired"
        else:
            run_config = {k: v for k, v in config.items() if k not in {"months_ahead", "rolling_start_date"}} | stay
            started = time.monotonic()
            trigger = "scheduled" if data.get("scheduled_at_utc") else "manual"
            digest_type = "evening" if data.get("scheduled_at_utc") and origin.astimezone(ZoneInfo("America/Montevideo")).hour >= 12 else "morning"
            if trigger == "scheduled":
                run_config["scheduled_search"] = True
            if mode := data.get("scheduled_airbnb_search"):
                run_config["scheduled_airbnb_search"] = mode
            run_started = _utc(admitted)
            digest_group_key = None
            if "months_ahead" in config:
                if data.get("scheduled_at_utc"):
                    digest_group_key = f"scheduled:{name}:{version}:{_utc(origin)}"
                else:
                    with store.connect() as conn:
                        digest_group_key, _ = current_search_group(conn, name=name, version=version,
                                                                   config=config, now=now)
            try:
                run_id = f"job-{job['job_id']}"
                with tracing.span("rental.run", run_id=run_id, outcome="unknown") as run_span:
                    try:
                        with tracing.span("rental.source_fetch_parse", outcome="unknown") as source_span:
                            source_batches = list(batches(run_config))
                            for batch in source_batches:
                                if batch.get("source") == "airbnb":
                                    if run_config.get("scheduled_airbnb_search") == "compare":
                                        search_comparison = batch.get("search_comparison", {"complete": False, "reason": batch.get("stop_reason")})
                                    search_price = batch.get("search_price")
                                    if search_price is not None:
                                        telemetry.event("rental.airbnb.search_price", run_id=run_id, **search_price,
                                                        **(batch.get("search_price_shape") or {}))
                                    log_http_error(batch.get("http_error"), run_id=run_id)
                                    for fields in batch.get("diagnostics", []):
                                        telemetry.report_failure(fields, run_id=run_id, job_id=job["job_id"])
                                    if batch.get("failure") and batch["failure"] not in batch.get("diagnostics", []):
                                        telemetry.report_failure(batch["failure"], run_id=run_id, job_id=job["job_id"])
                                    elif not batch.get("failure") and batch.get("coverage_status") == "failed":
                                        telemetry.report_failure(dict(stage="search_process"),
                                                                 run_id=run_id, job_id=job["job_id"])
                            source_states = [b.get("coverage_status") for b in source_batches]
                            fetch_outcome = ("failed" if source_states and all(s == "failed" for s in source_states) else
                                             "partial" if any(s != "complete" for s in source_states) else
                                             "complete" if source_states else "unknown")
                            tracing.attribute(source_span, "outcome", fetch_outcome)
                        with tracing.span("rental.storage_digest", outcome="unknown") as storage_span:
                            result = run_worker(store, run_id=run_id, profile_id=name,
                                                profile_version=version, expected_sources=None if batches is provider_batches else REQUIRED_SOURCES,
                                                source_batches=source_batches, mastercard_db=mastercard_db, now=run_started, clock=clock,
                                                delivery_enabled=delivery_enabled, stay=stay,
                                                enrich=partial(enrich, scheduled_airbnb_search=mode, clock=details_clock) if batches is provider_batches else None,
                                                digest_type=digest_type, digest_group_key=digest_group_key,
                                                # Bind counters to the claimed job, not a later admitted search.
                                                details_session=job["job_key"].removesuffix(search_job_key("", stay)))
                            tracing.attribute(storage_span, "outcome", result["run_status"])
                        tracing.attribute(run_span, "outcome", result["run_status"])
                        tracing.event("rental.run.finished", run_id=run_id, status=result["run_status"])
                        payload = result["payload"]
                        telemetry.event("rental.run.finished", run_id=run_id, trigger=trigger,
                                        status=result["run_status"], duration_ms=round((time.monotonic() - started) * 1000),
                                        qualified_count=len(payload["qualified"]),
                                        clarification_count=payload["needs_clarification_count"])
                        if "months_ahead" in config:
                            telemetry.event("rental.digest.finished", digest_type=result["digest_type"],
                                            digest_status=result["digest_status"], change_count=result["digest_change_count"])
                        for batch in source_batches:
                            for variant in batch.get("variants", {}).values():
                                telemetry.event("rental.airbnb.variant", run_id=run_id, **variant)
                        for source in payload["coverage"]:
                            with store.connect() as conn:
                                stages = source_stages(conn, source)
                            telemetry.event("rental.source.finished", run_id=run_id, source=source["source"],
                                            status=source["status"], reason=source["stop_reason"] or "ok",
                                            search_availability=stages["search_availability"],
                                            search_status=stages["search_coverage"]["status"],
                                            search_reason=stages["search_coverage"]["reason"] or "ok",
                                            details_status=stages["details_status"],
                                            received_count=source["received_count"], pages_seen=source["pages_seen"],
                                            unique_count=source["unique_count"], deduped_count=source["deduped_count"],
                                            api_requests=source["api_requests"], error_count=int(stages["search_availability"] == "failed"))
                        if result["run_status"] == "failed":
                            error = "sources_unavailable"
                    except Exception as exc:
                        stage = "storage" if isinstance(exc, sqlite3.Error) else "run"
                        telemetry.report_failure(telemetry.exception_fields(exc, stage=stage), run_id=run_id, job_id=job["job_id"])
                        raise
            except sqlite3.Error:
                stamp = _utc(clock())
                telemetry.event("rental.run.failed", run_id=f"job-{job['job_id']}", trigger=trigger,
                                status="failed", reason="storage_failure")
                # Best effort terminal markers; failure of these writes still stops the service.
                try:
                    store.finish_job(job["job_id"], job["lease_token"], error="storage_failure", now=stamp)
                    with store.transaction() as conn:
                        conn.execute("UPDATE runs SET status='failed',finished_at_utc=? WHERE run_id=?",
                                     (stamp, f"job-{job['job_id']}"))
                        conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error='run_failed',lease_token=NULL,lease_until_utc=NULL,updated_at_utc=? WHERE state='pending' AND json_extract(payload_json,'$.run_id')=?",
                                     (stamp, f"job-{job['job_id']}"))
                finally:
                    raise
            except Exception:
                stamp = _utc(clock())
                # Retry requires a new explicit run; partial persistence stays inspectable.
                error = "run_failed"
                telemetry.event("rental.run.failed", run_id=f"job-{job['job_id']}", trigger=trigger,
                                status="failed", reason="run_failure")
                with store.transaction() as conn:
                    conn.execute("UPDATE runs SET status='failed',finished_at_utc=? WHERE run_id=? AND status='running'",
                                 (stamp, f"job-{job['job_id']}"))
        store.finish_job(job["job_id"], job["lease_token"], error=error, now=_utc(clock()),
                         search_comparison=({"complete": False} if error not in (None, "sources_unavailable") and search_comparison
                                            else search_comparison),
                         search_price=search_price if error in (None, "sources_unavailable") else None)
        active, current = store.active_profile(name)
        if ("months_ahead" in config and active == version and not current.get("paused")
                and config.get("notifications_enabled") and delivery_enabled and error != "stay_expired"):
            with store.connect() as conn:
                prefix, origin = current_search_group(conn, name=name, version=version, config=config, now=now)
                group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=origin)
            for source, result in group["sources"].items():
                if result["search_availability"] != "pending":
                    notify_source(store, profile_id=name, profile_version=version, source=source,
                                  healthy=result["search_availability"] == "available", reason=result["reason"] or "ok", now=_utc(clock()))
        if error in {"inactive_profile", "scheduled_run_expired", "invalid_job_stay", "stay_expired"}:
            telemetry.event("rental.job.skipped", reason=error)
    for profile in profiles:
        name, version = profile["profile_id"], profile["active_version"]
        config = store.profile(name, version)
        if "months_ahead" not in config or config.get("paused"):
            continue
        with store.connect() as conn:
            prefix, origin = current_search_group(conn, name=name, version=version, config=config, now=now)
            group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=origin)
        if not group["has_jobs"]:
            continue
        finalize_digest_group(store, name=name, version=version, config=config,
                              prefix=prefix, origin=origin, now=now, delivery_enabled=delivery_enabled, mastercard_db=mastercard_db)
    with store.connect() as conn:
        staged_groups = conn.execute(
            "SELECT DISTINCT profile_id,profile_version,json_extract(payload_json,'$.digest_group_key') AS group_key "
            "FROM delivery_outbox WHERE state='pending' AND json_extract(payload_json,'$.digest_group_key') IS NOT NULL"
        ).fetchall()
    for staged in staged_groups:
        name, version, prefix = staged["profile_id"], staged["profile_version"], staged["group_key"]
        active, current = store.active_profile(name)
        if active != version:
            # These unfinished members are excluded from claim_delivery.
            with store.transaction() as conn:
                conn.execute(
                    "UPDATE delivery_outbox SET state='cancelled',last_error='stale_profile_version',updated_at_utc=? "
                    "WHERE profile_id=? AND profile_version=? AND state='pending' "
                    "AND json_extract(payload_json,'$.digest_group_key')=? "
                    "AND coalesce(json_extract(payload_json,'$.digest_group'),0)=0",
                    (stamp, name, version, prefix),
                )
            continue
        if current.get("paused"):
            continue
        config = store.profile(name, version)
        if prefix.startswith("scheduled:"):
            origin = datetime.fromisoformat(prefix.split(":", 3)[3].replace("Z", "+00:00"))
        else:
            with store.connect() as conn:
                control = conn.execute("SELECT created_at_utc FROM jobs WHERE kind='control' AND job_key=?",
                                       (prefix.removeprefix("search:"),)).fetchone()
            if control is None:
                continue
            origin = datetime.fromisoformat(control["created_at_utc"].replace("Z", "+00:00"))
        finalize_digest_group(store, name=name, version=version, config=config,
                              prefix=prefix, origin=origin, now=now, delivery_enabled=delivery_enabled, mastercard_db=mastercard_db)
    if delivery_enabled and any(profile["profile_id"] == "temporary" for profile in profiles):
        finalize_airbnb_comparison(store, now=clock(), mastercard_db=mastercard_db)
    if delivery_enabled and sender is not None:
        deliver_one(store, sender=sender, now=clock(), clock=clock)
    if batches is provider_batches and job is None:
        # Background metadata uses the same single worker, after ordinary work.
        at = clock()
        enqueue_metadata(store, now=at, mastercard_db=mastercard_db)
        if metadata_idle(store, at):
            from .airbnb import process_metadata
            process_metadata(store, now=_utc(at))
    return health(store, now=clock())


def _send_outcome(diagnostics: dict, *, queued_digest: bool, attempt: int,
                  sent_chunks: int, visibility_outcome: tuple[str, str] | None) -> tuple[str, str | None]:
    if queued_digest and not sent_chunks and diagnostics.get("connection_failed") is True:
        return ("retry" if attempt == 1 else "failed"), "connect_failed"
    if diagnostics.get("not_sent") is True:
        if visibility_outcome is not None:
            return visibility_outcome
        return ("ambiguous", "partial_batch_not_sent") if sent_chunks else ("failed", diagnostics["reason_code"])
    if diagnostics.get("confirmed") is True:
        return "delivered", None
    return "ambiguous", "sender_outcome_unknown"


def _delivery_group_matches(conn: sqlite3.Connection, payload: dict) -> bool:
    members = payload.get("member_jobs", [])
    member_states = [conn.execute("SELECT state FROM jobs WHERE job_id=?", (member["job_id"],)).fetchone()
                     for member in members]
    if not members or any(row is None or row["state"] not in {"complete", "failed"} or row["state"] != member["state"]
                          for member, row in zip(members, member_states)):
        return False
    return all(
        (member_run := conn.execute("SELECT status FROM runs WHERE run_id=?", (member_run_id,)).fetchone()) is not None
        and member_run["status"] in {"complete", "partial"}
        for member_run_id in payload.get("member_run_ids", [])
    )


def _delivery_run_matches(conn: sqlite3.Connection, payload: dict, run_id: str, run: sqlite3.Row | None) -> bool:
    from_job = run_id.startswith("job-")
    job = conn.execute("SELECT state FROM jobs WHERE job_id=?", (run_id.removeprefix("job-"),)).fetchone() if from_job else None
    if payload.get("digest_group"):
        return _delivery_group_matches(conn, payload)
    if payload.get("kind") in {"incident", "airbnb_comparison"}:
        return True
    return run is not None and run["status"] in {"complete", "partial"} and (
        not from_job or (job is not None and job["state"] == "complete"))


@dataclass(frozen=True)
class _PreparedDelivery:
    item: dict
    run_id: str
    queued_digest: bool
    queued_payload: dict
    payload: dict
    hide_button: str | None
    chunks: list[str]
    entities: list[dict]


type _ChunkLocation = tuple[int, tuple[str, str] | None]


@dataclass(frozen=True)
class _DeliveryResult:
    outcome: str
    error: str | None
    diagnostics: dict
    sent_chunks: int
    last_chunk: _ChunkLocation | None
    failed_chunk: _ChunkLocation | None


def _refresh_group_coverage(payload: dict, searches: dict) -> None:
    stays = payload.get("stays", [])
    complete = (bool(stays) and all(member["state"] == "complete" for member in payload.get("member_jobs", []))
                and all(searches.get(_json(stay), {}).get("status") == "complete" for stay in stays))
    if complete:
        payload["run_status"] = "complete"
        payload["search_coverage"] = [row | {"status": "complete"} for row in payload.get("search_coverage", [])]


def _refresh_delivery_search(conn: sqlite3.Connection, payload: dict, run: sqlite3.Row | None, active_sources) -> None:
    if payload.get("digest_group") and not payload.get("delivery_unit") and payload.get("run_status") != "complete":
        _refresh_group_coverage(payload, digest_search_results(conn, payload, active_sources))
    elif run and not payload.get("kind") and "search_status" not in payload:
        searches = digest_search_results(conn, payload, active_sources)
        search = searches.get(_json(payload.get("stay", {})))
        if search:
            payload["search_status"] = search["status"]


def _delivery_cancel_reason(payload: dict, config: dict, active_sources, *, invalid_run: bool) -> str | None:
    if invalid_run:
        return "run_failed"
    if payload.get("kind") == "incident" and payload.get("source") not in active_sources:
        return "source_inactive"
    if config.get("paused") or not config.get("notifications_enabled", True):
        return "profile_paused"
    return None


def _delivery_expiry(item: dict, payload: dict, *, queued_digest: bool, now: datetime) -> str | None:
    if queued_digest and (not payload.get("stays") or any(not stay.get("checkin") for stay in payload["stays"])):
        return "stay_expired"
    if not queued_digest or item["attempts"] > 1:
        created_at = datetime.fromisoformat(item["created_at_utc"].replace("Z", "+00:00"))
        if (now - created_at).total_seconds() > 3600:
            return "delivery_expired"
    return None


def _delivery_projection(store: RentalStore, item: dict, payload: dict) -> tuple[dict | None, str | None]:
    with closing(store.connect()) as conn:
        conn.execute("BEGIN")
        return for_delivery(conn, payload, item["profile_id"], item["profile_version"], item["message_key"])


def _render_delivery(payload: dict) -> tuple[list[str], list[dict]]:
    if payload.get("delivery_unit") == "object":
        text, entities = render_object_delivery(payload)
        return [text], entities
    if payload.get("kind") == "incident":
        return [render_incident(payload)], []
    return render_digest(payload), []


def _prepare_delivery(store: RentalStore, item: dict, *, now: datetime, stamp: str,
                      clock: Callable, started: float) -> _PreparedDelivery | str:
    key, token = item["message_key"], item["lease_token"]
    queued_payload = json.loads(item["payload_json"])
    config = store.profile(item["profile_id"], item["profile_version"])
    active_sources = connected_sources(config)
    with store.connect() as conn:
        run = conn.execute("SELECT status FROM runs WHERE run_id=?", (queued_payload.get("run_id"),)).fetchone()
        _refresh_delivery_search(conn, queued_payload, run, active_sources)
        run_id = queued_payload.get("run_id", "")
        invalid_run = not _delivery_run_matches(conn, queued_payload, run_id, run)
    reason = _delivery_cancel_reason(queued_payload, config, active_sources, invalid_run=invalid_run)
    if reason is not None:
        with store.transaction() as conn:
            conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error=?,lease_token=NULL,lease_until_utc=NULL,updated_at_utc=? WHERE message_key=? AND lease_token=?",
                         (reason, stamp, key, token))
        telemetry.event("rental.delivery.finished", outcome="cancelled", reason=reason, duration_ms=0)
        return "cancelled"
    queued_digest = queued_payload.get("delivery_unit") in {"header", "object"}
    expiry = _delivery_expiry(item, queued_payload, queued_digest=queued_digest, now=now)
    if expiry is not None:
        store.finish_delivery(key, token, "failed", error=expiry, now=stamp)
        if expiry == "delivery_expired":
            telemetry.event("rental.delivery.finished", outcome="failed", reason=expiry, duration_ms=0)
        return "failed"
    payload, hide_button = _delivery_projection(store, item, queued_payload)
    if payload is None:
        store.finish_delivery(key, token, "cancelled", error="listing_hidden", now=stamp)
        return "cancelled"
    if payload != queued_payload and not queued_digest:
        # A delivered receipt must anchor only the offers actually rendered.
        with store.transaction() as conn:
            conn.execute("UPDATE delivery_outbox SET payload_json=? WHERE message_key=? AND state='leased' AND lease_token=?",
                         (_json(payload), key, token))
    try:
        chunks, entities = _render_delivery(payload)
    except Exception as exc:
        telemetry.report_failure(telemetry.exception_fields(exc, stage="render"), message_key=key, run_id=run_id)
        # Rendering precedes every remote call, so this failure is safe to settle without retry.
        store.finish_delivery(key, token, "failed", error="render_error", now=_utc(clock()))
        telemetry.event("rental.delivery.finished", outcome="failed", reason="render_error",
                        message_key=key, run_id=run_id, attempt=item["attempts"], send_stage="render",
                        confirmed=False, duration_ms=int((time.monotonic() - started) * 1000))
        return "failed"
    return _PreparedDelivery(item, run_id, queued_digest, queued_payload, payload, hide_button, chunks, entities)


def _delivery_guard(store: RentalStore, delivery: _PreparedDelivery, clock: Callable):
    item = delivery.item
    visibility_changed = False
    visible_on_retry = False

    def current(*, renew=False):
        nonlocal visibility_changed, visible_on_retry
        if not store.delivery_is_current(item["message_key"], item["lease_token"], now=_utc(clock()), renew=renew):
            return False
        still_visible = _delivery_projection(store, item, delivery.queued_payload)
        visibility_changed = still_visible != (delivery.payload, delivery.hide_button)
        visible_on_retry = still_visible[0] is not None
        return not visibility_changed

    def visibility_outcome(sent_chunks):
        if not visibility_changed:
            return None
        if sent_chunks:
            return "ambiguous", "partial_batch_visibility_changed"
        if visible_on_retry:
            return "retry", "visibility_changed_before_send"
        return "cancelled", "listing_hidden"

    return current, visibility_outcome


def _send_options(delivery: _PreparedDelivery, chunk: str) -> dict:
    options = {"single_page": True} if delivery.queued_digest else {}
    if delivery.hide_button:
        button = {"text": "👎 Скрыть", "callback_data": delivery.hide_button}
        options["buttons"] = [[button]]
        if delivery.entities and (rich := rich_object_hide(chunk, delivery.entities, button | {
                "callback_data": delivery.hide_button.replace("renth:h:", "renth:rh:", 1)})):
            options["rich_message"] = rich
    if delivery.entities:
        options["entities"] = delivery.entities
    return options


def _preflight_diagnostics() -> dict:
    return {"reason_code": "ok", "send_stage": "preflight", "confirmed": False}


def _send_delivery_chunk(delivery: _PreparedDelivery, chunk: str, sender: Callable,
                         current: Callable, visibility_outcome: Callable, sent_chunks: int) -> tuple[str, str | None, dict]:
    diagnostics = _preflight_diagnostics()
    if not current(renew=True):
        outcome, error = visibility_outcome(sent_chunks) or (
            "ambiguous", "partial_batch_lease_lost" if sent_chunks else "lease_lost_before_send")
        diagnostics["reason_code"] = error
        return outcome, error, diagnostics
    try:
        result = sender(chunk, current, **_send_options(delivery, chunk))
        if isinstance(result, dict):
            diagnostics.update(result)
        else:
            diagnostics.update(send_stage="provider_ack", reason_code="sender_unconfirmed")
        outcome, error = _send_outcome(
            diagnostics, queued_digest=delivery.queued_digest, attempt=delivery.item["attempts"],
            sent_chunks=sent_chunks, visibility_outcome=visibility_outcome(sent_chunks),
        )
        if error == "connect_failed":
            diagnostics.update(not_sent=True, reason_code=error)
        return outcome, error, diagnostics
    except Exception as exc:
        telemetry.report_failure(telemetry.exception_fields(exc, stage="delivery"),
                                 message_key=delivery.item["message_key"], run_id=delivery.run_id)
        # A sender exception may follow a remote send; never replay.
        diagnostics.update(send_stage="unknown", reason_code="sender_exception", confirmed=False)
        return "ambiguous", "sender_outcome_unknown", diagnostics


def _annotate_delivery_span(span, attributes: dict, *, outcome: str) -> None:
    if span is None:
        return
    try:
        for key, value in attributes.items():
            span.set_attribute(key, value)
        span.set_attribute("outcome", "confirmed" if attributes.get("confirmed") else outcome)
    except Exception:
        pass


def _send_delivery(store: RentalStore, delivery: _PreparedDelivery, sender: Callable, clock: Callable) -> _DeliveryResult:
    current, visibility_outcome = _delivery_guard(store, delivery, clock)
    item = delivery.item
    outcome, error = "delivered", None
    diagnostics = _preflight_diagnostics()
    sent_chunks = 0
    last_chunk = failed_chunk = None
    for chunk_index, chunk in enumerate(delivery.chunks):
        chunk_started = time.monotonic()
        attributes = dict(message_key=item["message_key"], run_id=delivery.run_id, attempt=item["attempts"],
                          chunk_index=chunk_index)
        with tracing.span("rental.delivery", **attributes, outcome="unknown") as span:
            outcome, error, diagnostics = _send_delivery_chunk(
                delivery, chunk, sender, current, visibility_outcome, sent_chunks)
            if outcome == "delivered":
                sent_chunks += 1
            diagnostics["duration_ms"] = round((time.monotonic() - chunk_started) * 1000)
            attributes = dict(**attributes, **diagnostics)
            telemetry.event("rental.delivery.chunk", **attributes)
            last_chunk = (chunk_index, tracing.current_identity())
            if diagnostics.get("confirmed") is not True:
                failed_chunk = last_chunk
            _annotate_delivery_span(span, attributes, outcome=outcome)
        if outcome != "delivered":
            break
    return _DeliveryResult(outcome, error, diagnostics, sent_chunks, last_chunk, failed_chunk)


def _failed_chunk_fields(chunk: _ChunkLocation | None) -> dict:
    if chunk is None:
        return {}
    index, identity = chunk
    fields = {"failed_chunk_index": index}
    if identity:
        trace_id, span_id = identity
        if trace_id:
            fields["failed_chunk_trace_id"] = trace_id
        if span_id:
            fields["failed_chunk_span_id"] = span_id
    return fields


def _finish_delivery(store: RentalStore, delivery: _PreparedDelivery, result: _DeliveryResult,
                     clock: Callable, started: float) -> str:
    item = delivery.item
    key, token = item["message_key"], item["lease_token"]
    diagnostics = result.diagnostics
    with tracing.span("rental.delivery.commit", message_key=key, run_id=delivery.run_id, send_stage="outbox_commit"):
        # Keep the original queue position when handing over to the next tick.
        retry_after = item["run_after_utc"] if result.outcome == "retry" else None
        store.finish_delivery(key, token, result.outcome, error=result.error, retry_after=retry_after,
                              message_id=diagnostics.get("message_id"),
                              inline_hide=diagnostics.get("inline_hide") is True, now=_utc(clock()))
    with store.connect() as conn:
        persisted = conn.execute("SELECT state,last_error FROM delivery_outbox WHERE message_key=?", (key,)).fetchone()
    outcome, error = persisted["state"], persisted["last_error"]
    failed_chunk = result.failed_chunk
    if outcome != "delivered" and failed_chunk is None:
        failed_chunk = result.last_chunk
    if diagnostics["reason_code"] == "ok" and error:
        diagnostics.update(reason_code=error, send_stage="outbox_commit")
    diagnostics.pop("duration_ms", None)
    telemetry.event("rental.delivery.finished", outcome=outcome, reason=error or "ok",
                    message_key=key, run_id=delivery.run_id, attempt=item["attempts"],
                    sent_chunks=result.sent_chunks, **_failed_chunk_fields(failed_chunk), **diagnostics,
                    duration_ms=round((time.monotonic() - started) * 1000))
    return outcome


def deliver_one(store: RentalStore, *, sender: Callable, now: datetime,
                clock: Callable = lambda: datetime.now(UTC)) -> str | None:
    stamp = _utc(now)
    item = store.claim_delivery(now=stamp)
    if not item:
        return None
    started = time.monotonic()
    delivery = _prepare_delivery(store, item, now=now, stamp=stamp, clock=clock, started=started)
    if isinstance(delivery, str):
        return delivery
    result = _send_delivery(store, delivery, sender, clock)
    return _finish_delivery(store, delivery, result, clock, started)


def metadata_batch_stalled(row):
    if row["state"] != "failed":
        return False
    payload = json.loads(row["payload_json"])
    progress = payload.get("metadata_progress", {})
    if (row["last_error"] == "details_partial"
            and progress.get("failed", 0) == len(payload.get("http_410_errors", [])) > 0):
        return False  # Unavailable objects were isolated and the batch kept processing.
    return progress.get("resolved", 0) == 0



def rolling_search_health(conn, *, name, version, config, slots, created, now, prefix, group):
    """Track scheduled admission separately from coverage of the latest decisive search."""
    scheduled = {f"scheduled:{name}:{version}:{_utc(slot)}": slot
                 for slot in slots if slot <= now and _utc(slot) >= created}
    since = _utc(min(scheduled.values())) if scheduled else created
    # Stable sorting below preserves the latest control job first at equal timestamps.
    manual = {
        "search:" + row["job_key"]: datetime.fromisoformat(row["created_at_utc"].replace("Z", "+00:00"))
        for row in conn.execute(
            "SELECT job_key,created_at_utc FROM jobs WHERE kind='control' AND created_at_utc BETWEEN ? AND ? "
            "AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.expected_version')=? "
            "AND json_array_length(payload_json,'$.search_job_keys')>0 ORDER BY job_id DESC", (since, _utc(now), name, version))
    }
    candidates = scheduled | manual
    scheduled_complete = None
    coverage = None
    for key, slot in sorted(candidates.items(), key=lambda item: (item[1], item[0].startswith("search:")), reverse=True):
        result = group if prefix == key else search_group(
            conn, name=name, version=version, config=config, prefix=key, origin=slot)
        deadline = slot + timedelta(seconds=GROUP_WAIT_SECONDS_PER_STAY * len(result["stays"]))
        settled = result["jobs_terminal"] or now >= deadline
        if key in scheduled and scheduled_complete is None:
            admission_missed = now >= slot + timedelta(seconds=GRACE_SECONDS) and any(
                not month["job"] for month in result["stays"])
            if settled or admission_missed:
                scheduled_complete = all(month["job"] and (
                    month["job"]["state"] == "complete" or month["job"]["last_error"] == "sources_unavailable")
                    for month in result["stays"])
        if coverage is None and settled:
            coverage = (result, deadline)
        if scheduled_complete is not None and coverage is not None:
            break
    return scheduled_complete is not False, coverage


def settled_fixed_search(conn, *, name, version, slots, created, now):
    for slot in reversed(slots):
        if slot > now or _utc(slot) < created:
            continue
        key = f"scheduled:{name}:{version}:{_utc(slot)}"
        job = conn.execute("SELECT state,last_error,created_at_utc FROM jobs WHERE job_key=?", (key,)).fetchone()
        admitted_at = datetime.fromisoformat(job["created_at_utc"].replace("Z", "+00:00")) if job else slot
        if (job and job["state"] in {"complete", "failed"}) or now >= admitted_at + timedelta(seconds=GRACE_SECONDS):
            return slot, job is not None and (job["state"] == "complete" or job["last_error"] == "sources_unavailable")
    return None, True



def _delivery_timestamp(value: str) -> datetime | None:
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return stamp if stamp.tzinfo is not None else None


def _delivery_backlog(conn: sqlite3.Connection, profiles: dict, now: datetime) -> tuple[
    list[str], dict, dict, tuple[sqlite3.Row, datetime | None] | None
]:
    eligible, recent, historical = [], {}, {}
    recent_card = None
    cutoff = now - timedelta(hours=24)
    for row in conn.execute(
            "SELECT profile_id,profile_version,state,created_at_utc,updated_at_utc,"
            "state='ambiguous' AND json_extract(payload_json,'$.delivery_unit')='object' AS ambiguous_card,"
            "CASE WHEN json_extract(payload_json,'$.kind')='incident' THEN json_extract(payload_json,'$.source') END incident_source "
            "FROM delivery_outbox WHERE state IN ('pending','leased','ambiguous','failed')"):
        source = row["incident_source"]
        if source is not None and source not in profiles.get(row["profile_id"], {}).get("sources", {}):
            continue
        if row["state"] in {"pending", "leased"}:
            eligible.append(row["created_at_utc"])
            continue
        outcome_at = _delivery_timestamp(row["updated_at_utc"])
        is_historical = outcome_at is not None and outcome_at < cutoff
        bucket = historical if is_historical else recent
        bucket[row["state"]] = bucket.get(row["state"], 0) + 1
        if not is_historical and row["ambiguous_card"]:
            recent_card = row, outcome_at
    return eligible, recent, historical, recent_card


def _card_delivery_recovered(conn: sqlite3.Connection, row: sqlite3.Row, outcome_at: datetime | None, now: datetime) -> bool:
    if outcome_at is None:
        return False
    for (value,) in conn.execute(
            "SELECT updated_at_utc FROM delivery_outbox WHERE state='delivered' AND profile_id=? AND profile_version=? "
            "AND json_extract(payload_json,'$.delivery_unit')='object' "
            "AND json_extract(payload_json,'$.delivery_receipt.message_id') IS NOT NULL",
            (row["profile_id"], row["profile_version"])):
        sent_at = _delivery_timestamp(value)
        if sent_at is not None and outcome_at < sent_at <= now:
            return True
    return False


def _delivery_issue(conn: sqlite3.Connection, recent: dict, card: tuple[sqlite3.Row, datetime | None] | None,
                    now: datetime) -> dict:
    if recent == {"ambiguous": 1} and card is not None and _card_delivery_recovered(conn, *card, now):
        return {"id": "delivery", "level": "warn", "summary": "1 карточка не подтверждена, новые карточки доставляются",
                "outbox": recent}
    return {"id": "delivery", "level": "fail", "summary": "Доставка failed/ambiguous: нужна сверка", "outbox": recent}


def health(store: RentalStore, *, now: datetime) -> dict:
    stamp = _utc(now)
    issues, profiles = [], {}
    with store.connect() as conn:
        names = [row[0] for row in conn.execute("SELECT profile_id FROM profiles")]
        for name in names:
            version, config = store.active_profile(name)
            run = conn.execute("SELECT * FROM runs WHERE profile_id=? AND profile_version=? ORDER BY started_at_utc DESC LIMIT 1", (name, version)).fetchone()
            expected = connected_sources(config)
            coverage = {r["source"]: dict(r) for r in conn.execute("SELECT * FROM source_run_coverage WHERE run_id=?", (run["run_id"] if run else "",))}
            last_good = None
            if expected and "months_ahead" not in config:
                for candidate in conn.execute(
                        "SELECT run_id,status FROM runs WHERE profile_id=? AND profile_version=? "
                        "AND status IN ('complete','partial') ORDER BY started_at_utc DESC", (name, version)):
                    result = run_search_result(conn, candidate, expected)
                    if result["status"] == "complete" and result["finished_at_utc"]:
                        last_good = result["finished_at_utc"]
                        break
            slots = schedule_slots(config, now)
            next_slot = min((s for s in slots if s > now), default=None)
            sources = {s: {"status": coverage.get(s, {}).get("status", "unknown"),
                           "reason": coverage.get(s, {}).get("stop_reason"),
                           "last_success_at_utc": coverage.get(s, {}).get("last_success_at_utc"),
                           "received_count": coverage.get(s, {}).get("received_count", 0)} for s in expected}
            for source, data in sources.items():
                data.update(source_stages(conn, coverage.get(source, {})))
                data["last_success_at_utc"] = conn.execute("SELECT MAX(c.finished_at_utc) FROM source_run_coverage c JOIN runs r USING(run_id) WHERE r.profile_id=? AND r.profile_version=? AND c.source=? AND c.status='complete'",
                                                          (name, version, source)).fetchone()[0]
            completed = sum(s["search_coverage"]["status"] == "complete" for s in sources.values())
            state = "paused" if config.get("paused") else "active"
            profiles[name] = {"version": version, "state": state, "sources": sources, "complete_sources": completed,
                              "required_sources": len(expected), "last_good_at_utc": last_good,
                              "last_run": dict(run) if run else None,
                              "guests": config.get("guests"), "months_ahead": config.get("months_ahead"),
                              "next_run_at_utc": _utc(next_slot) if next_slot and state != "paused" else None}
            metadata = conn.execute("SELECT state,last_error,updated_at_utc,payload_json FROM jobs WHERE kind='airbnb_metadata' "
                "AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=? "
                "ORDER BY job_id DESC LIMIT 1", (name, version)).fetchone()
            metadata_payload = json.loads(metadata["payload_json"]) if metadata else {}
            profiles[name]["metadata"] = {"interval_hours": config.get("metadata_interval_hours", 2),
                "state": metadata["state"] if metadata else "not_run",
                "last_error": metadata["last_error"] if metadata else None,
                "updated_at_utc": metadata["updated_at_utc"] if metadata else None,
                "api_requests": metadata_payload.get("detail_api_requests", 0),
                "processed": metadata_payload.get("metadata_progress", {})}
            cooldown = None
            if config.get("mode") == "temporary":
                from .airbnb import metadata_429_recovery, metadata_cooldown_reason

                _, retry_at, recovery_listing = metadata_429_recovery(store, conn)
                _, backlog, last_batch = metadata_backlog(store, conn, name=name, config=config, now=now,
                                                          recovery_listing=recovery_listing)
                cooldown = metadata_cooldown_reason(store, stamp)
                backlog["next_batch_at_utc"] = metadata_next_batch(config, last_batch, retry_at)
                backlog["blocked_by"] = ("paused" if config.get("paused") else
                    "primary_work" if not metadata_idle(store, now) else
                    "provider_cooldown" if cooldown else
                    "empty" if not backlog["remaining"] else
                    "retry_wait" if not backlog["eligible"] else
                    "interval" if backlog["next_batch_at_utc"] and backlog["next_batch_at_utc"] > _utc(now) else "ready")
                profiles[name]["metadata"]["backlog"] = backlog
                terminal = conn.execute(
                    "SELECT state,last_error,payload_json,updated_at_utc FROM jobs WHERE kind='airbnb_metadata' "
                    "AND state IN ('complete','failed') "
                    "AND coalesce(last_error,'') NOT IN ('inactive_profile','metadata_slot_expired') "
                    "AND json_extract(payload_json,'$.profile_id')=? AND json_extract(payload_json,'$.profile_version')=? "
                    "ORDER BY job_id DESC LIMIT 2", (name, version),
                ).fetchall()
                if terminal:
                    latest = json.loads(terminal[0]["payload_json"])
                    profiles[name]["metadata"]["last_batch"] = dict(
                        updated_at_utc=terminal[0]["updated_at_utc"],
                        processed=latest.get("metadata_progress", {}),
                        http_410_count=len(latest.get("http_410_errors", [])))
                if state != "paused" and cooldown in {"http_403", "http_429"}:
                    issues.append({"id": f"metadata_{name}", "level": "warn",
                                   "summary": f"{name}: фон Airbnb приостановлен после HTTP {cooldown[-3:]}"})
                elif (state != "paused" and backlog["eligible"] and len(terminal) == 2
                      and all(metadata_batch_stalled(row) for row in terminal)):
                    issues.append({"id": f"metadata_{name}", "level": "warn",
                                   "summary": f"{name}: фон Airbnb два пакета подряд без уточнений из-за ошибок"})
            created = conn.execute("SELECT created_at_utc FROM profile_versions WHERE profile_id=? AND version=?",
                                   (name, version)).fetchone()[0]
            prefix, group = None, None
            if "months_ahead" in config:
                prefix, origin = current_search_group(conn, name=name, version=version, config=config, now=now)
                group = search_group(conn, name=name, version=version, config=config, prefix=prefix, origin=origin or now)
                for source, row in group["sources"].items():
                    row["last_success_at_utc"] = sources[source]["last_success_at_utc"]
                profiles[name].update({key: val for key, val in group.items()
                                       if key not in {"jobs_complete", "jobs_terminal", "has_jobs", "stays"}})
                profiles[name]["stays"] = [{key: val for key, val in month.items() if key not in {"job", "job_key"}}
                                           for month in group["stays"]]
            else:
                profiles[name]["stays"] = [{"stay": search_stays(config, now)[0], "last_run": dict(run) if run else None,
                                           "sources": {key: coverage[key] for key in expected if key in coverage}, "complete_sources": completed}]
            if state == "paused":
                continue
            if not expected:
                issues.append({"id": f"sources_{name}", "level": "warn",
                               "summary": f"{name}: нет подключённых источников поиска"})
                continue
            if group is not None:
                scheduled_complete, alert_group = rolling_search_health(
                    conn, name=name, version=version, config=config, slots=slots, created=created,
                    now=now, prefix=prefix, group=group)
            else:
                slot, scheduled_complete = settled_fixed_search(
                    conn, name=name, version=version, slots=slots, created=created, now=now)
            if not scheduled_complete:
                issues.append({"id": f"scheduled_{name}", "level": "fail", "summary": f"{name}: ожидаемый запуск не завершён успешно"})
            if group is not None:
                if alert_group is None:
                    continue
                settled_group, deadline = alert_group
                alert_stays, alert_sources = settled_group["stays"], settled_group["sources"]
                details_due = now > deadline
            else:
                latest = run if run and run["finished_at_utc"] else conn.execute(
                    "SELECT * FROM runs WHERE profile_id=? AND profile_version=? AND finished_at_utc IS NOT NULL "
                    "ORDER BY started_at_utc DESC LIMIT 1", (name, version)
                ).fetchone()
                if not latest and slot is None:
                    continue
                job = conn.execute("SELECT state,last_error FROM jobs WHERE job_id=?",
                                   (latest["run_id"].removeprefix("job-"),)).fetchone() if latest and latest["run_id"].startswith("job-") else None
                alert_stays = [{"stay": json.loads(latest["stay_json"]) if latest else search_stays(config, slot)[0],
                                "last_run": latest, "job": job, "sources": {}}]
                alert_sources = {source: source_stages(conn, {}) for source in expected}
                if latest:
                    for record in conn.execute("SELECT * FROM source_run_coverage WHERE run_id=?", (latest["run_id"],)):
                        source = record["source"]
                        if source not in alert_sources:
                            continue
                        alert_sources[source] = dict(record) | source_stages(conn, dict(record))
                        alert_stays[0]["sources"][source] = alert_sources[source]
                details_due = bool(latest and _utc(now - timedelta(seconds=GRACE_SECONDS)) > latest["started_at_utc"])
            problems = []
            for month in alert_stays:
                for source in alert_sources:
                    search = month["sources"].get(source, {}).get("search_coverage", {})
                    job = month.get("job")
                    run = month["last_run"]
                    if search.get("status") == "complete" and (job is None or job["state"] == "complete") and (
                            run is None or run["status"] != "failed"):
                        continue
                    reason = search.get("reason") if search.get("status") not in (None, "complete") else None
                    reason = reason or (job["last_error"] if job and job["state"] == "failed" else None)
                    if not reason and run and run["status"] == "failed":
                        reason = "ошибка запуска"
                    reason = {"Timeout": "тайм-аут", "time_limit": "тайм-аут",
                              "page_limit": "лимит страниц"}.get(reason, reason or "поиск не завершён")
                    date = month["stay"].get("checkin")
                    label = "Airbnb" if source == "airbnb" else source
                    problems.append(f"{label}{' · заезд ' + date if date else ''} · {reason}")
            if problems:
                issues.append({"id": f"sources_{name}", "level": "warn",
                               "summary": f"{name}: {'; '.join(problems)}"})
            missing_prices = []
            for month in alert_stays:
                run_id = month["sources"].get("airbnb", {}).get("run_id", "")
                if not run_id.startswith("job-"):
                    continue
                stats = conn.execute(
                    "SELECT json_extract(payload_json,'$.search_price.with_block'), "
                    "json_extract(payload_json,'$.search_price.parsed') "
                    "FROM jobs WHERE job_id=? AND kind='search' AND state='complete'",
                    (run_id.removeprefix("job-"),),
                ).fetchone()
                if stats and stats[0] and stats[1] == 0:
                    checkin = month["stay"].get("checkin")
                    missing_prices.append(f"{checkin} — 0/{stats[0]}" if checkin else f"0/{stats[0]}")
            if missing_prices:
                issues.append({"id": f"airbnb_price_{name}", "level": "warn",
                               "summary": f"{name}: поиск Airbnb не разобрал цены • {', '.join(missing_prices)}"})
            delayed_details = {"budget_deferred", "failed"} | ({"pending"} if details_due else set())
            details = alert_sources.get("airbnb", {}).get("details_status")
            if details in delayed_details:
                incomplete_stays = [month["stay"]["checkin"] for month in alert_stays
                    if month["stay"].get("checkin") and month["sources"].get("airbnb", {}).get("details_status") in delayed_details]
                period = f" • заезды {', '.join(incomplete_stays)}" if incomplete_stays else ""
                issues.append({"id": f"details_{name}", "level": "warn",
                               "summary": f"{name}: уточнение характеристик Airbnb {details}{period}"})
        states = {r[0]: r[1] for r in conn.execute("SELECT state,COUNT(*) FROM delivery_outbox GROUP BY state")}
        last_sent = conn.execute("SELECT MAX(updated_at_utc) FROM delivery_outbox WHERE state='delivered'").fetchone()[0]
        eligible, recent, historical, recent_card = _delivery_backlog(conn, profiles, now)
        if recent:
            issues.append(_delivery_issue(conn, recent, recent_card, now))
        oldest = min(eligible, default=None)
        age = (now - datetime.fromisoformat(oldest.replace("Z", "+00:00"))).total_seconds() if oldest else 0
        if age > GRACE_SECONDS:
            issues.append({"id": "outbox_overdue", "level": "fail", "summary": "Доставка просрочена"})
        jobs = {r[0]: r[1] for r in conn.execute("SELECT state,COUNT(*) FROM jobs WHERE kind='search' GROUP BY state")}
    if not names:
        issues.append({"id": "profiles", "level": "warn", "summary": "Профили отсутствуют"})
    counts = {level: sum(i["level"] == level for i in issues) for level in ("ok", "warn", "fail")}
    level = "fail" if counts["fail"] else "warn" if counts["warn"] else "ok"
    def brief(value):
        return value[5:16] + "Z" if value else "-"
    headline = "; ".join(f"{name}: {p['state']}, {p['complete_sources']}/{p['required_sources']} next={brief(p['next_run_at_utc'])} good={brief(p['last_good_at_utc'])}"
                         for name, p in profiles.items()) or "Профили отсутствуют"
    headline += f"; доставка={brief(last_sent)} очередь={len(eligible)}"
    if recent:
        headline += f" ambiguous={recent.get('ambiguous', 0)} failed={recent.get('failed', 0)}"
    return {"schema_version": 1, "service": "rental-watch", "generated_at_utc": stamp,
            "valid_for_seconds": 120, "level": level, "headline": headline, "issues": issues, "counts": counts,
            "profiles": profiles, "jobs": jobs, "outbox": states, "historical_delivery": historical, "oldest_delivery_age_seconds": max(0, age),
            "last_delivery_at_utc": last_sent, "storage": "ok", "worker": "up"}
