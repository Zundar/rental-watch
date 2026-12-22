"""Bounded OTLP signals to the existing loopback Collector; no domain payloads."""
from __future__ import annotations

import os
from contextlib import contextmanager
from pathlib import Path

_logger = None
_counters = {}

# Private originals never enter event attributes, checkpoints or shared exporters.

PRIVATE_DIAGNOSTIC_DIR = Path(os.environ.get("RENTAL_WATCH_DIAGNOSTICS", Path.home() / ".local/state/rental-watch/diagnostics"))
PRIVATE_RETENTION_SECONDS = 72 * 3600
PRIVATE_MAX_BYTES = 32 * 1024 * 1024
PRIVATE_MAX_RECORDS = 128


def provider_env():
    env = {k: v for k, v in os.environ.items() if not k.endswith(("_TOKEN", "_API_KEY"))}
    env["RENTAL_WATCH_DIAGNOSTICS"] = str(PRIVATE_DIAGNOSTIC_DIR.absolute())
    return env


def _diagnostic_name(name):
    return (len(name) == 37 and name.endswith(".diag")
            and all(c in "0123456789abcdef" for c in name[:32]))


@contextmanager
def _private_directory(*, create=False):
    """Open every path component without following links; serialize bounded retention/writes."""
    import os
    import stat
    import fcntl

    path = PRIVATE_DIAGNOSTIC_DIR
    if not path.is_absolute() or ".." in path.parts:
        raise OSError("unsafe diagnostic path")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:]:
            if create and part == path.name:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise OSError("unsafe diagnostic directory")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def _prune_private(fd, *, reserve=0):
    import os
    import stat
    import time

    records = []
    for name in os.listdir(fd):
        if not _diagnostic_name(name):
            continue
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600:
            raise OSError("unsafe diagnostic file")
        records.append((info.st_mtime, name, info.st_size))
    total, count = sum(row[2] for row in records), len(records)
    cutoff = time.time() - PRIVATE_RETENTION_SECONDS
    for modified, name, size in sorted(records):
        if modified <= cutoff or total + reserve > PRIVATE_MAX_BYTES or count + bool(reserve) > PRIVATE_MAX_RECORDS:
            os.unlink(name, dir_fd=fd)
            total -= size
            count -= 1


def prune_private_diagnostics():
    """Called by the existing worker tick; absent/unwritable storage is fail-open."""
    try:
        with _private_directory() as fd:
            _prune_private(fd)
    except Exception:
        pass


_PRIVATE_HEADER_VALUES = frozenset({
    "retry-after", "date", "content-type", "content-length", "server", "via", "age",
    "cache-control", "expires", "x-cache", "x-cache-hits", "x-served-by", "x-timer",
    "x-airbnb-request-id", "x-request-id",
})


def _private_response_headers(headers):
    """Bound client response headers; credentials and unknown values stay redacted."""
    import json
    import re

    result = {"response_headers_available": headers is not None,
              "response_headers_limited": False, "response_headers": []}
    if headers is None:
        return result
    size = 2  # JSON array brackets; separators are counted below.
    try:
        multi_items = getattr(headers, "multi_items", None)
        items = multi_items() if callable(multi_items) else headers.items()
        for index, (name, value) in enumerate(items):
            if index >= 64:
                result["response_headers_limited"] = True
                break
            if not isinstance(name, str) or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]{1,128}", name):
                result["response_headers_limited"] = True
                continue
            name = name.lower()
            if name not in _PRIVATE_HEADER_VALUES:
                value = "[REDACTED]"
            elif not isinstance(value, str):
                value = "[UNAVAILABLE]"
                result["response_headers_limited"] = True
            elif len(value) > 1024:
                value = value[:1024]
                result["response_headers_limited"] = True
            pair = [name, value]
            size += len(json.dumps(pair, ensure_ascii=True).encode("utf-8")) + (2 if result["response_headers"] else 0)
            if size > 16384:
                result["response_headers_limited"] = True
                break
            result["response_headers"].append(pair)
    except Exception:
        result.update(response_headers_available=False, response_headers_limited=True)
    return result


def save_private_diagnostic(exc, *, body=None, response_limited=False, fields=None, response_headers=None):
    """One binary record: private JSON header + newline + exact received body bytes."""
    import json
    import os
    import traceback
    import uuid

    name = None
    try:
        header = failure_fields(fields or {}) | {
            "response_available": body is not None,
            "response_limited": response_limited,
            "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
        }
        header.update(_private_response_headers(response_headers))
        encoded = (json.dumps(header, ensure_ascii=True) + "\n").encode("utf-8")
        size = len(encoded) + (len(body) if body is not None else 0)
        if size > PRIVATE_MAX_BYTES:
            return {"detail_status": "too_large"}
        with _private_directory(create=True) as directory:
            _prune_private(directory, reserve=size)
            name = uuid.uuid4().hex + ".diag"
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
            try:
                with os.fdopen(fd, "wb") as output:
                    os.fchmod(output.fileno(), 0o600)
                    output.write(encoded)
                    if body is not None:
                        output.write(body)
            except Exception:
                if name is not None:
                    os.unlink(name, dir_fd=directory)
                raise
        return {"detail_status": "saved", "diagnostic_id": name[:-5]}
    except Exception:
        return {"detail_status": "unavailable"}



# Closed fields cross subprocess boundaries; never serialize exception text/attributes.
_FAILURE_STAGES = {"unknown", "startup", "homepage", "search", "search_parse", "metadata", "metadata_parse",
                   "price", "price_parse", "search_process", "details_process", "checkpoint", "run", "storage",
                   "render", "preflight", "http", "provider_ack", "delivery", "tick"}
_ERROR_LOCATIONS = {"unknown", "airbnb.collect", "airbnb.collect_details", "airbnb.bounded_request",
                    "airbnb.fetch", "airbnb.fetch_details", "worker.tick", "worker.deliver_one",
                    "run_worker.send", "run_worker.main", "core.connect", "core.transaction", "core.migrate",
                    "core.start_run", "core.finish_run", "core.finish_job", "core.finish_delivery",
                    "core.ingest_pages", "core.prune_before", "core.build_digest"}


def failure_fields(value):
    """Project untrusted child data onto a finite diagnostic contract."""
    result = {"stage": "unknown", "error_type": "unknown"}
    try:
        if not isinstance(value, dict):
            return result
        for key, allowed in (("stage", _FAILURE_STAGES), ("error_location", _ERROR_LOCATIONS)):
            if isinstance(value.get(key), str) and value[key] in allowed:
                result[key] = value[key]
        import re
        error_type = value.get("error_type")
        if isinstance(error_type, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", error_type):
            result["error_type"] = error_type
        for key, low, high in (("duration_ms", 0, 86400000), ("http_status", 100, 599),
                               ("curl_code", 0, 999), ("sqlite_code", 0, 65535), ("os_code", -9999, 9999),
                               ("exit_code", -255, 255), ("error_line", 1, 10000), ("response_bytes", 0, 2 * 1024 * 1024), ("api_requests", 0, 40), ("request_limit", 1, 40)):
            number = value.get(key)
            if type(number) is int and low <= number <= high:
                result[key] = number
        if type(value.get("response_limited")) is bool:
            result["response_limited"] = value["response_limited"]
        if value.get("detail_status") in {"saved", "unavailable", "too_large"}:
            result["detail_status"] = value["detail_status"]
        identity = value.get("diagnostic_id")
        if isinstance(identity, str) and _diagnostic_name(identity + ".diag"):
            result["diagnostic_id"] = identity
        if "provider_error_code" in value:
            code = value["provider_error_code"]
            result["provider_error_code"] = code if type(code) is int and 0 <= code <= 65535 else "unknown"
        if value.get("stage") == "search":
            for key, allowed in (("search_variant", {"single", "C", "D", "E"}),
                                 ("search_room_type", {"any", "Private room", "Entire home/apt"})):
                if isinstance(value.get(key), str) and value[key] in allowed:
                    result[key] = value[key]
            for key, low, high in (("search_page", 1, 40), ("search_price_max", 0, 1000000),
                                   ("search_guests", 1, 6)):
                if type(value.get(key)) is int and low <= value[key] <= high:
                    result[key] = value[key]
            cursor = value.get("search_cursor_hash")
            if isinstance(cursor, str) and (cursor == "first" or
                    len(cursor) == 16 and all(c in "0123456789abcdef" for c in cursor)):
                result["search_cursor_hash"] = cursor
    except Exception:
        pass
    return result


def exception_fields(exc, *, stage):
    """Extract original types and numeric codes, never exception messages or frame locals."""
    from pathlib import Path
    fields = {"stage": stage, "error_type": type(exc).__name__}
    try:
        for field, attribute in (("sqlite_code", "sqlite_errorcode"), ("os_code", "errno"),
                                 ("exit_code", "returncode")):
            fields[field] = getattr(exc, attribute, None)
        if type(exc).__module__.startswith("curl_cffi"):
            code = getattr(exc, "code", None)
            if isinstance(code, int) and not isinstance(code, bool):
                fields["curl_code"] = int(code)
        root = Path(__file__).resolve().parent
        locations = {str(root / "airbnb.py"): "airbnb", str(root / "worker.py"): "worker", str(root / "core.py"): "core",
                     str(root / "runner.py"): "run_worker"}
        cursor = exc.__traceback__
        for _ in range(32):
            if cursor is None:
                break
            frame = cursor.tb_frame.f_code
            point = locations.get(frame.co_filename, "unknown") + "." + frame.co_name
            if point in _ERROR_LOCATIONS:
                fields.update(error_location=point, error_line=cursor.tb_lineno)
            cursor = cursor.tb_next
    except Exception:
        pass
    return failure_fields(fields)


def report_failure(value, **identity):
    """Use the existing logger and active trace; exporter failure stays fail-open."""
    try:
        fields = failure_fields(value)
        event("rental.failure", **fields, **identity)
    except Exception:
        return
    try:
        import python_trace
        python_trace.event("rental.failure", **fields, **identity)
    except Exception:
        pass


def start(snapshot, *, host=None):
    global _logger, _counters
    try:
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk._logs import LoggerProvider
        from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
        from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.metrics import Observation

        resource = Resource(attributes={"service.name": "rental-watch", **({"host.name": host} if host else {})})
        logs = LoggerProvider(resource=resource)
        logs.add_log_record_processor(BatchLogRecordProcessor(
            OTLPLogExporter(endpoint="http://127.0.0.1:4318/v1/logs", timeout=0.5),
            max_queue_size=64, max_export_batch_size=16, schedule_delay_millis=1000,
            export_timeout_millis=500))
        metrics = MeterProvider(resource=resource, metric_readers=[PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint="http://127.0.0.1:4318/v1/metrics", timeout=0.5),
            export_interval_millis=30000, export_timeout_millis=500)])
        meter = metrics.get_meter("rental-watch")
        _counters = {name: meter.create_counter(name) for name in (
            "rental_runs", "rental_source_errors", "rental_received",
            "rental_qualified", "rental_clarification", "rental_deliveries", "rental_digests")}
        meter.create_observable_gauge("rental_worker_up", callbacks=[lambda _: [Observation(1)]])
        meter.create_observable_gauge("rental_delivery_age_seconds", callbacks=[lambda _: [Observation(snapshot.get("oldest_delivery_age_seconds", 0))]])
        meter.create_observable_gauge("rental_outbox", callbacks=[lambda _: [Observation(snapshot.get("outbox", {}).get(state, 0), {"state": state})
                                                                          for state in ("pending", "leased", "ambiguous", "failed")]])
        meter.create_observable_gauge("rental_source_complete", callbacks=[lambda _: [Observation(int(data["status"] == "complete"), {"profile": profile, "source": source})
            for profile, data in snapshot.get("profiles", {}).items() for source, data in data["sources"].items()]])
        meter.create_observable_gauge("rental_search_jobs", callbacks=[lambda _: [Observation(snapshot.get("jobs", {}).get(state, 0), {"state": state})
                                                                               for state in ("pending", "leased", "complete", "failed")]])
        _logger = logs.get_logger("rental-watch")
        return _logger, (logs, metrics)
    except Exception:
        return None, ()


def emit(logger, snapshot, identity, duration):
    if logger is None:
        return
    try:
        logger.emit(body="rental.tick", attributes={
            "level": snapshot["level"], "duration_ms": round(duration * 1000),
            "pending": snapshot["outbox"].get("pending", 0),
            "ambiguous": snapshot["outbox"].get("ambiguous", 0),
            "trace_id": identity[0] if identity else "",
            "summary": snapshot["headline"],
        })
    except Exception:
        pass


def event(name, **attributes):
    """Execution events only: IDs/reasons stay in logs, finite fields in metrics."""
    try:
        import python_trace
        identity = python_trace.current_identity()
        if identity:
            attributes["trace_id"], attributes["span_id"] = identity
    except Exception:
        pass  # Structured logs do not depend on optional trace availability.
    try:
        if _logger is not None:
            _logger.emit(body=name, attributes=attributes)
        values, labels = {}, {}
        if name in {"rental.run.finished", "rental.run.failed"}:
            values = {"rental_runs": 1, "rental_qualified": attributes.get("qualified_count", 0),
                      "rental_clarification": attributes.get("clarification_count", 0)}
            labels = {"trigger": attributes["trigger"], "status": attributes["status"]}
        elif name == "rental.source.finished":
            values = {"rental_source_errors": attributes["error_count"],
                      "rental_received": attributes["received_count"]}
            labels = {"source": attributes["source"]}
        elif name == "rental.delivery.finished":
            values = {"rental_deliveries": 1}
            labels = {"outcome": attributes["outcome"]}
        elif name == "rental.digest.finished":
            values = {"rental_digests": 1}
            labels = {"digest_type": attributes["digest_type"], "digest_status": attributes["digest_status"]}
        for metric, value in values.items():
            if metric in _counters:
                _counters[metric].add(value, labels)
    except Exception:
        pass
