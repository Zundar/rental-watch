import json
import os
from pathlib import Path
import subprocess
import sys

from rental_watch import RentalStore


def test_paused_start_and_restart(tmp_path):
    profile = tmp_path / "profile.json"
    settings = json.loads(Path("profile.example.json").read_text())
    assert settings["paused"]
    store = RentalStore(tmp_path / "rental_watch.sqlite3")
    for version, budget in [(1, "1200"), (1, "1200"), (2, "950")]:
        settings["budget_usd"] = budget
        profile.write_text(json.dumps(settings))
        subprocess.run([sys.executable, "-m", "rental_watch.runner", "--once",
                        "--profile", str(profile), "--state", str(tmp_path)],
                       env={**os.environ, "RENTAL_WATCH_DELIVERY_ENABLED": "false"}, check=True, cwd=tmp_path)
        assert store.active_profile("temporary") == (version, settings)
        health = json.loads((tmp_path / "health.json").read_text())
        assert health["profiles"]["temporary"]["state"] == "paused"
        assert not health["delivery_enabled"]


def test_child_diagnostics_and_relative_database(tmp_path, monkeypatch):
    from rental_watch import airbnb, telemetry
    monkeypatch.chdir(tmp_path)
    root = tmp_path / "private"
    monkeypatch.setattr(telemetry, "PRIVATE_DIAGNOSTIC_DIR", root)
    monkeypatch.setenv("RENTAL_WATCH_TELEGRAM_BOT_TOKEN", "synthetic")
    real = subprocess.run
    calls = []

    def offline(args, *, cwd, env, input, **kwargs):
        assert "RENTAL_WATCH_TELEGRAM_BOT_TOKEN" not in env
        data = json.loads(input)
        if "details" in args:
            assert data["_details_counter_db"] == str(tmp_path / "state" / "test.sqlite3")
        calls.append(args)
        code = """from rental_watch.telemetry import save_private_diagnostic
assert save_private_diagnostic(ValueError("synthetic"), body=b"fixture")["detail_status"] == "saved"
"""
        return real([sys.executable, "-c", code], cwd=cwd, env=env, check=True)

    monkeypatch.setattr(subprocess, "run", offline)
    airbnb.fetch({"checkin": "2099-01-01", "checkout": "2099-02-01", "guests": 1})
    airbnb.fetch_details({"_details_counter_db": "state/test.sqlite3"})
    assert len(calls) == 2
    files = list(root.glob("*.diag"))
    assert len(files) == 2
    for file in files:
        os.utime(file, (1, 1))
    telemetry.prune_private_diagnostics()
    assert not list(root.iterdir())


def test_restart_between_stays_cancels_only_stale_pending_members(tmp_path):
    from datetime import UTC, datetime
    from rental_watch.worker import tick
    db = tmp_path / "test.sqlite3"
    store = RentalStore(db)
    store.migrate()
    config = json.loads(Path("profile.example.json").read_text())
    store.save_profile("temporary", config | {"paused": False})
    payload = {"digest_group_key": "scheduled:temporary:1:2030-01-01T12:00:00Z"}
    for status in ("pending", "leased", "ambiguous"):
        key = store.enqueue_delivery("temporary", 1, payload, batch_key=status)
        with store.transaction() as conn:
            conn.execute("UPDATE delivery_outbox SET state=? WHERE message_key=?", (status, key))
    store.save_profile("temporary", config)
    store.enqueue_delivery("temporary", 2, payload, batch_key="current")
    tick(RentalStore(db), now=datetime.now(UTC), delivery_enabled=False)
    with store.connect() as conn:
        rows = conn.execute("SELECT profile_version,state,last_error FROM delivery_outbox")
        assert sorted(map(tuple, rows)) == [(1, "ambiguous", None), (1, "cancelled", "stale_profile_version"),
                                           (1, "leased", None), (2, "pending", None)]
