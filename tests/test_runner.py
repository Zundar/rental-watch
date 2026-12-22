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
