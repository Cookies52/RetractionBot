"""Exercise shell entry points with a fake interpreter and no wiki/DB access."""
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def fake_home(tmp_path):
    home = tmp_path / "home with spaces"
    work = home / "RetractionBot"
    python = work / "venv/bin/python"
    python.parent.mkdir(parents=True)
    python.write_text(
        '#!/bin/sh\n'
        'printf "%s|%s\\n" "$PWD" "$*" >> "$RETBOT_TEST_LOG"\n'
        'case "$2" in\n'
        '  *.find_retractions) exit "$IMPORT_STATUS";;\n'
        '  *.retraction_bot) exit "$BOT_STATUS";;\n'
        '  *) exit 99;;\n'
        'esac\n'
    )
    python.chmod(0o755)
    log = tmp_path / "calls"
    env = dict(os.environ, HOME=str(home), RETBOT_TEST_LOG=str(log),
               IMPORT_STATUS="0", BOT_STATUS="0")
    return home, work, log, env


def invoke(script, fake_home, **overrides):
    home, work, log, env = fake_home
    result = subprocess.run(["/bin/sh", str(ROOT / script)], cwd=home,
                            env={**env, **overrides}, capture_output=True,
                            text=True, timeout=10)
    return result.returncode, log.read_text().splitlines() if log.exists() else []


def test_combined_job_runs_import_before_bot(fake_home):
    _, work, _, _ = fake_home
    assert invoke("run_bot.sh", fake_home) == (0, [
        f"{work}|-m src.RetractionBot.find_retractions",
        f"{work}|-m src.RetractionBot.retraction_bot",
    ])


def test_combined_job_stops_on_import_failure(fake_home):
    _, work, _, _ = fake_home
    assert invoke("run_bot.sh", fake_home, IMPORT_STATUS="7") == (7, [
        f"{work}|-m src.RetractionBot.find_retractions",
    ])


def test_combined_job_propagates_bot_failure(fake_home):
    status, calls = invoke("run_bot.sh", fake_home, BOT_STATUS="9")
    assert status == 9
    assert len(calls) == 2


@pytest.mark.parametrize("status", ["0", "7"])
def test_import_only_job_propagates_status(fake_home, status):
    _, work, _, _ = fake_home
    assert invoke("find_retractions.sh", fake_home, IMPORT_STATUS=status) == (int(status), [
        f"{work}|-m src.RetractionBot.find_retractions",
    ])


@pytest.mark.parametrize("script", ["find_retractions.sh", "run_bot.sh"])
def test_missing_working_directory_stops_job(fake_home, script):
    home, _, _, _ = fake_home
    status, calls = invoke(script, fake_home, HOME=str(home / "nonexistent"))
    assert status != 0
    assert calls == []
