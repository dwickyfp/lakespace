"""Exercise restore preconditions and the operator report without a database."""

import json
import subprocess
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.core.metadata_bootstrap import LOGIN_ROLES
from scripts import verify_metadata_restore_drill as drill
from tests.integration import test_metadata_bootstrap as fixture

PRIVATE = "sensitive-row-value"
LOGIN_COUNT = len(LOGIN_ROLES)


@pytest.fixture
def run_drill(tmp_path, monkeypatch, capsys):
    dump = tmp_path / "metadata.dump"
    dump.write_bytes(b"fixture")
    (tmp_path / "before.json").write_text("{}")
    output = tmp_path / "report.json"
    monkeypatch.setattr(sys, "argv", [
        "drill", "--backup-dir", str(tmp_path), "--dump", dump.name,
        "--target-container", "disposable", "--output", str(output),
    ])

    def run(*, logins=LOGIN_COUNT, created=True, error=None, bad_digest=False):
        digest = PRIVATE if bad_digest else drill.sha256_file(dump)
        (tmp_path / "backup.json").write_text(json.dumps({"sha256": digest}))
        bootstrap = AsyncMock(return_value=SimpleNamespace(created=created, login_count=logins))

        @asynccontextmanager
        async def environment():
            config = SimpleNamespace(dsn="dbname=lakespace_control user=admin")
            yield SimpleNamespace(config=config, bootstrap=bootstrap)

        command = Mock(return_value=subprocess.CompletedProcess([], 1, stderr=PRIVATE),
                       side_effect=error)
        monkeypatch.setattr(fixture, "disposable_environment", environment)
        monkeypatch.setattr(drill.subprocess, "run", command)
        with pytest.raises(SystemExit) as result:
            drill.main()
        assert result.value.code == 1
        captured = capsys.readouterr()
        raw = output.read_text()
        assert PRIVATE not in raw + captured.out + captured.err
        report = json.loads(raw)
        assert report["result"] == "FAIL"
        return report, bootstrap, command

    return run


def test_current_login_set_reaches_restore_and_reports_only_exit_status(run_drill):
    report, _, command = run_drill()
    command.assert_called_once()
    assert command.call_args.kwargs["stderr"] == subprocess.DEVNULL
    assert command.call_args.kwargs["stdout"] == subprocess.DEVNULL
    assert report["steps"][1]["passed"]
    assert report["steps"][1]["expected_logins"] == LOGIN_COUNT
    assert report["steps"][-1]["returncode"] == 1
    assert not report["steps"][-1]["passed"]


@pytest.mark.parametrize("created, logins", [(False, LOGIN_COUNT), (True, LOGIN_COUNT - 1)])
def test_incomplete_or_existing_bootstrap_stops_before_restore(run_drill, created, logins):
    report, _, command = run_drill(created=created, logins=logins)
    command.assert_not_called()
    assert not report["steps"][-1]["passed"]
    assert report["steps"][-1]["logins"] == logins


def test_restore_exception_reports_type_and_location_without_values(run_drill):
    report, _, command = run_drill(error=OSError(PRIVATE))
    command.assert_called_once()
    assert report["error"] == "OSError"
    assert any(location.startswith("verify_metadata_restore_drill.py:")
               for location in report["error_at"])


def test_bad_digest_aborts_before_bootstrap_without_echoing_receipt(run_drill):
    report, bootstrap, command = run_drill(bad_digest=True)
    bootstrap.assert_not_awaited()
    command.assert_not_called()
    assert not report["steps"][0]["passed"]
