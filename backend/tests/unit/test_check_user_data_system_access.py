"""SEC-024/SEC-026: the user-data boundary check refuses system shortcuts."""

import importlib.util
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "check_user_data_system_access",
    Path(__file__).resolve().parents[2] / "scripts" / "check_user_data_system_access.py")
assert _SPEC and _SPEC.loader
gate = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(gate)


def _adapters(tmp_path, monkeypatch, source: str) -> None:
    tools = tmp_path / "app/modules/assistant/tools"
    tools.mkdir(parents=True)
    (tools / "reader.py").write_text(source)
    monkeypatch.setattr(gate, "ROOT", tmp_path)
    monkeypatch.setattr(gate, "USER_DATA_PATHS", (tools,))


def test_a_system_shortcut_in_a_user_data_adapter_fails(tmp_path, monkeypatch, capsys):
    _adapters(tmp_path, monkeypatch, "rows = await execute_system(sql)\n")
    assert gate.main() == 1
    assert "reader.py:1" in capsys.readouterr().out


def test_caller_scoped_code_passes(tmp_path, monkeypatch):
    _adapters(tmp_path, monkeypatch, "rows = await session.execute(sql)\n")
    assert gate.main() == 0


def test_the_marked_control_plane_line_is_allowed(tmp_path, monkeypatch):
    _adapters(tmp_path, monkeypatch,
              "conn = system_conn()  # lakespace-control-plane: catalog health probe\n")
    assert gate.main() == 0


def test_the_repository_is_clean():
    assert gate.main() == 0
