"""Compose default is continuous live-data paper. The fixture loop is opt-in.

The default desk service runs `run --mode paper --live-paper` and writes
source=paper. The bundled fixture command lives only on the replay profile.
Live trading is not the compose command.
"""

from __future__ import annotations

from pathlib import Path

import yaml

FIXTURE = "tests/fixtures/replay/smoke"

_services = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))["services"]


def _command(name: str) -> str:
    return " ".join(str(x) for x in _services[name].get("command", []))


def test_default_desk_runs_live_paper() -> None:
    command = _command("pumpgrok")
    assert "--live-paper" in command
    assert "--mode paper" in command
    assert "--replay" not in command
    assert "--mode live" not in command


def test_fixture_loop_is_not_the_default() -> None:
    command = _command("pumpgrok")
    assert FIXTURE not in command


def test_live_paper_gated_on_od04_review() -> None:
    env = _services["pumpgrok"].get("environment", {})
    assert env.get("PUMPGROK_OD04_PROBE_REVIEW") != "approved"


def test_fixture_only_under_replay_profile() -> None:
    replay = _services.get("pumpgrok-replay")
    assert replay is not None
    assert "replay" in replay["profiles"]
    command = " ".join(str(x) for x in replay["command"])
    assert "--replay" in command
    assert FIXTURE in command


def test_gateway_has_no_fixture_command() -> None:
    assert "command" not in _services["desk-gateway"]
