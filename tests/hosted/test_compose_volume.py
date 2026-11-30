"""HOST-02: compose mounts one named volume at the state directory."""

from __future__ import annotations

from pathlib import Path

import yaml

NAMED_VOLUME = "pumpgrok-state"


def _compose() -> dict:
    return yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))


def _desk_service() -> dict:
    return _compose()["services"]["pumpgrok"]


def test_compose_mounts_exactly_one_named_volume_for_state() -> None:
    volumes = _desk_service().get("volumes", [])
    assert volumes == [f"{NAMED_VOLUME}:/app/var"], volumes
    assert NAMED_VOLUME in _compose().get("volumes", {})


def test_no_host_bind_mount_for_state() -> None:
    for name, svc in _compose()["services"].items():
        for entry in svc.get("volumes", []):
            source = str(entry).split(":", 1)[0]
            assert not source.startswith((".", "/")), (name, entry)


def test_no_hosted_run_until_hard07() -> None:
    # The default service is paper, not live. The fixture loop stays available
    # on the replay profile.
    text = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "tests/fixtures/replay/smoke" in text
    assert "--serve" in text
    assert "--live-paper" in text
    assert "--mode live" not in text
