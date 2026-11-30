"""A live-paper tick that raises must not kill the desk.

Risk refusals stay inside the seat. This covers an unexpected tick error and
the line-buffered log setup. No network.
"""

from __future__ import annotations

import logging
import sys

import pytest

from pumpgrok.ledger.store import LedgerInconsistent
from pumpgrok.logging.json import setup_logging
from pumpgrok.supervisor.continuous_paper import run_guarded_ticks


class _Calls:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.calls = 0

    async def tick(self) -> None:
        self.calls += 1
        if self.calls <= self.failures:
            raise RuntimeError("boom")

    async def sleep(self, seconds: float) -> None:
        del seconds


async def test_a_failing_tick_is_logged_and_the_desk_continues(
    caplog: pytest.LogCaptureFixture,
) -> None:
    desk = _Calls(failures=1)
    with caplog.at_level(logging.WARNING):
        code = await run_guarded_ticks(desk.tick, desk.sleep, once=False, max_ticks=2)
    assert code == 0
    assert desk.calls == 2
    assert any("desk continues" in record.message for record in caplog.records)


async def test_a_corrupt_ledger_halts_instead_of_continuing() -> None:
    class _Bad:
        async def tick(self) -> None:
            raise LedgerInconsistent("chain broke")

        async def sleep(self, seconds: float) -> None:
            del seconds

    code = await run_guarded_ticks(_Bad().tick, _Bad().sleep, once=False, max_ticks=5)
    assert code == 1


def test_logging_setup_line_buffers_stdio(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    class _Stream:
        def reconfigure(self, **kwargs: object) -> None:
            seen.update(kwargs)

        def write(self, data: str) -> int:
            return len(data)

        def flush(self) -> None:
            return None

    stream = _Stream()
    monkeypatch.setattr(sys, "stdout", stream)
    monkeypatch.setattr(sys, "stderr", stream)
    setup_logging(mode="paper", profile="paper", stream=stream)
    assert seen.get("line_buffering") is True
