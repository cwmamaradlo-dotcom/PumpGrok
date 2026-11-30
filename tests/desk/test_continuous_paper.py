"""Continuous paper session writes source=paper fills the live gate counts.

The price source is the verified smoke fixture (no network). The session is
the same desk the live command runs: supervisor, risk, strategy, intent
router, paper adapter and exit rules. Ledger rows are source=paper, so the
live gate's paper-day and closed-trade counters include them. Live mode is
still refused.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from pumpgrok.cli import main
from pumpgrok.config.settings import ExitsSettings
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.manifests import EXPECTED_SEAT_IDS
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.execution.live.live_gate import _paper_window
from pumpgrok.execution.paper_factory import build_paper_adapter, verify_replay
from pumpgrok.ledger.autonomy import autonomy_rows
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.replay.fixtures import event_epoch, load_dataset
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.engine import RiskEngine
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor.continuous_paper import PaperSession, paper_stamp
from pumpgrok.tools import ensure_paper_genesis

_SMOKE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "replay" / "smoke"
_MINT = "SmokeMintAAAA1111111111111111111111111111111"
_SIZE = 20_000_000


class _OneBuy:
    """Emits one buy large enough for the engine minimum, then stays quiet."""

    def __init__(self) -> None:
        self._fired = False

    def on_tick(self, tick: object) -> None:
        del tick

    def decide(self, context: StrategyContext) -> Intent | None:
        if self._fired or not context.tape:
            return None
        self._fired = True
        tick = context.tape[-1]
        return Intent(
            strategy_id="momentum_breakout",
            side="buy",
            mint=str(tick.mint),
            size_lamports=_SIZE,
            reason="test buy",
        )


def _session(tmp_path: Path, *, autonomous: bool) -> tuple[PaperSession, FixtureClock, LedgerStore]:
    dataset = load_dataset(_SMOKE)
    clock = FixtureClock(event_epoch(dataset.events[0]))
    verified = verify_replay(_SMOKE, clock)
    ledger = tmp_path / "var" / "ledger.sqlite"
    store = LedgerStore(str(ledger))
    budget = RiskBudget()
    ensure_paper_genesis(store, budget)
    if autonomous:
        for row in autonomy_rows(
            "autonomous-paper",
            "human:operator",
            previous="manual-ticket",
            ts_utc=format_ts_utc(clock.now()),
            source="paper",
            correlation_id="desk",
        ):
            store.append(**row)
    risk = RiskEngine(
        store=store,
        budget=budget,
        ids=IdFactory(clock, make_rng(1)),
        clock=clock,
        limits=EngineLimits(),
        mode="paper",
        autonomy="manual-ticket",
        killswitch_path=tmp_path / "desk" / "KILLSWITCH",
        env={},
        get_reserves=verified.curves.reserves,
    )
    adapter = build_paper_adapter(
        SimpleNamespace(risk=budget, limits=EngineLimits()),
        store=store,
        risk=risk,
        ids=IdFactory(clock, make_rng(2)),
        clock=clock,
        rng=make_rng(3),
        replay=verified,
        source="replay",
        p_drop=0.0,
    )
    session = PaperSession(
        store=store,
        clock=clock,
        adapter=adapter,
        risk=risk,
        curves=verified.curves,
        budget=budget,
        exits=ExitsSettings(
            stop_loss_pct=0.0,
            take_profit_pct=0.0,
            trailing_stop_pct=0.0,
            max_hold_seconds=1.0,
            stop_loss_poll_seconds=0.0,
        ),
        strategies={"momentum_breakout": _OneBuy()},
        seat_cadences=dict.fromkeys(EXPECTED_SEAT_IDS, 30.0),
        seed=4,
    )
    return session, clock, store


def _rows(store: LedgerStore) -> list[dict[str, object]]:
    return [dict(row) for row in store.read(limit=None)]


async def test_autonomous_session_writes_source_paper_fills(tmp_path: Path) -> None:
    session, clock, store = _session(tmp_path, autonomous=True)
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    clock.advance_to(clock.now() + 31.0)
    await session.tick()
    rows = _rows(store)
    sources = {str(row["source"]) for row in rows}
    assert sources == {"paper"}
    types = [str(row["type"]) for row in rows]
    assert "FillRecorded" in types
    assert "PositionClosed" in types
    closed = [row for row in rows if row["type"] == "PositionClosed"]
    assert closed
    assert all(row["source"] == "paper" for row in closed)
    window = _paper_window(tmp_path, "2026-01-15T00:00:00Z")
    assert window[0] is True
    assert "14 of 14 days" in window[1]
    assert window[2] is False
    assert "closed 1" in window[3]
    store.close()


async def test_manual_ticket_journals_and_does_not_fill(tmp_path: Path) -> None:
    session, clock, store = _session(tmp_path, autonomous=False)
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    rows = _rows(store)
    assert all(row["source"] == "paper" for row in rows)
    assert not any(row["type"] == "FillRecorded" for row in rows)
    notes = [row for row in rows if row["type"] == "JournalNote"]
    assert notes
    text = json.dumps(notes[-1]["payload"])
    assert "below autonomous-paper" in text
    store.close()


def test_run_mode_live_still_exits_3() -> None:
    assert main(["run", "--mode", "live", "--live-paper"]) == 3
    assert main(["run", "--mode", "live"]) == 3


def test_paper_stamp_is_utc(tmp_path: Path) -> None:
    del tmp_path
    clock = FixtureClock(0.0)
    assert paper_stamp(clock).endswith("Z")
