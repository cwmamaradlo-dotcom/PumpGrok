"""Interleaved multi-mint ticks still produce a paper entry or a journaled reason.

A global watermark used to drop any tick older than the last accepted tick of
any mint. Sockets interleave, so a breakout on one mint arrived behind another
mint's later stamp and was discarded with no log, no order and no journal row.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest

from pumpgrok.core.ids import IdFactory
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed.transport import FeedGate
from pumpgrok.events.bus import EventBus
from pumpgrok.events.constants import P1_LANE_CAP
from pumpgrok.events.models import Event, EventKind
from pumpgrok.execution.paper_factory import build_paper_adapter, verify_replay
from pumpgrok.ledger.autonomy import autonomy_rows
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.replay.fixtures import event_epoch, load_dataset
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.engine import RiskEngine
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.strategies.liquidity import signal_floor_lamports
from pumpgrok.strategies.momentum_breakout import MomentumBreakoutStrategy
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor import live_paper
from pumpgrok.supervisor.continuous_paper import PaperSession
from pumpgrok.supervisor.live_paper import _dead_letter
from pumpgrok.tools import ensure_paper_genesis

_SMOKE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "replay" / "smoke"
_MINT = "SmokeMintAAAA1111111111111111111111111111111"
_OTHER = "OtherMintBBBB2222222222222222222222222222222"


def _session(tmp_path: Path) -> tuple[PaperSession, FixtureClock, LedgerStore]:
    dataset = load_dataset(_SMOKE)
    clock = FixtureClock(event_epoch(dataset.events[0]))
    verified = verify_replay(_SMOKE, clock)
    store = LedgerStore(str(tmp_path / "var" / "ledger.sqlite"))
    budget = RiskBudget()
    ensure_paper_genesis(store, budget)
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
        strategies={"momentum_breakout": MomentumBreakoutStrategy({"breakout_bps": 500})},
        seed=4,
    )
    return session, clock, store


def _trade(index: int) -> Event:
    return Event(
        kind=EventKind.trade,
        entity_id=f"mint-{index}",
        payload={"n": index},
        occurred_at=f"2026-01-01T00:00:{index % 60:02d}.{index:06d}Z",
    )


async def test_interleaved_mints_enter_or_journal_the_reason(tmp_path: Path) -> None:
    session, _clock, store = _session(tmp_path)
    # Other mint's later stamp lands before the smoke mint's breakout. A global
    # watermark drops the breakout. Per-mint ordering keeps it.
    # Curve SOL is far above the risk floor so the breakout is allowed to signal.
    deep = 1_000_000_000
    session.push(Tick(ts=10.0, mint=_MINT, price_lamports=1_000_000, sol_lamports=deep))
    session.push(Tick(ts=30.0, mint=_OTHER, price_lamports=1_000_000, sol_lamports=deep))
    session.push(Tick(ts=20.0, mint=_MINT, price_lamports=1_600_000, sol_lamports=deep))
    session.push(Tick(ts=40.0, mint=_OTHER, price_lamports=1_600_000, sol_lamports=deep))
    session.push(Tick(ts=5.0, mint=_MINT, price_lamports=5_000_000, sol_lamports=deep))
    await session.tick()
    rows = [dict(row) for row in store.read(limit=None)]
    assert {str(row["source"]) for row in rows} == {"paper"}
    fills = [
        row for row in rows if row["type"] == "FillRecorded" and _MINT in json.dumps(row["payload"])
    ]
    notes = [
        row for row in rows if row["type"] == "JournalNote" and _OTHER in json.dumps(row["payload"])
    ]
    assert fills, "smoke mint breakout produced no paper fill"
    assert all(row["source"] == "paper" for row in fills)
    assert notes, "other mint breakout produced no journaled reason"
    text = json.dumps(notes[-1]["payload"])
    assert "signal not entered" in text
    assert session.dropped_ticks == 1
    store.close()


async def test_started_bus_drains_trades_when_the_loop_yields() -> None:
    """A started bus delivers trades once the publisher yields, as the socket wait does."""

    def _boom(event: Event) -> None:
        raise RuntimeError(f"live-data paper root has no dead-letter sink for {event.kind}")

    seen = 0

    async def _handler(event: Event) -> None:
        nonlocal seen
        del event
        seen += 1

    bus = EventBus(clock=FixtureClock(0.0), handler=_handler, dlq=_boom)
    await bus.start()
    try:
        count = 40
        for index in range(count):
            await bus.publish(_trade(index))
            await asyncio.sleep(0)
    finally:
        await bus.shutdown()
    assert seen == count


async def test_full_lane_is_logged_and_does_not_raise(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The live flood: a tight burst fills the lane. The desk counts that and continues."""
    live_paper._dlq_counts.clear()
    bus = EventBus(
        clock=FixtureClock(0.0),
        handler=_accept,
        dlq=_dead_letter,
    )
    await bus.start()
    with caplog.at_level(logging.WARNING):
        try:
            for index in range(P1_LANE_CAP + 3):
                await bus.publish(_trade(index))
        finally:
            await bus.shutdown()
    assert live_paper._dlq_counts.get("trade", 0) >= 1
    assert any("live paper bus dropped trade" in record.message for record in caplog.records)


async def _accept(event: Event) -> None:
    del event


async def test_thin_breakout_waits_then_fills_above_the_floor(tmp_path: Path) -> None:
    session, clock, store = _session(tmp_path)
    multiple = int(session._budget.liquidity_floor_multiple)
    size = int(session._risk._limits.min_trade_lamports)
    floor = signal_floor_lamports(multiple, size)
    assert floor == multiple * size
    held = {"sol": floor - 1}

    def reserves(mint: str) -> tuple[int, int] | None:
        if mint == _MINT:
            return (held["sol"], 10**15)
        return None

    session._risk._get_reserves = reserves
    session.push(Tick(ts=10.0, mint=_MINT, price_lamports=1_000_000, sol_lamports=held["sol"]))
    session.push(Tick(ts=20.0, mint=_MINT, price_lamports=1_600_000, sol_lamports=held["sol"]))
    await session.tick()
    early = [dict(row) for row in store.read(limit=None)]
    assert not any(row["type"] in {"OrderPlaced", "OrderRejected", "FillRecorded"} for row in early)
    assert session.waiting_for_liquidity >= 1
    assert _MINT not in session._strategies["momentum_breakout"]._fired
    waiting_notes = [
        row
        for row in early
        if row["type"] == "JournalNote" and "waiting_for_liquidity" in json.dumps(row["payload"])
    ]
    assert waiting_notes == []
    held["sol"] = floor
    clock.advance_to(clock.now() + 21.0)
    session.push(Tick(ts=30.0, mint=_MINT, price_lamports=1_600_000, sol_lamports=floor))
    await session.tick()
    rows = [dict(row) for row in store.read(limit=None)]
    fills = [row for row in rows if row["type"] == "FillRecorded"]
    assert fills
    assert all(row["source"] == "paper" for row in fills)
    assert not any(
        row["type"] == "OrderRejected" and "below_liquidity_floor" in json.dumps(row["payload"])
        for row in rows
    )
    store.close()


async def test_entries_pause_while_the_feed_is_down_and_resume(tmp_path: Path) -> None:
    session, clock, store = _session(tmp_path)
    gate = FeedGate()
    held = {"reason": "pumpportal disconnected"}
    gate.bind(lambda: held["reason"], lambda: "")
    session._feed_gate = gate
    deep = 1_000_000_000
    session.push(Tick(ts=10.0, mint=_MINT, price_lamports=1_000_000, sol_lamports=deep))
    session.push(Tick(ts=20.0, mint=_MINT, price_lamports=1_600_000, sol_lamports=deep))
    await session.tick()
    paused = [dict(row) for row in store.read(types=["JournalNote"], limit=None)]
    assert any(
        "entries paused: pumpportal disconnected" in json.dumps(row["payload"]) for row in paused
    )
    assert all(row["source"] == "paper" for row in paused)
    assert not any(row["type"] == "FillRecorded" for row in store.read(limit=None))
    held["reason"] = None  # type: ignore[assignment]
    clock.advance_to(clock.now() + 21.0)
    await session.tick()
    rows = [dict(row) for row in store.read(limit=None)]
    notes = [row for row in rows if row["type"] == "JournalNote"]
    assert any("entries resumed" in json.dumps(row["payload"]) for row in notes)
    fills = [row for row in rows if row["type"] == "FillRecorded"]
    assert fills
    assert all(row["source"] == "paper" for row in fills)
    store.close()
