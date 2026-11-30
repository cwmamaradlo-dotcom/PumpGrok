"""Paper entries on a decoded live curve, without marking the layout VERIFIED.

The curve is a fixture observation shaped like a live RPC read (source rpc,
positive reserves). No network call is made. A paper round trip writes
source=paper entry and exit rows stamped layout_status=decoded_pending_review.
Replay rows still refuse the live-gate window. OD-04 pending still refuses
run --mode live.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from pumpgrok.cli import main
from pumpgrok.config.settings import ExitsSettings
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.manifests import EXPECTED_SEAT_IDS
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed.events import CurveObservation
from pumpgrok.datafeed.price import LivePriceSource
from pumpgrok.events.sources import SourceSupervisor
from pumpgrok.execution.live.live_gate import _paper_window
from pumpgrok.execution.paper_factory import build_paper_adapter
from pumpgrok.ledger.autonomy import autonomy_rows
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.engine import RiskEngine
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor.continuous_paper import PaperSession, _LiveCurves
from pumpgrok.tools import ensure_paper_genesis
from pumpgrok.tools.onchain import curve_layout
from pumpgrok.tools.onchain.curve_layout import (
    LAYOUT_STATUS,
    CurveProvenance,
    buy_curve_refusal,
    paper_pending_layout_allowed,
    rpc_curve_price_allowed,
)

_MINT = "PaperMintRPC11111111111111111111111111111111"
_S = 42_000_000_000
_T = 766_428_571_428_571
_SIZE = 20_000_000
_START = 1_795_219_200.0


class _OneBuy:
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
            reason="pending-layout test buy",
        )


def _prices(tmp_path: Path, clock: FixtureClock) -> LivePriceSource:
    health = SourceSupervisor(clock, make_rng(1), path=tmp_path / "cursor.sqlite")
    health.note_frame()
    prices = LivePriceSource(clock=clock, health=health, max_age_s=1_000.0, max_observations=4)
    prices.observe(
        CurveObservation(
            mint=_MINT,
            ts_utc=format_ts_utc(clock.now()),
            s_lamports=_S,
            t_units=_T,
            complete=False,
            source="rpc",
        )
    )
    return prices


def _wired(
    tmp_path: Path, *, kill: bool = False
) -> tuple[PaperSession, FixtureClock, LedgerStore, LivePriceSource]:
    clock = FixtureClock(_START)
    prices = _prices(tmp_path, clock)
    ledger = tmp_path / "var" / "ledger.sqlite"
    store = LedgerStore(str(ledger))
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
    latch = tmp_path / "desk" / "KILLSWITCH"
    if kill:
        latch.parent.mkdir(parents=True, exist_ok=True)
        latch.write_text("KILL\n", encoding="utf-8")
    reserves = {_MINT: (_S, _T)}
    risk = RiskEngine(
        store=store,
        budget=budget,
        ids=IdFactory(clock, make_rng(2)),
        clock=clock,
        autonomy="autonomous-paper",
        killswitch_path=latch,
        env={},
        get_reserves=reserves.get,
    )
    adapter = build_paper_adapter(
        SimpleNamespace(risk=budget),
        store=store,
        risk=risk,
        ids=IdFactory(clock, make_rng(3)),
        clock=clock,
        rng=make_rng(4),
        live_source=prices,
        source="paper",
        p_drop=0.0,
    )
    session = PaperSession(
        store=store,
        clock=clock,
        adapter=adapter,
        risk=risk,
        curves=_LiveCurves(prices),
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
        seed=5,
    )
    return session, clock, store, prices


def _rows(store: LedgerStore) -> list[dict[str, object]]:
    return [dict(row) for row in store.read(limit=None)]


async def test_paper_round_trip_on_live_shaped_rpc_curve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(curve_layout, "LAYOUT_STATUS", "ASSUMED")
    session, clock, store, _prices_src = _wired(tmp_path)
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    clock.advance_to(clock.now() + 31.0)
    await session.tick()
    rows = _rows(store)
    assert {str(row["source"]) for row in rows} == {"paper"}
    fills = [row for row in rows if row["type"] == "FillRecorded"]
    sides = [str(row["payload"]["side"]) for row in fills if isinstance(row["payload"], dict)]
    assert "buy" in sides
    assert "sell" in sides
    assert any(row["type"] == "PositionClosed" for row in rows)
    buy = next(
        row
        for row in fills
        if isinstance(row["payload"], dict) and row["payload"].get("side") == "buy"
    )
    assert isinstance(buy["payload"], dict)
    assert buy["payload"]["layout_status"] == "decoded_pending_review"
    notes = [
        row["payload"]
        for row in rows
        if row["type"] == "JournalNote" and isinstance(row["payload"], dict)
    ]
    assert any(
        "layout_status=decoded_pending_review" in str(note.get("text", "")) for note in notes
    )
    assert curve_layout.LAYOUT_STATUS == "ASSUMED"
    assert rpc_curve_price_allowed(curve_source="rpc", provenance=CurveProvenance.LIVE_RPC) is False
    window = _paper_window(tmp_path, "2026-11-21T00:00:00Z")
    assert "replay" not in window[1]
    assert "closed 1" in window[3]
    store.close()


async def test_kill_switch_still_refuses_the_pending_layout_entry(tmp_path: Path) -> None:
    session, clock, store, _prices_src = _wired(tmp_path, kill=True)
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    rows = _rows(store)
    assert not any(row["type"] == "FillRecorded" for row in rows)
    store.close()


def test_pending_allowance_is_paper_only_and_rejects_a_bad_price() -> None:
    good = Decimal(_S) / Decimal(_T)
    assert (
        paper_pending_layout_allowed(
            curve_source="rpc",
            provenance=CurveProvenance.LIVE_RPC,
            ledger_source="paper",
            price=good,
        )
        is True
    )
    for price in (None, Decimal(0), Decimal(-1), Decimal("NaN")):
        assert (
            paper_pending_layout_allowed(
                curve_source="rpc",
                provenance=CurveProvenance.LIVE_RPC,
                ledger_source="paper",
                price=price,
            )
            is False
        )
    assert (
        paper_pending_layout_allowed(
            curve_source="rpc",
            provenance=CurveProvenance.LIVE_RPC,
            ledger_source="replay",
            price=good,
        )
        is False
    )
    assert LAYOUT_STATUS == "VERIFIED"


def test_replay_row_never_counts(tmp_path: Path) -> None:
    store = LedgerStore(str(tmp_path / "var" / "ledger.sqlite"))
    try:
        store.append(
            ts_utc="2026-01-01T00:00:00Z",
            source="replay",
            correlation_id="replay-row",
            idempotency_key="replay-row-1",
            type="JournalNote",
            payload={
                "source": "replay",
                "seat": "desk",
                "note_kind": "note",
                "text": "replay does not count",
                "refs": [],
            },
        )
        days_met, days_reason, perf_met, perf_reason = _paper_window(
            tmp_path, "2026-01-15T00:00:00Z"
        )
        assert days_met is False and perf_met is False
        assert "replay" in days_reason
        assert "replay" in perf_reason
    finally:
        store.close()


def test_live_run_still_exits_3_while_od04_is_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PUMPGROK_OD04_PROBE_REVIEW", raising=False)
    monkeypatch.delenv("PUMPGROK_LIVE_ENABLE", raising=False)
    code = main(["run", "--mode", "live", "--live-paper"])
    assert code == 3


def test_zero_reserves_are_refused_and_the_reason_is_explicit() -> None:
    reason = buy_curve_refusal(
        curve_source="rpc",
        provenance=CurveProvenance.LIVE_RPC,
        ledger_source="paper",
        s_lamports=0,
        t_units=_T,
    )
    assert reason == "decoded price is missing or not a positive finite number"
