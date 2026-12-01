"""Held positions keep a mark, and a missing mark is data_stale with the floor fields.

No network. The live price window is not widened.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from pumpgrok.config.settings import ExitsSettings
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.manifests import EXPECTED_SEAT_IDS
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed.events import CurveObservation
from pumpgrok.datafeed.price import LivePriceSource, ReservesCache
from pumpgrok.events.sources import SourceSupervisor
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.execution.paper_factory import build_paper_adapter
from pumpgrok.ledger.autonomy import autonomy_rows
from pumpgrok.ledger.reducer import initial_state, reduce
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.engine import RiskEngine
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor.continuous_paper import PaperSession, _LiveCurves
from pumpgrok.tools import ensure_paper_genesis

_MINT = "HeldMint1111111111111111111111111111111111"
_OTHER = "OtherMint111111111111111111111111111111111"
_VIRTUAL = 30_000_000_000
_TOKENS = 1_000_000_000_000_000
_REAL = 5_000_000_000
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
            reason="held mark",
        )


class _EachMint:
    def on_tick(self, tick: object) -> None:
        del tick

    def decide(self, context: StrategyContext) -> Intent | None:
        if not context.tape:
            return None
        tick = context.tape[-1]
        return Intent(
            strategy_id="momentum_breakout",
            side="buy",
            mint=str(tick.mint),
            size_lamports=_SIZE,
            reason="second mint",
        )


class _Fallback:
    def __init__(self, clock: FixtureClock) -> None:
        self.clock = clock
        self.enabled = True

    async def __call__(self, mint: str) -> CurveSnapshot | None:
        if not self.enabled:
            return None
        return CurveSnapshot(
            mint=mint,
            s_lamports=_VIRTUAL,
            t_units=_TOKENS,
            complete=False,
            source="rpc",
            ts=self.clock.now(),
            real_sol_lamports=_REAL,
        )


def _desk(
    tmp_path: Path,
    *,
    strategy: object,
    fallback: _Fallback | None = None,
) -> tuple[PaperSession, FixtureClock, LedgerStore, list[str], LivePriceSource]:
    clock = FixtureClock(_START)
    health = SourceSupervisor(clock, make_rng(1), path=tmp_path / "cursor.sqlite")
    health.note_frame()
    prices = LivePriceSource(clock=clock, health=health, max_age_s=10.0, max_observations=4)
    prices.observe(
        CurveObservation(
            mint=_MINT,
            ts_utc=format_ts_utc(clock.now()),
            s_lamports=_VIRTUAL,
            t_units=_TOKENS,
            complete=False,
            source="rpc",
            real_sol_lamports=_REAL,
        )
    )
    cache = ReservesCache(capacity=8)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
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
        ids=IdFactory(clock, make_rng(2)),
        clock=clock,
        autonomy="autonomous-paper",
        killswitch_path=tmp_path / "KILLSWITCH",
        env={},
        get_reserves=cache.get,
    )
    adapter = build_paper_adapter(
        SimpleNamespace(risk=budget),
        store=store,
        risk=risk,
        ids=IdFactory(clock, make_rng(3)),
        clock=clock,
        rng=make_rng(4),
        live_source=prices,
        reserves_observer=cache.observe,
        source="paper",
        p_drop=0.0,
    )
    pinned: list[str] = []
    session = PaperSession(
        store=store,
        clock=clock,
        adapter=adapter,
        risk=risk,
        curves=_LiveCurves(prices, fallback=fallback, clock=clock),
        budget=budget,
        exits=ExitsSettings(max_hold_seconds=100_000.0),
        strategies={"momentum_breakout": strategy},
        seat_cadences={
            **dict.fromkeys(EXPECTED_SEAT_IDS, 30.0),
            "bot-04-sniper": 20.0,
            "bot-06-exit": 20.0,
        },
        seed=5,
        hold_mint=pinned.append,
    )
    return session, clock, store, pinned, prices


def _fold(store: LedgerStore) -> object:
    state = initial_state(source="paper", initial_equity_lamports=0, day_utc="")
    for event in store.read(limit=None):
        state = reduce(state, event)
    return state


async def test_held_position_is_marked_from_the_curve_fallback(tmp_path: Path) -> None:
    fallback = _Fallback(FixtureClock(0.0))
    session, clock, store, pinned, _prices = _desk(tmp_path, strategy=_OneBuy(), fallback=fallback)
    fallback.clock = clock
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    clock.advance_to(clock.now() + 21.0)
    await session.tick()

    rows = [dict(row) for row in store.read(limit=None)]
    marks = [row for row in rows if row["type"] == "MarkToMarket"]
    assert marks
    assert marks[-1]["source"] == "paper"
    assert session.price_state[_MINT] == "priced"
    assert _MINT in pinned
    state = _fold(store)
    position = state.positions[_MINT]
    assert position.last_mtm_ts_utc
    assert position.last_mtm_lamports > 0
    assert not any(
        row["type"] == "JournalNote" and "state=blind" in str(row["payload"]) for row in rows
    )
    await session._exits.check(clock.now())
    assert session._exits._watcher.price_failures.get(_MINT, 0) == 0
    assert RiskBudget().liquidity_floor_multiple == 10
    store.close()


async def test_stale_price_fails_closed_then_flattens_at_the_existing_limit(tmp_path: Path) -> None:
    fallback = _Fallback(FixtureClock(0.0))
    session, clock, store, _pinned, _prices = _desk(tmp_path, strategy=_OneBuy(), fallback=fallback)
    fallback.clock = clock
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    clock.advance_to(clock.now() + 21.0)
    await session.tick()
    assert session.price_state[_MINT] == "priced"

    fallback.enabled = False
    clock.advance_to(clock.now() + 301.0)
    await session.tick()

    rows = [dict(row) for row in store.read(limit=None)]
    notes = [
        row for row in rows if row["type"] == "JournalNote" and "state=blind" in str(row["payload"])
    ]
    assert len(notes) == 1
    assert notes[0]["source"] == "paper"
    assert session.price_state[_MINT] == "blind"
    closed = [row for row in rows if row["type"] == "PositionClosed"]
    assert closed
    assert closed[-1]["payload"]["reason"] == "blind_flatten"
    store.close()


async def test_blind_held_position_does_not_block_another_mint(tmp_path: Path) -> None:
    session, clock, store, _pinned, prices = _desk(tmp_path, strategy=_EachMint())
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    clock.advance_to(clock.now() + 21.0)
    prices.observe(
        CurveObservation(
            mint=_OTHER,
            ts_utc=format_ts_utc(clock.now()),
            s_lamports=_VIRTUAL,
            t_units=_TOKENS,
            complete=False,
            source="rpc",
            real_sol_lamports=_REAL,
        )
    )
    session.push(Tick(ts=clock.now(), mint=_OTHER, price_lamports=10_000))
    await session.tick()

    rows = [dict(row) for row in store.read(limit=None)]
    rejected = [row for row in rows if row["type"] == "OrderRejected"]
    assert not any(
        isinstance(row["payload"], dict) and row["payload"].get("reason") == "data_stale"
        for row in rejected
    )
    fills = [
        row
        for row in rows
        if row["type"] == "FillRecorded" and row["payload"].get("mint") == _OTHER
    ]
    assert fills
    assert session.price_state[_MINT] == "blind"
    store.close()


async def test_never_marked_position_closes_at_zero_after_blind_max(tmp_path: Path) -> None:
    session, clock, store, _pinned, _prices = _desk(tmp_path, strategy=_OneBuy())
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()
    # Restart drops the in-memory last-good. The ledger still has no mark.
    session._adapter._last_price_ts.clear()
    session._adapter._last_reserves.clear()
    clock.advance_to(clock.now() + 301.0)
    await session.tick()

    rows = [dict(row) for row in store.read(limit=None)]
    closed = [row for row in rows if row["type"] == "PositionClosed"]
    assert closed
    payload = closed[-1]["payload"]
    assert isinstance(payload, dict)
    assert payload["reason"] == "blind_flatten_no_mark"
    assert payload["proceeds_lamports"] == 0
    assert int(payload["realized_pnl_lamports"]) < 0
    notes = [
        row
        for row in rows
        if row["type"] == "JournalNote" and "blind_flatten_no_mark" in str(row["payload"])
    ]
    assert notes
    store.close()
