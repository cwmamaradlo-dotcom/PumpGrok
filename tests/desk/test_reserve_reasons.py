"""Liquidity uses real SOL, and a missing or stale curve is not a floor miss.

The reserves cache used to be empty when RISK ran, because the curve read
happened afterwards. That miss was reported as below_liquidity_floor.
No network.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from pumpgrok.config.settings import ExitsSettings
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.manifests import EXPECTED_SEAT_IDS
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed.events import CurveObservation
from pumpgrok.datafeed.price import LivePriceSource, ReservesCache
from pumpgrok.events.sources import SourceSupervisor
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

_MINT = "RealSolMint111111111111111111111111111111111"
_VIRTUAL = 30_000_000_000
_TOKENS = 1_000_000_000_000_000
_REAL_HEALTHY = 5_000_000_000
_REAL_THIN = 23_600_000  # 0.0236 SOL: a real deposit, not virtual SOL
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
            reason="reserve reason test",
        )


def _desk(
    tmp_path: Path,
    *,
    real_sol: int | None,
    age_s: float,
) -> tuple[PaperSession, FixtureClock, LedgerStore]:
    clock = FixtureClock(_START)
    health = SourceSupervisor(clock, make_rng(1), path=tmp_path / "cursor.sqlite")
    health.note_frame()
    prices = LivePriceSource(clock=clock, health=health, max_age_s=10.0, max_observations=4)
    cache = ReservesCache(capacity=8)
    if real_sol is not None:
        prices.observe(
            CurveObservation(
                mint=_MINT,
                ts_utc=format_ts_utc(clock.now() - age_s),
                s_lamports=_VIRTUAL,
                t_units=_TOKENS,
                complete=False,
                source="rpc",
                real_sol_lamports=real_sol,
            )
        )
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
    session = PaperSession(
        store=store,
        clock=clock,
        adapter=adapter,
        risk=risk,
        curves=_LiveCurves(prices),
        budget=budget,
        exits=ExitsSettings(max_hold_seconds=100_000.0),
        strategies={"momentum_breakout": _OneBuy()},
        seat_cadences=dict.fromkeys(EXPECTED_SEAT_IDS, 30.0),
        seed=5,
    )
    return session, clock, store


def _rejected(store: LedgerStore) -> list[dict[str, object]]:
    return [dict(row) for row in store.read(types=["OrderRejected"], limit=None)]


async def _buy(session: PaperSession, clock: FixtureClock) -> None:
    # No sol_lamports on the tick: the session must not swallow the order.
    # RISK measures the curve read, not this tick.
    session.push(Tick(ts=clock.now(), mint=_MINT, price_lamports=10_000))
    await session.tick()


async def test_healthy_real_reserves_pass_the_floor(tmp_path: Path) -> None:
    session, clock, store = _desk(tmp_path, real_sol=_REAL_HEALTHY, age_s=0.0)
    await _buy(session, clock)
    rows = [dict(row) for row in store.read(limit=None)]
    fills = [row for row in rows if row["type"] == "FillRecorded"]
    assert fills
    assert all(row["source"] == "paper" for row in fills)
    assert not _rejected(store)
    assert RiskBudget().liquidity_floor_multiple == 10
    store.close()


async def test_thin_real_reserves_use_real_sol_not_virtual(tmp_path: Path) -> None:
    session, clock, store = _desk(tmp_path, real_sol=_REAL_THIN, age_s=0.0)
    await _buy(session, clock)
    rejected = _rejected(store)
    assert rejected
    payload = rejected[-1]["payload"]
    assert isinstance(payload, dict)
    assert payload["reason"] == "below_liquidity_floor"
    detail = str(payload["detail"])
    assert f"S0={_REAL_THIN}" in detail
    assert "floor=" in detail
    assert str(_VIRTUAL) not in detail
    assert not any(row["type"] == "FillRecorded" for row in store.read(limit=None))
    store.close()


async def test_missing_reserves_are_not_a_liquidity_floor_miss(tmp_path: Path) -> None:
    session, clock, store = _desk(tmp_path, real_sol=None, age_s=0.0)
    await _buy(session, clock)
    rejected = _rejected(store)
    assert rejected
    payload = rejected[-1]["payload"]
    assert isinstance(payload, dict)
    assert payload["reason"] == "no_reserves"
    detail = str(payload["detail"])
    assert "S0=missing" in detail
    assert "floor=" in detail
    assert "below_liquidity_floor" not in json.dumps(payload)
    store.close()


async def test_stale_reserves_fail_closed(tmp_path: Path) -> None:
    session, clock, store = _desk(tmp_path, real_sol=_REAL_HEALTHY, age_s=30.0)
    await _buy(session, clock)
    rejected = _rejected(store)
    assert rejected
    payload = rejected[-1]["payload"]
    assert isinstance(payload, dict)
    assert payload["reason"] == "data_unavailable"
    detail = str(payload["detail"])
    assert "stale" in detail
    assert f"S0={_REAL_HEALTHY}" in detail
    assert "floor=" in detail
    assert not any(row["type"] == "FillRecorded" for row in store.read(limit=None))
    store.close()
