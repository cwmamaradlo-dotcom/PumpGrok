"""STR-04: momentum_breakout flips exactly at its threshold bound."""

from __future__ import annotations

from pathlib import Path

import pytest

from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.strategies.allocation import Allocation
from pumpgrok.strategies.base import StrategyContext
from pumpgrok.strategies.liquidity import signal_floor_lamports
from pumpgrok.strategies.momentum_breakout import MomentumBreakoutStrategy
from pumpgrok.strategies.runtime import StrategyRuntime
from pumpgrok.strategies.tape import Tape, Tick, load_tape

FIXTURE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "replay" / "strat-breakout"


def _run(ticks: list[Tick]) -> list:
    strategy = MomentumBreakoutStrategy({"breakout_bps": 1000})
    allocation = Allocation(10_000_000, {"momentum_breakout": 10_000_000})
    return StrategyRuntime(
        Tape.from_ticks(ticks), {"momentum_breakout": strategy}, allocation
    ).run()


def test_one_tick_below_no_fire_at_bound_fire() -> None:
    below = [
        Tick(ts=1.0, mint="M", price_lamports=100_000),
        Tick(ts=2.0, mint="M", price_lamports=109_999),
    ]
    at = [
        Tick(ts=1.0, mint="M", price_lamports=100_000),
        Tick(ts=2.0, mint="M", price_lamports=110_000),
    ]
    assert _run(below) == []
    intents = _run(at)
    assert len(intents) == 1
    assert intents[0].side == "buy" and intents[0].mint == "M"


def test_fixture_produces_one_asserted_fill() -> None:
    tape = load_tape(FIXTURE)
    strategy = MomentumBreakoutStrategy({"breakout_bps": 1000})
    allocation = Allocation(10_000_000, {"momentum_breakout": 10_000_000})
    intents = StrategyRuntime(tape, {"momentum_breakout": strategy}, allocation).run()
    assert len(intents) == 1
    assert intents[0].mint == "BreakMint1111111111111111111111111111111"
    # The prefix without the firing tick produces no fill.
    strategy2 = MomentumBreakoutStrategy({"breakout_bps": 1000})
    allocation2 = Allocation(10_000_000, {"momentum_breakout": 10_000_000})
    runtime2 = StrategyRuntime(
        Tape.from_ticks(list(tape.ticks[:2])),
        {"momentum_breakout": strategy2},
        allocation2,
    )
    assert runtime2.run() == []


def test_look_ahead_canary() -> None:
    """A huge future tick cannot move any earlier decision."""
    prefix = [
        Tick(ts=1.0, mint="M", price_lamports=100_000),
        Tick(ts=2.0, mint="M", price_lamports=109_900),
    ]
    full = [*prefix, Tick(ts=3.0, mint="M", price_lamports=999_999)]
    assert _run(prefix) == []
    intents = _run(full)
    assert len(intents) == 1  # only the spike tick fires


def test_risk_liquidity_floor_value_is_unchanged() -> None:
    assert RiskBudget().liquidity_floor_multiple == 10
    steps = (
        Path(__file__).resolve().parents[2] / "src" / "pumpgrok" / "risk" / "engine" / "steps.py"
    )
    assert "floor = int(self._budget.liquidity_floor_multiple) * ctx.final_size" in steps.read_text(
        encoding="utf-8"
    )


def test_breakout_below_the_risk_floor_does_not_signal() -> None:
    multiple = int(RiskBudget().liquidity_floor_multiple)
    size = 10_000_000
    floor = signal_floor_lamports(multiple, size)
    strategy = MomentumBreakoutStrategy({"breakout_bps": 500})
    low = Tick(ts=1.0, mint="M", price_lamports=1_000_000, sol_lamports=floor - 1)
    high = Tick(ts=2.0, mint="M", price_lamports=1_600_000, sol_lamports=floor - 1)
    strategy.on_tick(low)
    strategy.on_tick(high)
    context = StrategyContext(
        tape=(low, high),
        liquidity_floor_multiple=multiple,
        order_size_lamports=size,
    )
    assert strategy.decide(context) is None
    assert strategy.waiting_for_liquidity == 1
    assert "M" not in strategy._fired
    ready = Tick(ts=3.0, mint="M", price_lamports=1_600_000, sol_lamports=floor)
    strategy.on_tick(ready)
    intent = strategy.decide(
        StrategyContext(
            tape=(low, high, ready),
            liquidity_floor_multiple=multiple,
            order_size_lamports=size,
        )
    )
    assert intent is not None
    assert intent.mint == "M"


def test_params_validated_against_bounds() -> None:
    with pytest.raises(ValueError):
        MomentumBreakoutStrategy({"breakout_bps": 10_001})
    with pytest.raises(ValueError):
        MomentumBreakoutStrategy({})
    assert MomentumBreakoutStrategy({"breakout_bps": 0}).BOUNDS == {"breakout_bps": (0, 10000)}
