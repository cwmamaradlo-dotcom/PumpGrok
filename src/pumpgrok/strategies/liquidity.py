"""Signal-side liquidity gate. The floor number comes from the risk budget.

RISK refuses a buy when curve SOL (reserve 0) is below
``liquidity_floor_multiple * order size``. This module applies that same
product so a strategy can wait instead of emitting a signal RISK will
reject. It does not replace the risk check. An optional margin, in basis
points of the floor, makes the signal stricter than RISK. Zero margin
matches the floor exactly.
"""

from __future__ import annotations

__all__ = ["signal_floor_lamports", "sol_meets_liquidity_floor"]


def signal_floor_lamports(multiple: int, size_lamports: int, margin_bps: int = 0) -> int:
    """Lamports of curve SOL a signal requires for this order size.

    ``multiple`` is ``RiskBudget.liquidity_floor_multiple``. ``margin_bps``
    adds that many basis points on top of the RISK floor.
    """
    if isinstance(multiple, bool) or not isinstance(multiple, int) or multiple <= 0:
        return 0
    if isinstance(size_lamports, bool) or not isinstance(size_lamports, int) or size_lamports <= 0:
        return 0
    base = multiple * size_lamports
    if isinstance(margin_bps, bool) or not isinstance(margin_bps, int) or margin_bps <= 0:
        return base
    return base + base * margin_bps // 10_000


def sol_meets_liquidity_floor(
    sol_lamports: int | None,
    *,
    multiple: int,
    size_lamports: int,
    margin_bps: int = 0,
) -> bool:
    """True when curve SOL is at or above the signal floor."""
    if isinstance(sol_lamports, bool) or not isinstance(sol_lamports, int) or sol_lamports <= 0:
        return False
    floor = signal_floor_lamports(multiple, size_lamports, margin_bps)
    if floor <= 0:
        return False
    return sol_lamports >= floor
