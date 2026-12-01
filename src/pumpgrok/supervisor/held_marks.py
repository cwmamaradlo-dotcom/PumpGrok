"""Mark open paper positions, and say so when a position has no fresh price.

The trade stream's price window stays where it is. A held mint with no new
trade falls through to a fresh curve read. While that read is missing or
older than the same window, the position is ``blind``: one journal note, and
the existing ``blind_max_s`` flatten at last good. No exit threshold is added
or changed. ``max_hold`` still needs a quote, because a hold with no price
has nothing to measure.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from pumpgrok.datafeed.curve_read import accept_fresh
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.replay.clock import Clock, format_ts_utc, parse_ts_utc

HoldFn = Callable[[str], None]


def _close_reason(row: object) -> str:
    if not isinstance(row, dict):
        return ""
    raw = row.get("payload_json")
    if not isinstance(raw, str):
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        return ""
    reason = payload.get("reason") if isinstance(payload, dict) else ""
    return reason if isinstance(reason, str) else ""


class HeldMarks:
    """Refresh marks for open positions and record a blind state when they have no price."""

    def __init__(
        self,
        *,
        adapter: Any,
        curves: Any,
        store: Any,
        clock: Clock,
        hold_mint: HoldFn | None = None,
    ) -> None:
        self._adapter = adapter
        self._curves = curves
        self._store = store
        self._clock = clock
        self._hold = hold_mint
        self.state: dict[str, str] = {}
        self._since: dict[str, float] = {}

    async def refresh(self) -> None:
        """Mark due positions from a fresh curve. A miss is blind and may flatten."""
        positions = self._open()
        for mint in [mint for mint in self.state if mint not in positions]:
            self.state.pop(mint, None)
            self._since.pop(mint, None)
        fresh: dict[str, CurveSnapshot] = {}
        blind: list[str] = []
        for mint in positions:
            self._pin(mint)
            snapshot = accept_fresh(await self._read(mint), now=self._clock.now())
            if snapshot is None:
                blind.append(mint)
            else:
                fresh[mint] = snapshot
                self.state[mint] = "priced"
                self._since.pop(mint, None)
        if any(self._mark_due(mint) for mint in fresh):
            await self._adapter.mark_open_positions()
        for mint in blind:
            await self._go_blind(mint)

    def _open(self) -> dict[str, Any]:
        state = self._adapter._fold_state()
        return {
            mint: pos
            for mint, pos in state.positions.items()
            if pos.token_units > 0 and not pos.mtm_frozen
        }

    def _pin(self, mint: str) -> None:
        if self._hold is not None:
            self._hold(mint)

    async def _read(self, mint: str) -> CurveSnapshot | None:
        curve = getattr(self._curves, "curve", None)
        if not callable(curve):
            return None
        found = await curve(mint)
        return found if isinstance(found, CurveSnapshot) or found is None else None

    def _mark_due(self, mint: str) -> bool:
        """True when this mint has no mark, or the mark is about to leave the risk window."""
        pos = self._open().get(mint)
        if pos is None or not pos.last_mtm_ts_utc:
            return True
        limit = float(self._adapter._limits.mtm_interval_s)
        try:
            age = self._clock.now() - parse_ts_utc(pos.last_mtm_ts_utc)
        except (ValueError, OverflowError, OSError):
            return True
        return age >= max(limit - 1.0, 0.0)

    async def _go_blind(self, mint: str) -> None:
        if mint not in self._since:
            self._since[mint] = self._clock.now()
            self._note(mint)
        self.state[mint] = "blind"
        closed = await self._adapter.check_blind(mint)
        if _close_reason(closed) == "blind_flatten_no_mark":
            self._note_zero(mint)

    def _note(self, mint: str) -> None:
        started = format_ts_utc(self._since[mint])
        limit = int(self._adapter._limits.blind_max_s)
        key = f"blind-price|{mint}|{started}"
        if self._store.by_key(key) is not None:
            return
        self._store.append(
            ts_utc=started,
            source="paper",
            correlation_id="desk",
            idempotency_key=key,
            type="JournalNote",
            payload={
                "source": "paper",
                "seat": "bot-06-exit",
                "note_kind": "note",
                "text": (
                    f"position {mint} has no fresh price; state=blind; "
                    f"unrelated entries are not blocked; "
                    f"halt values it at 0 after {limit}s with no mark; "
                    f"blind_flatten_no_mark closes it at 0 lamports"
                )[:500],
                "refs": [],
            },
        )

    def _note_zero(self, mint: str) -> None:
        ts_utc = format_ts_utc(self._clock.now())
        key = f"blind-zero|{mint}|{ts_utc}"
        if self._store.by_key(key) is not None:
            return
        self._store.append(
            ts_utc=ts_utc,
            source="paper",
            correlation_id="desk",
            idempotency_key=key,
            type="JournalNote",
            payload={
                "source": "paper",
                "seat": "bot-06-exit",
                "note_kind": "note",
                "text": (
                    f"position {mint} closed blind_flatten_no_mark at 0 lamports; "
                    f"cost basis is a total loss; no mark was ever recorded"
                )[:500],
                "refs": [],
            },
        )
