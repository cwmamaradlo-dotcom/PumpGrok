"""Fresh price for a held mint when the trade stream has gone quiet.

The logs feed only publishes a curve when a trade arrives. This reader asks
``getAccountInfo`` for the bonding-curve account. Live accounts are longer than
the verified 49-byte layout; the verified counters are still the prefix, and
the unread tail is ignored. A completed or missing curve is not priced from
that prefix. A caller-supplied migration reader (PumpSwap reserves or a Jupiter
quote) supplies the mark instead. Nothing here signs or sends.
"""

from __future__ import annotations

import base64
import hashlib
import logging
import struct
from collections.abc import Awaitable, Callable

from pumpgrok.datafeed.readonly import ReadOnlyBoundary
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.replay.clock import Clock

# The pump.fun program. The curve account is the PDA ["bonding-curve", mint].
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_CURVE_SEED = b"bonding-curve"
_PDA_MARKER = b"ProgramDerivedAddress"
_BASE58 = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_FIELD_P = 2**255 - 19
_EDWARDS_D = (-121665 * pow(121666, _FIELD_P - 2, _FIELD_P)) % _FIELD_P
# Same bound the live price source uses. Not a second, looser window.
FRESH_CURVE_S = 10.0
_WSOL = "So11111111111111111111111111111111111111112"
_PROBE_UNITS = 1_000_000
_DEEP_TOKENS = 10**15
_PREFIX = struct.Struct("<8sQQQQQB")
_DISCRIMINATOR = bytes.fromhex("17b7f83760d8ac60")
log = logging.getLogger(__name__)


def accept_fresh(
    snapshot: CurveSnapshot | None, *, now: float, max_age_s: float = FRESH_CURVE_S
) -> CurveSnapshot | None:
    """The snapshot when its timestamp is inside the freshness bound, else None."""
    if snapshot is None or snapshot.ts is None:
        return None
    if snapshot.s_lamports <= 0 or snapshot.t_units <= 0:
        return None
    age = now - snapshot.ts
    if age < 0 or age > max_age_s:
        return None
    return snapshot


def _b58decode(text: str) -> bytes:
    if not text or any(ch not in _BASE58.decode() for ch in text):
        raise ValueError("mint is not a pubkey")
    number = 0
    for char in text.encode():
        number = number * 58 + _BASE58.index(char)
    raw = number.to_bytes(32, "big")
    pad = len(text) - len(text.lstrip("1"))
    if raw[:pad] != b"\x00" * pad:
        raise ValueError("mint is not a pubkey")
    return raw


def _b58encode(data: bytes) -> str:
    zeros = len(data) - len(data.lstrip(b"\x00"))
    number = int.from_bytes(data, "big")
    out = bytearray()
    while number:
        number, rem = divmod(number, 58)
        out.append(_BASE58[rem])
    out.extend(b"1" * zeros)
    return out[::-1].decode("ascii")


def _on_curve(point: bytes) -> bool:
    """True when ``point`` is a compressed ed25519 point. A PDA must not be one."""
    y = int.from_bytes(point, "little")
    high_bit = y >> 255
    y &= (1 << 255) - 1
    if y >= _FIELD_P:
        return False
    y2 = y * y % _FIELD_P
    u = (y2 - 1) % _FIELD_P
    v = (_EDWARDS_D * y2 + 1) % _FIELD_P
    x2 = u * pow(v, _FIELD_P - 2, _FIELD_P) % _FIELD_P
    if x2 == 0:
        return high_bit == 0
    return pow(x2, (_FIELD_P - 1) // 2, _FIELD_P) == 1


def bonding_curve_address(mint: str) -> str:
    """The bonding-curve PDA for ``mint``. Raises ValueError when ``mint`` is not a pubkey."""
    program = _b58decode(PUMP_PROGRAM_ID)
    mint_key = _b58decode(mint)
    for bump in range(255, -1, -1):
        digest = hashlib.sha256(
            _CURVE_SEED + mint_key + bytes((bump,)) + program + _PDA_MARKER
        ).digest()
        if not _on_curve(digest):
            return _b58encode(digest)
    raise ValueError("bonding curve address could not be derived")


class RpcCurveReader:
    """Bonding-curve prefix, then a migration reader when the curve cannot price."""

    def __init__(
        self,
        boundary: ReadOnlyBoundary,
        clock: Clock,
        *,
        migration: Callable[[str], Awaitable[CurveSnapshot | None]] | None = None,
    ) -> None:
        self._boundary = boundary
        self._clock = clock
        self._migration = migration

    async def __call__(self, mint: str) -> CurveSnapshot | None:
        try:
            account = bonding_curve_address(mint)
            body = await self._boundary.rpc("getAccountInfo", [account, {"encoding": "base64"}])
        except (ValueError, RuntimeError, OSError):
            body = None
        snapshot = _prefix_snapshot(mint, body, self._clock.now()) if body is not None else None
        if snapshot is not None and not snapshot.complete:
            log.info("held price mint=%s source=bonding_curve", mint)
            return snapshot
        if self._migration is None:
            return None
        migrated = await self._migration(mint)
        if isinstance(migrated, CurveSnapshot):
            log.info("held price mint=%s source=%s", mint, migrated.venue)
            return migrated
        return None


class JupiterMark:
    """Informational Jupiter quote used only when the bonding curve cannot price.

    The quote is not a fill. A deep constant-product book is synthesized so the
    paper mark matches the quoted SOL out. A failed quote is None.
    """

    def __init__(self, clock: Clock) -> None:
        self._clock = clock

    async def __call__(self, mint: str) -> CurveSnapshot | None:
        import httpx  # noqa: PLC0415

        from pumpgrok.tools.market.jupiter import get_quote  # noqa: PLC0415

        try:
            async with httpx.AsyncClient() as client:
                quote = await get_quote(mint, _WSOL, _PROBE_UNITS, 50, client)
        except (OSError, ValueError):
            return None
        if not isinstance(quote, dict) or not quote.get("ok"):
            return None
        try:
            out = int(quote.get("outAmount") or 0)
        except (TypeError, ValueError):
            return None
        if out <= 0:
            return None
        return CurveSnapshot(
            mint=mint,
            s_lamports=out * _DEEP_TOKENS // _PROBE_UNITS,
            t_units=_DEEP_TOKENS,
            complete=False,
            source="rpc",
            ts=self._clock.now(),
            real_sol_lamports=out,
            venue="jupiter",
        )


def _account_bytes(body: object) -> bytes | None:
    result = body.get("result") if isinstance(body, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    data = value.get("data") if isinstance(value, dict) else None
    if not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
        return None
    try:
        return base64.b64decode(data[0], validate=True)
    except (ValueError, TypeError):
        return None


def _prefix_snapshot(mint: str, body: object, now: float) -> CurveSnapshot | None:
    """Verified 49-byte counters at the front of a longer live account.

    ``decode_curve_account`` still refuses a non-49-byte account. A held mark
    only needs those counters. The tail is not a reviewed layout and is ignored.
    """
    raw = _account_bytes(body)
    if raw is None or len(raw) < _PREFIX.size:
        return None
    try:
        disc, vtok, vsol, _rtok, rsol, _supply, complete = _PREFIX.unpack_from(raw)
    except struct.error:
        return None
    if disc != _DISCRIMINATOR or complete not in (0, 1):
        return None
    if vsol <= 0 or vtok <= 0:
        return None
    return CurveSnapshot(
        mint=mint,
        s_lamports=vsol,
        t_units=vtok,
        complete=bool(complete),
        source="rpc",
        ts=now,
        real_sol_lamports=rsol,
        venue="bonding_curve",
    )
