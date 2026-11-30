"""Fresh bonding-curve read for a held mint when the trade stream has gone quiet.

The logs feed only publishes a curve when a trade arrives. A position can sit
with no trade for longer than the live price window. This reader asks
``getAccountInfo`` for the mint's bonding-curve account and returns both the
virtual reserves (the price) and the real SOL reserve (the liquidity floor).
A failed, missing, or undecodable account is None. Nothing here signs or sends.
The PDA uses hashlib only: the desk does not import the venue SDK for this.
"""

from __future__ import annotations

import hashlib

from pumpgrok.datafeed.readonly import ReadOnlyBoundary
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.replay.clock import Clock
from pumpgrok.tools.onchain.curve_layout import CurveDecodeError, decode_curve_account_base64

# The pump.fun program. The curve account is the PDA ["bonding-curve", mint].
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_CURVE_SEED = b"bonding-curve"
_PDA_MARKER = b"ProgramDerivedAddress"
_BASE58 = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_FIELD_P = 2**255 - 19
_EDWARDS_D = (-121665 * pow(121666, _FIELD_P - 2, _FIELD_P)) % _FIELD_P
# Same bound the live price source uses. Not a second, looser window.
FRESH_CURVE_S = 10.0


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
    """One fresh curve snapshot from the read-only RPC boundary, or None."""

    def __init__(self, boundary: ReadOnlyBoundary, clock: Clock) -> None:
        self._boundary = boundary
        self._clock = clock

    async def __call__(self, mint: str) -> CurveSnapshot | None:
        try:
            account = bonding_curve_address(mint)
            body = await self._boundary.rpc("getAccountInfo", [account, {"encoding": "base64"}])
        except (ValueError, RuntimeError, OSError):
            return None
        return _snapshot(mint, body, self._clock.now())


def _snapshot(mint: str, body: object, now: float) -> CurveSnapshot | None:
    result = body.get("result") if isinstance(body, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict):
        return None
    try:
        state = decode_curve_account_base64(value.get("data"))
    except CurveDecodeError:
        return None
    if state.virtual_sol_reserves_lamports <= 0 or state.virtual_token_reserves_units <= 0:
        return None
    return CurveSnapshot(
        mint=mint,
        s_lamports=state.virtual_sol_reserves_lamports,
        t_units=state.virtual_token_reserves_units,
        complete=state.complete,
        source="rpc",
        ts=now,
        real_sol_lamports=state.real_sol_reserves_lamports,
    )
