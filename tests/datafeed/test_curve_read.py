"""Fresh curve-account reads. No network."""

from __future__ import annotations

import base64

from pumpgrok.datafeed.curve_read import RpcCurveReader, bonding_curve_address
from pumpgrok.replay.clock import FixtureClock
from pumpgrok.tools.onchain.curve_layout import encode_curve_fixture

_MINT = "So11111111111111111111111111111111111111112"
_VIRTUAL = 30_000_000_000
_TOKENS = 1_000_000_000_000_000
_REAL = 5_000_000_000


class _Boundary:
    def __init__(self, body: object) -> None:
        self.body = body
        self.calls: list[tuple[str, list[object]]] = []

    async def rpc(self, method: str, params: list[object]) -> object:
        self.calls.append((method, params))
        return self.body


def _body() -> dict[str, object]:
    raw = encode_curve_fixture(
        virtual_sol_reserves_lamports=_VIRTUAL,
        virtual_token_reserves_units=_TOKENS,
        real_sol_reserves_lamports=_REAL,
        real_token_reserves_units=1,
        total_supply_units=1,
        complete=False,
    )
    encoded = base64.b64encode(raw).decode("ascii")
    return {"result": {"value": {"data": [encoded, "base64"]}}}


def test_bonding_curve_address_is_stable() -> None:
    # Pinned against the pump program PDA ["bonding-curve", mint], bump 253.
    assert bonding_curve_address(_MINT) == "6PiyjiAPkp2KdZtqkyQYzVsD1Prv7t8v4TaYd8ip4YFd"


async def test_reader_returns_real_and_virtual_reserves() -> None:
    clock = FixtureClock(1_700_000_000.0)
    boundary = _Boundary(_body())
    snapshot = await RpcCurveReader(boundary, clock)(_MINT)
    assert snapshot is not None
    assert snapshot.s_lamports == _VIRTUAL
    assert snapshot.t_units == _TOKENS
    assert snapshot.real_sol_lamports == _REAL
    assert snapshot.source == "rpc"
    assert snapshot.ts == clock.now()
    assert boundary.calls[0][0] == "getAccountInfo"
    assert boundary.calls[0][1][0] == bonding_curve_address(_MINT)


async def test_reader_returns_none_when_the_account_is_missing() -> None:
    clock = FixtureClock(1_700_000_000.0)
    boundary = _Boundary({"result": {"value": None}})
    assert await RpcCurveReader(boundary, clock)(_MINT) is None
