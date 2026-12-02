"""Live sockets reconnect. A close, a silence, or a 401 does not crash the desk.

No network. The clock sleeps by moving its own counter, so backoff is instant.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest

from pumpgrok.datafeed.transport import (
    FeedHalted,
    FeedTransportError,
    WebsocketSession,
    _portal_forbidden_delay_s,
    _reconnect_delay_s,
    _status_in,
)
from pumpgrok.replay.clock import FixtureClock

_URL = "wss://portal.example.invalid/api/data"
_CLOSE: object = object()


class _Instant:
    """Sleep advances this clock and yields once. Backoff does not wait on the host."""

    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    def monotonic(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.t += seconds
        await asyncio.sleep(0)

    def timeout(self, seconds: float) -> Any:
        del seconds
        return asyncio.timeout(2)


class _Zero:
    def random(self) -> float:
        return 0.0


class _Socket:
    def __init__(self) -> None:
        self.sent: list[dict[str, object]] = []
        self._incoming: asyncio.Queue[object] = asyncio.Queue()

    async def send(self, data: str) -> None:
        frame = json.loads(data)
        assert isinstance(frame, dict)
        self.sent.append(frame)
        method = frame.get("method")
        if method in {"subscribeNewToken", "subscribeMigration"}:
            await self._incoming.put(json.dumps({"message": f"Successfully subscribed: {method}"}))

    async def push(self, payload: dict[str, object]) -> None:
        await self._incoming.put(json.dumps(payload))

    async def fail(self, exc: BaseException) -> None:
        await self._incoming.put(exc)

    def __aiter__(self) -> AsyncIterator[object]:
        return self

    async def __anext__(self) -> object:
        item = await self._incoming.get()
        if isinstance(item, BaseException):
            raise item
        if item is _CLOSE:
            raise StopAsyncIteration
        return item

    async def close(self) -> None:
        await self._incoming.put(_CLOSE)


class _Connect:
    def __init__(self, socket: _Socket) -> None:
        self._socket = socket

    async def __aenter__(self) -> _Socket:
        return self._socket

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _Opener:
    def __init__(self) -> None:
        self.sockets: list[_Socket] = []

    def __call__(self, url: str, **kwargs: object) -> _Connect:
        del url, kwargs
        socket = _Socket()
        self.sockets.append(socket)
        return _Connect(socket)


def _session(opener: _Opener, clock: object, **kwargs: object) -> WebsocketSession:
    return WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=opener,
        reconnect=True,
        name="pumpportal",
        rng=_Zero(),
        silence_s=float(kwargs.get("silence_s", 60.0)),
        outage_s=float(kwargs.get("outage_s", 600.0)),
        auth_fail_limit=int(kwargs.get("auth_fail_limit", 3)),
    )


async def _until(predicate: Any, clock: FixtureClock | None = None) -> None:
    for _ in range(12):
        if predicate():
            return
        await asyncio.sleep(0)
        if clock is not None:
            clock.advance_to(clock.now() + 1.0)
        await asyncio.sleep(0)
    raise AssertionError("condition was not met")


async def _release(clock: FixtureClock, seconds: float = 1.0) -> None:
    """Let a fixture-clock sleep get scheduled, then fire it."""
    await asyncio.sleep(0)
    clock.advance_to(clock.now() + seconds)
    await asyncio.sleep(0)


async def test_close_mid_stream_reconnects_and_keeps_frames() -> None:
    opener = _Opener()
    clock = FixtureClock(0.0)
    session = _session(opener, clock, silence_s=10_000.0)
    try:
        ack = await session.send(
            {"method": "subscribeNewToken"},
            is_response=lambda payload: "message" in payload and "txType" not in payload,
        )
        assert ack["message"] == "Successfully subscribed: subscribeNewToken"
        frames = session.frames()
        await opener.sockets[0].push({"txType": "create", "mint": "MintA"})
        first = await anext(frames)
        assert first == {"txType": "create", "mint": "MintA"}
        await opener.sockets[0].fail(ConnectionError("closed"))
        await _until(lambda: len(opener.sockets) >= 2, clock)
        await opener.sockets[1].push({"txType": "create", "mint": "MintB"})
        second = await anext(frames)
        assert second == {"txType": "create", "mint": "MintB"}
        assert session.disconnects >= 1
        assert session.reconnects >= 1
        assert [frame["method"] for frame in opener.sockets[1].sent] == ["subscribeNewToken"]
    finally:
        await session.aclose()


async def test_watchdog_reconnects_a_silent_socket() -> None:
    opener = _Opener()
    clock = FixtureClock(0.0)
    session = _session(opener, clock, silence_s=1.0)
    try:
        await session._ensure()
        await _until(lambda: session.silence_trips >= 1 and len(opener.sockets) >= 2, clock)
        assert session.silence_trips >= 1
        assert session.disconnects >= 1
    finally:
        await session.aclose()


class _Denied:
    async def __aenter__(self) -> object:
        err = Exception("handshake rejected")
        err.response = SimpleNamespace(status_code=401)  # type: ignore[attr-defined]
        raise err

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _deny(url: str, **kwargs: object) -> _Denied:
    del url, kwargs
    return _Denied()


class _Forbidden:
    async def __aenter__(self) -> object:
        err = Exception("handshake rejected")
        err.response = SimpleNamespace(status_code=403)  # type: ignore[attr-defined]
        raise err

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _Portal403ThenUp:
    def __init__(self, fails: int) -> None:
        self.fails = fails
        self.calls = 0
        self.socket = _Socket()

    def __call__(self, url: str, **kwargs: object) -> object:
        del url, kwargs
        self.calls += 1
        if self.calls <= self.fails:
            return _Forbidden()
        return _Connect(self.socket)


async def test_pumpportal_403_retries_without_halting() -> None:
    clock = _Instant()
    notes: list[str] = []
    opener = _Portal403ThenUp(4)
    session = WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=opener,
        reconnect=True,
        name="pumpportal",
        rng=_Zero(),
        silence_s=60.0,
        outage_s=1.0,
        auth_fail_limit=3,
        note=notes.append,
    )
    try:
        await session.send(
            {"method": "subscribeNewToken"},
            is_response=lambda payload: "message" in payload,
        )
        assert session.auth_failures == 0
        # 30+60+120+240 of 403 backoff, plus one 1s silence poll once the socket is up.
        assert clock.t == 30.0 + 60.0 + 120.0 + 240.0 + 1.0
        assert notes == [
            "pumpportal websocket 403; retrying",
            "pumpportal websocket recovered",
        ]
        assert session.block_reason() is None
    finally:
        await session.aclose()


def test_portal_forbidden_backoff_caps_at_ten_minutes() -> None:
    assert _portal_forbidden_delay_s(1, 0.0) == 30.0
    assert _portal_forbidden_delay_s(2, 0.0) == 60.0
    assert _portal_forbidden_delay_s(3, 0.0) == 120.0
    assert _portal_forbidden_delay_s(8, 0.0) == 600.0


async def test_logs_403_still_halts(caplog: pytest.LogCaptureFixture) -> None:
    clock = _Instant()
    session = WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=lambda url, **kwargs: _Forbidden(),
        reconnect=True,
        name="logs",
        rng=_Zero(),
        silence_s=60.0,
        outage_s=10_000.0,
        auth_fail_limit=3,
    )
    try:
        with caplog.at_level("WARNING"), pytest.raises(FeedHalted, match="status=403"):
            await session.send(
                {"method": "logsSubscribe"},
                is_response=lambda payload: "result" in payload,
            )
        assert session.auth_failures == 3
    finally:
        await session.aclose()


async def test_repeated_auth_failures_halt(caplog: pytest.LogCaptureFixture) -> None:
    clock = _Instant()
    session = WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=_deny,
        reconnect=True,
        name="logs",
        rng=_Zero(),
        silence_s=60.0,
        outage_s=10_000.0,
        auth_fail_limit=3,
    )
    try:
        with caplog.at_level("WARNING"), pytest.raises(FeedHalted, match="status=401"):
            await session.send(
                {"method": "logsSubscribe"},
                is_response=lambda payload: "result" in payload,
            )
        assert session.auth_failures == 3
        assert any("websocket auth failure" in record.message for record in caplog.records)
        assert any("status=401" in record.message for record in caplog.records)
    finally:
        await session.aclose()


class _Busy:
    async def __aenter__(self) -> object:
        err = Exception("slow down")
        err.response = SimpleNamespace(status_code=429)  # type: ignore[attr-defined]
        raise err

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _busy(url: str, **kwargs: object) -> _Busy:
    del url, kwargs
    return _Busy()


class _Down:
    async def __aenter__(self) -> object:
        raise ConnectionError("reset")

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _down(url: str, **kwargs: object) -> _Down:
    del url, kwargs
    return _Down()


async def test_sustained_outage_halts() -> None:
    clock = _Instant()
    session = WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=_down,
        reconnect=True,
        name="pumpportal",
        rng=_Zero(),
        silence_s=60.0,
        outage_s=3.0,
        auth_fail_limit=9,
    )
    try:
        with pytest.raises(FeedHalted, match="outage exceeded 3s"):
            await session.send(
                {"method": "subscribeNewToken"},
                is_response=lambda payload: False,
            )
        assert session.disconnects >= 1
    finally:
        await session.aclose()


async def test_429_keeps_backing_off() -> None:
    clock = _Instant()
    session = WebsocketSession(
        _URL,
        clock=clock,  # type: ignore[arg-type]
        connect_fn=_busy,
        reconnect=True,
        name="logs",
        rng=_Zero(),
        silence_s=60.0,
        outage_s=10_000.0,
        auth_fail_limit=2,
    )
    try:
        waiter = asyncio.create_task(
            session.send({"method": "logsSubscribe"}, is_response=lambda payload: False)
        )
        await _until(lambda: session.disconnects >= 3)
        assert session.auth_failures == 0
        assert not waiter.done()
    finally:
        waiter.cancel()
        await session.aclose()
        await asyncio.gather(waiter, return_exceptions=True)


def test_reconnect_delay_caps_at_sixty_seconds() -> None:
    assert _delay(1, 0.0) == 1.0
    assert _delay(2, 0.0) == 2.0
    assert _delay(3, 0.0) == 4.0
    assert _delay(10, 0.0) == 60.0
    assert _delay(3, 0.5) == 4.5


def _delay(attempt: int, jitter: float) -> float:
    return _reconnect_delay_s(attempt, jitter)


def test_feed_transport_error_is_the_auth_signal() -> None:
    err = FeedTransportError("websocket rejected status=403")
    assert _status_in(err) == 403
