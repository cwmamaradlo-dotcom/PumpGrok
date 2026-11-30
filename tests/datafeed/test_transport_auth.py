"""Paid RPC auth on the datafeed transport.

The key travels as ``x-api-key``, the same header the main RPC client sends.
It is not written into the URL, a log line, or an error. HTTP 429 backs off
on the injected clock. Offline: httpx and the websocket opener are fakes.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest
from pydantic import SecretStr

from pumpgrok.datafeed import transport
from pumpgrok.datafeed.transport import (
    FeedTransportError,
    HttpxJsonRpc,
    WebsocketSession,
    open_websocket,
)

_KEY = "super-secret-helius-key"
_URL = "https://mainnet.helius-rpc.com"
_WS = "wss://mainnet.helius-rpc.com"


class _Clock:
    def __init__(self) -> None:
        self.slept: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        await asyncio.sleep(0)


class _Response:
    def __init__(self, status: int, body: dict[str, object] | None = None) -> None:
        self.status_code = status
        self._body = body if body is not None else {"jsonrpc": "2.0", "id": 1, "result": "ok"}
        self.text = _KEY

    def json(self) -> dict[str, object]:
        return self._body


class _Client:
    seen: ClassVar[dict[str, Any]] = {}

    def __init__(self, **kwargs: Any) -> None:
        del kwargs

    async def __aenter__(self) -> _Client:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def post(
        self,
        url: str,
        json: dict[str, object],
        headers: dict[str, str] | None = None,
    ) -> _Response:
        del json
        script = list(_Client.seen["script"])
        status = script.pop(0)
        _Client.seen["script"] = script
        _Client.seen["urls"].append(url)
        _Client.seen["headers"].append(dict(headers or {}))
        return _Response(status)


def _patch_http(monkeypatch: pytest.MonkeyPatch, statuses: list[int]) -> None:
    _Client.seen = {"script": list(statuses), "urls": [], "headers": []}
    monkeypatch.setattr(transport.httpx, "AsyncClient", _Client)


async def test_http_key_is_header_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_http(monkeypatch, [200])
    caplog.set_level(logging.DEBUG)
    rpc = HttpxJsonRpc(api_key=SecretStr(_KEY), clock=_Clock())
    body = await rpc.send(_URL, {"jsonrpc": "2.0", "id": 1, "method": "getHealth", "params": []})
    assert body["result"] == "ok"
    assert _Client.seen["headers"][0]["x-api-key"] == _KEY
    assert _KEY not in _Client.seen["urls"][0]
    assert _KEY not in caplog.text


async def test_http_without_key_sends_no_header(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_http(monkeypatch, [200])
    rpc = HttpxJsonRpc(clock=_Clock())
    await rpc.send(_URL, {"jsonrpc": "2.0", "id": 1, "method": "getHealth", "params": []})
    assert "x-api-key" not in _Client.seen["headers"][0]


async def test_http_429_backs_off_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_http(monkeypatch, [429, 429, 200])
    clock = _Clock()
    rpc = HttpxJsonRpc(api_key=SecretStr(_KEY), clock=clock)  # type: ignore[arg-type]
    body = await rpc.send(_URL, {"jsonrpc": "2.0", "id": 1, "method": "getHealth", "params": []})
    assert body["result"] == "ok"
    assert clock.slept == [0.25, 0.5]
    assert all(_KEY not in url for url in _Client.seen["urls"])


async def test_http_401_error_hides_the_key(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_http(monkeypatch, [401])
    caplog.set_level(logging.DEBUG)
    rpc = HttpxJsonRpc(api_key=SecretStr(_KEY), clock=_Clock())
    with pytest.raises(FeedTransportError) as excinfo:
        await rpc.send(_URL, {"jsonrpc": "2.0", "id": 1, "method": "getHealth", "params": []})
    message = str(excinfo.value)
    assert "status=401" in message
    assert _KEY not in message
    assert _URL not in message
    assert _KEY not in caplog.text


class _Socket:
    def __init__(self) -> None:
        self._done = False

    def __aiter__(self) -> _Socket:
        return self

    async def __anext__(self) -> str:
        if self._done:
            raise StopAsyncIteration
        self._done = True
        return "frame"


class _Handshake:
    calls: ClassVar[int] = 0
    statuses: ClassVar[list[int]] = []
    captured: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, url: str, **kwargs: Any) -> None:
        self._url = url
        _Handshake.captured.append({"url": url, **kwargs})

    async def __aenter__(self) -> _Socket:
        _Handshake.calls += 1
        if _Handshake.statuses:
            status = _Handshake.statuses.pop(0)
            if status != 200:
                raise _Rejected(status)
        return _Socket()

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _Rejected(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"server rejected WebSocket connection: HTTP {status} {_KEY}")
        self.response = SimpleNamespace(status_code=status, headers={"x-api-key": _KEY})


def _patch_ws(monkeypatch: pytest.MonkeyPatch, statuses: list[int]) -> None:
    _Handshake.calls = 0
    _Handshake.statuses = list(statuses)
    _Handshake.captured = []
    monkeypatch.setattr(transport, "connect", _Handshake)


async def test_websocket_key_is_header_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_ws(monkeypatch, [])
    caplog.set_level(logging.DEBUG)
    frames = [
        frame
        async for frame in open_websocket(
            _WS,
            stream="logs",
            api_key=SecretStr(_KEY),
            clock=_Clock(),  # type: ignore[arg-type]
        )
    ]
    assert frames == ["frame"]
    captured = _Handshake.captured[0]
    assert captured["additional_headers"]["x-api-key"] == _KEY
    assert _KEY not in captured["url"]
    assert _KEY not in caplog.text


async def test_websocket_429_backs_off(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_ws(monkeypatch, [429, 200])
    clock = _Clock()
    frames = [
        frame
        async for frame in open_websocket(_WS, stream="logs", api_key=SecretStr(_KEY), clock=clock)  # type: ignore[arg-type]
    ]
    assert frames == ["frame"]
    assert clock.slept == [0.25]
    assert _Handshake.calls == 2


async def test_websocket_401_error_hides_the_key(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_ws(monkeypatch, [401])
    caplog.set_level(logging.DEBUG)
    with pytest.raises(FeedTransportError) as excinfo:
        _ = [
            frame
            async for frame in open_websocket(
                _WS,
                stream="logs",
                api_key=SecretStr(_KEY),
                clock=_Clock(),  # type: ignore[arg-type]
            )
        ]
    message = str(excinfo.value)
    assert "status=401" in message
    assert _KEY not in message
    assert _WS not in message
    assert _KEY not in caplog.text


async def test_session_sends_the_header_and_not_the_url(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_ws(monkeypatch, [])
    session = WebsocketSession(_WS, connect_fn=_Handshake, api_key=SecretStr(_KEY), clock=_Clock())  # type: ignore[arg-type]
    try:
        await session._ensure()
    finally:
        await session.aclose()
    captured = _Handshake.captured[0]
    assert captured["additional_headers"]["x-api-key"] == _KEY
    assert _KEY not in captured["url"]
