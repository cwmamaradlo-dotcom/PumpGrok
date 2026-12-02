"""Recording wrappers and the one socket factory for the live-data paper path.

Only this module opens a network socket. Callers receive a transport from
``make_read_transport`` or an async iterator from ``open_websocket``. Frames are
redacted before they are recorded: header values are dropped, and query
parameters named api-key, key or token are replaced with REDACTED.

Paid RPC keys travel only in the ``x-api-key`` header, the same header the
main JSON-RPC client sends. Endpoints stay keyless. HTTP 429 backs off and
retries; the key is never placed in a URL, a log line, or an error.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections.abc import AsyncIterator, Callable, Mapping
from typing import Any, NamedTuple, Protocol

import httpx
from pydantic import SecretStr
from websockets.asyncio.client import connect

from pumpgrok.datafeed.readonly import (
    ALLOWED_PORTAL_METHODS,
    ReadOnlyBoundary,
    ReadTransport,
    _validate_endpoint,
)
from pumpgrok.replay.clock import Clock, WallClock
from pumpgrok.replay.live_recorder import TRANSACTION_STREAM
from pumpgrok.replay.rng import make_rng

log = logging.getLogger(__name__)

_QUERY_RE = re.compile(
    r"(?i)(?P<name>api[-_]?key|secret|token|(?<![A-Za-z_-])key)=(?P<value>[^&\s\"']*)"
)
# Header names and a nested headers object. Dropped whole so no header value is recorded.
_DROPPED_KEYS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "api-key",
        "x-api-key",
        "headers",
    }
)
_HTTP_TIMEOUT_S = 10.0
_WS_MAX_QUEUE = 16
_PROXY_ENV_NAMES = ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
_AUTH_HEADER = "x-api-key"
# One try plus three retries. 429 waits 0.25s, 0.5s, then 1s.
_STATUS_ATTEMPTS = 4
_BACKOFF_BASE_S = 0.25
_BACKOFF_CAP_S = 2.0


def _env_proxy() -> str | None:
    """The deployment egress proxy from the environment, or None for a direct connection.

    Some deployments can only reach the internet through an operator-configured
    proxy named by the standard proxy variables. The value is passed to the
    client libraries explicitly: httpx keeps trust_env=False, so its NO_PROXY
    parsing (which rejects this deployment's [::1] entries) never runs, and
    websockets receives the proxy it would otherwise have disabled. The proxy
    is a relay only; ReadOnlyBoundary still validates the endpoint and gates
    every method before the transport is invoked.
    """
    for name in _PROXY_ENV_NAMES:
        value = os.environ.get(name)
        if value:
            return value
    return None


class FeedTransportError(RuntimeError):
    """Redacted feed failure. The message names a status, never a URL or a key."""


def auth_headers(api_key: SecretStr | None) -> dict[str, str]:
    """The ``x-api-key`` header, or nothing when no key is configured.

    An empty secret sends no header, so keyless public RPC stays unchanged.
    The secret value is not logged and is not copied into the endpoint.
    """
    if api_key is None:
        return {}
    value = api_key.get_secret_value()
    if not value:
        return {}
    return {_AUTH_HEADER: value}


def _backoff_s(attempt: int) -> float:
    """Seconds to wait after 429 number ``attempt`` (1-based)."""
    delay = _BACKOFF_BASE_S
    for _ in range(max(attempt - 1, 0)):
        delay *= 2.0
    if delay > _BACKOFF_CAP_S:
        return _BACKOFF_CAP_S
    return delay


def _status_of(exc: BaseException) -> int | None:
    """HTTP status on a handshake or response error, when the object carries one."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    return None


def _connect_kwargs(headers: Mapping[str, str]) -> dict[str, object]:
    """Socket kwargs. The auth header is omitted entirely when there is no key."""
    kwargs: dict[str, object] = {"proxy": _env_proxy(), "max_queue": _WS_MAX_QUEUE}
    if headers:
        kwargs["additional_headers"] = dict(headers)
    return kwargs


async def _enter_socket(
    url: str,
    *,
    headers: Mapping[str, str],
    clock: Clock,
    connect_fn: Callable[..., Any] | None = None,
) -> tuple[Any, Any]:
    """Open one websocket, backing off on HTTP 429. Other statuses fail closed.

    The raised error names the status only. The endpoint and the key are not
    included, and the underlying handshake error is not chained.
    """
    opener: Callable[..., Any] = connect if connect_fn is None else connect_fn
    kwargs = _connect_kwargs(headers)
    last_status = 0
    for attempt in range(1, _STATUS_ATTEMPTS + 1):
        context = opener(url, **kwargs)
        try:
            socket = await context.__aenter__()
        except Exception as exc:
            status = _status_of(exc)
            if status == 429 and attempt < _STATUS_ATTEMPTS:
                last_status = status
                await clock.sleep(_backoff_s(attempt))
                continue
            if status is not None:
                raise FeedTransportError(f"websocket rejected status={status}") from None
            raise
        return context, socket
    raise FeedTransportError(f"websocket rejected status={last_status}")


class _FrameRecorder(Protocol):
    def record_frame(self, raw: dict[str, object]) -> None: ...


def redact_text(text: str) -> str:
    """Replace API key, secret, token and key query values. The parameter name stays."""
    return _QUERY_RE.sub(lambda match: f"{match.group('name')}=REDACTED", text)


def redact(value: object) -> object:
    """Drop header values and redact secret query parameters in any nested string."""
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, list):
        return [redact(item) for item in value]
    if isinstance(value, dict):
        cleaned: dict[object, object] = {}
        for key, item in value.items():
            if isinstance(key, str) and key.lower() in _DROPPED_KEYS:
                continue
            cleaned[key] = redact(item)
        return cleaned
    return value


def _object_payload(raw: object) -> dict[str, object]:
    """Decode one inbound frame to a JSON object, then redact it."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    decoded: object = json.loads(raw) if isinstance(raw, str) else raw
    redacted = redact(decoded)
    if not isinstance(redacted, dict):
        raise ValueError("websocket frame is not a JSON object")
    return redacted


class HttpxJsonRpc:
    """JSON-RPC POST over httpx. Constructed only by ``make_read_transport``.

    A configured key is sent as ``x-api-key`` and never appended to the URL.
    HTTP 429 retries with backoff on the injected clock. Failures name the
    status only.
    """

    def __init__(
        self,
        *,
        api_key: SecretStr | None = None,
        clock: Clock | None = None,
    ) -> None:
        self._headers = auth_headers(api_key)
        self._clock = clock if clock is not None else WallClock()

    async def send(self, url: str, frame: dict[str, object]) -> object:
        body: object | None = None
        for attempt in range(1, _STATUS_ATTEMPTS + 1):
            try:
                async with httpx.AsyncClient(
                    timeout=_HTTP_TIMEOUT_S, trust_env=False, proxy=_env_proxy()
                ) as client:
                    response = await client.post(url, json=frame, headers=self._headers)
            except httpx.HTTPError:
                raise FeedTransportError("rpc http failed") from None
            status = response.status_code
            if status == 429 and attempt < _STATUS_ATTEMPTS:
                await self._clock.sleep(_backoff_s(attempt))
                continue
            if status >= 400:
                raise FeedTransportError(f"rpc http failed status={status}")
            try:
                body = response.json()
            except ValueError:
                raise FeedTransportError("rpc http failed") from None
            break
        if not isinstance(body, dict):
            raise FeedTransportError("rpc http failed")
        return body


def make_read_transport(
    endpoint: str,
    *,
    api_key: SecretStr | None = None,
    clock: Clock | None = None,
) -> ReadTransport:
    """The only socket factory. Validates the endpoint, then builds the HTTP transport.

    ``api_key`` is sent as a header. The endpoint must stay keyless; validation
    rejects a key embedded in the URL.
    """
    _validate_endpoint(endpoint)
    return HttpxJsonRpc(api_key=api_key, clock=clock)


async def open_websocket(
    url: str,
    *,
    stream: str,
    api_key: SecretStr | None = None,
    clock: Clock | None = None,
) -> AsyncIterator[object]:
    """Open one read-only websocket and yield each decoded inbound message.

    ``stream`` names the feed (portal or logs) so a test double can route frames.
    The real opener does not use it beyond requiring the caller to name the feed.
    ``api_key``, when set, is the RPC provider key and is sent only as a header.
    """
    del stream
    _validate_endpoint(url)
    used = clock if clock is not None else WallClock()
    context, socket = await _enter_socket(url, headers=auth_headers(api_key), clock=used)
    try:
        async for message in socket:
            yield message
    finally:
        await context.__aexit__(None, None, None)


_ACK_TIMEOUT_S = 15.0
_END: object = object()
_RECONNECT_BASE_S = 1.0
_RECONNECT_CAP_S = 60.0
_DEFAULT_SILENCE_S = 60.0
_DEFAULT_OUTAGE_S = 600.0
_DEFAULT_AUTH_FAILS = 3
_SUBSCRIPTION_METHODS = frozenset({"subscribeNewToken", "subscribeMigration", "logsSubscribe"})
_AUTH_STATUSES = frozenset({401, 403})
_PORTAL_FORBIDDEN_BASE_S = 30.0
_PORTAL_FORBIDDEN_CAP_S = 600.0


class FeedHalted(RuntimeError):
    """The live feed stopped after a sustained outage or repeated auth failures."""


def _reconnect_delay_s(attempt: int, jitter_unit: float) -> float:
    """Backoff for reconnect attempt ``attempt`` (1-based): 1s, 2s, 4s, capped at 60s.

    ``jitter_unit`` is in ``[0, 1)`` and adds at most one second, still under the cap.
    """
    base = _RECONNECT_BASE_S
    for _ in range(max(attempt - 1, 0)):
        base *= 2.0
        if base >= _RECONNECT_CAP_S:
            return _RECONNECT_CAP_S
    extra = jitter_unit if 0.0 <= jitter_unit < 1.0 else 0.0
    if base + extra > _RECONNECT_CAP_S:
        return _RECONNECT_CAP_S
    return base + extra


def _portal_forbidden_delay_s(attempt: int, jitter_unit: float) -> float:
    """PumpPortal 403 backoff: 30s, 60s, 120s, ... capped at 10 minutes.

    ``jitter_unit`` in ``[0, 1)`` adds at most ten percent, still under the cap.
    """
    base = _PORTAL_FORBIDDEN_BASE_S
    for _ in range(max(attempt - 1, 0)):
        base *= 2.0
        if base >= _PORTAL_FORBIDDEN_CAP_S:
            return _PORTAL_FORBIDDEN_CAP_S
    extra = 0.0
    if isinstance(jitter_unit, (int, float)) and not isinstance(jitter_unit, bool):
        unit = float(jitter_unit)
        if 0.0 <= unit < 1.0 and base < _PORTAL_FORBIDDEN_CAP_S:
            extra = base * 0.1 * unit
    total = base + extra
    if total > _PORTAL_FORBIDDEN_CAP_S:
        return _PORTAL_FORBIDDEN_CAP_S
    return total


def _status_in(exc: BaseException) -> int | None:
    """HTTP status carried by a redacted feed error, if it names one."""
    text = str(exc)
    for code in (401, 403, 429):
        if f"status={code}" in text:
            return code
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    return None


def _safe_exc(exc: BaseException) -> str:
    """Type plus a short message. A URL or key-looking message contributes the type only."""
    text = str(exc).replace("\n", " ").strip()
    lowered = text.lower()
    if "://" in text or "api-key" in lowered or "api_key" in lowered:
        return type(exc).__name__
    if not text:
        return type(exc).__name__
    return f"{type(exc).__name__}: {text[:160]}"


def _matcher_for(frame: Mapping[str, object]) -> Callable[[dict[str, object]], bool]:
    if frame.get("method") == "logsSubscribe":
        return _is_rpc_response(frame.get("id"))
    return _is_portal_ack


class WebsocketSession:
    """One persistent read-only websocket: subscription frames out, data frames in.

    The two subscription channels (PumpPortal, Solana logs) are websockets, not
    HTTP: a subscription is written to the socket and its acknowledgement read
    back from the same socket, interleaved with the data frames the subscription
    produces. A single reader task owns the socket. :meth:`send` registers the
    response it awaits (a predicate over decoded frames); the reader hands a
    matching frame to the waiter and queues every other frame for
    :meth:`frames`, so a data frame that arrives while a subscription is being
    acknowledged is buffered, never consumed as the acknowledgement.

    With ``reconnect``, a close, a read error, or ``silence_s`` without a frame
    drops the socket, waits with exponential backoff, connects again and
    resends the subscriptions. 401 and 403 count toward ``auth_fail_limit``.
    429 stays on that backoff. A down stretch of ``outage_s``, or that many
    auth failures, raises :class:`FeedHalted` instead of looping forever.
    """

    def __init__(
        self,
        url: str,
        *,
        clock: Clock | None = None,
        connect_fn: Callable[..., Any] | None = None,
        api_key: SecretStr | None = None,
        reconnect: bool = False,
        name: str = "websocket",
        silence_s: float = _DEFAULT_SILENCE_S,
        outage_s: float = _DEFAULT_OUTAGE_S,
        auth_fail_limit: int = _DEFAULT_AUTH_FAILS,
        rng: Any | None = None,
        note: Callable[[str], None] | None = None,
    ) -> None:
        _validate_endpoint(url)
        self._url = url
        self._clock = clock if clock is not None else WallClock()
        self._connect_fn = connect_fn
        self._headers = auth_headers(api_key)
        self._reconnect = reconnect
        self._name = name
        self._silence_s = silence_s
        self._outage_s = outage_s
        self._auth_fail_limit = auth_fail_limit
        self._rng = rng if rng is not None else make_rng()
        self._context: Any = None
        self._socket: Any = None
        self._reader: asyncio.Task[None] | None = None
        self._data: asyncio.Queue[object] = asyncio.Queue()
        self._waiter: (
            tuple[Callable[[dict[str, object]], bool], asyncio.Future[dict[str, object]]] | None
        ) = None
        self._send_lock = asyncio.Lock()
        self._failure: BaseException | None = None
        self._closed = False
        self._connected = False
        self._ever_connected = False
        self._ready = asyncio.Event()
        self._stopped = asyncio.Event()
        self._subscriptions: list[dict[str, object]] = []
        self._outage_since: float | None = None
        self._last_activity: float | None = None
        self.disconnects = 0
        self.reconnects = 0
        self.auth_failures = 0
        self.silence_trips = 0
        self._note = note
        self._portal_forbidden = 0
        self._transient_down = False
        self._last_transient = False
        self._portal_transient = name == "pumpportal"

    def _mono(self) -> float:
        mono = getattr(self._clock, "monotonic", None)
        if callable(mono):
            return float(mono())
        now = getattr(self._clock, "now", None)
        if callable(now):
            return float(now())
        return 0.0

    def block_reason(self) -> str | None:
        """Why new entries must wait, or None when this socket is up and fresh.

        Before the first successful connect the desk is still starting, so
        entries are not paused. After that, a dropped socket or a silence
        longer than ``silence_s`` pauses them.
        """
        if self._transient_down and not self._connected:
            return "disconnected"
        if not self._ever_connected:
            return None
        if not self._connected:
            return "disconnected"
        last = self._last_activity
        if last is None:
            return None
        if self._mono() - last >= self._silence_s:
            return "stale"
        return None

    async def _ensure(self) -> Any:
        if self._reader is None:
            self._reader = asyncio.create_task(self._read())
        await self._wait_ready()
        if self._socket is None:
            raise self._failure or ConnectionError("websocket closed")
        return self._socket

    async def _yield_once(self) -> None:
        """Let a waiting sender observe the open socket before the read loop starts."""
        yielder = getattr(self._clock, "yield_to_loop", None)
        if callable(yielder):
            await yielder()
            return
        await self._clock.sleep(0)

    async def _wait_ready(self) -> None:
        if not self._ready.is_set():
            await self._ready.wait()
        if self._socket is not None:
            return
        if self._failure is not None:
            raise self._failure
        raise ConnectionError("websocket closed")

    async def _read(self) -> None:
        try:
            while not self._closed:
                try:
                    halted = await self._connect_until_up()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._fail(exc)
                    return
                if halted is not None or self._closed:
                    if halted is not None:
                        self._fail(halted)
                    return
                await self._yield_once()
                try:
                    await self._consume()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    await self._drop_socket()
                    self._ready.clear()
                    if self._closed or not self._reconnect:
                        self._fail(exc)
                        return
                    halted = await self._after_drop(exc)
                    if halted is not None:
                        self._fail(halted)
                        return
        finally:
            self._finish_reader()

    def _fail(self, exc: BaseException) -> None:
        self._failure = exc
        self._connected = False
        self._stopped.set()
        # Wake a sender blocked in _ensure. The socket is already gone, so it raises.
        self._ready.set()
        if not self._reconnect:
            log.warning("websocket session read failed (%s)", type(exc).__name__)

    def _finish_reader(self) -> None:
        waiter = self._waiter
        self._waiter = None
        if waiter is not None and not waiter[1].done():
            failure = self._failure
            if failure is None:
                failure = ConnectionError("websocket closed before its response arrived")
            waiter[1].set_exception(failure)
        self._stopped.set()
        self._data.put_nowait(_END)

    async def _connect_until_up(self) -> FeedHalted | None:
        while not self._closed:
            try:
                await self._open_socket()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                halted = await self._after_drop(exc)
                if halted is not None:
                    return halted
                continue
            try:
                if self.disconnects:
                    await self._replay_subscriptions()
                self._mark_up()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await self._drop_socket()
                halted = await self._after_drop(exc)
                if halted is not None:
                    return halted
                continue
            return None
        return None

    async def _after_drop(self, exc: BaseException) -> FeedHalted | None:
        """Count one drop. Reconnect sleeps; a halt returns without another attempt."""
        if not self._reconnect:
            raise exc
        halted = self._note_drop(exc)
        if halted is not None:
            return halted
        if self._last_transient:
            await self._clock.sleep(
                _portal_forbidden_delay_s(self._portal_forbidden, self._jitter())
            )
            return None
        await self._clock.sleep(_reconnect_delay_s(self.disconnects, self._jitter()))
        since = self._outage_since
        if since is not None and self._mono() - since >= self._outage_s:
            return FeedHalted(
                f"websocket outage exceeded {self._outage_s:.0f}s "
                f"name={self._name} disconnects={self.disconnects}"
            )
        return None

    def _jitter(self) -> float:
        draw = self._rng.random()
        if isinstance(draw, bool) or not isinstance(draw, (int, float)):
            return 0.0
        unit = float(draw)
        if unit < 0.0 or unit >= 1.0:
            return 0.0
        return unit

    async def _open_socket(self) -> None:
        self._context, self._socket = await _enter_socket(
            self._url,
            headers=self._headers,
            clock=self._clock,
            connect_fn=self._connect_fn,
        )

    def _mark_up(self) -> None:
        now = self._mono()
        self._connected = True
        self._ever_connected = True
        self._last_activity = now
        if self.disconnects:
            self.reconnects += 1
            self.auth_failures = 0
            self._outage_since = None
            if self._portal_forbidden:
                self._emit_note("pumpportal websocket recovered")
                self._portal_forbidden = 0
            self._transient_down = False
            log.info(
                "websocket reconnected name=%s count=%d",
                self._name,
                self.reconnects,
            )
        self._ready.set()

    def _emit_note(self, text: str) -> None:
        note = self._note
        if note is None:
            return
        try:
            note(text)
        except Exception:
            log.warning("feed note failed")

    def _note_drop(self, exc: BaseException) -> FeedHalted | None:
        self.disconnects += 1
        self._connected = False
        self._last_transient = False
        now = self._mono()
        if self._outage_since is None:
            self._outage_since = now
        status = _status_in(exc)
        if status == 403 and self._portal_transient:
            self._portal_forbidden += 1
            self._transient_down = True
            self._last_transient = True
            delay = _portal_forbidden_delay_s(self._portal_forbidden, 0.0)
            log.warning(
                "pumpportal websocket 403 attempt=%d delay_s=%.0f",
                self._portal_forbidden,
                delay,
            )
            if self._portal_forbidden == 1:
                self._emit_note("pumpportal websocket 403; retrying")
            return None
        if status in _AUTH_STATUSES:
            self.auth_failures += 1
            log.warning(
                "websocket auth failure name=%s status=%s count=%d",
                self._name,
                status,
                self.auth_failures,
            )
            if self.auth_failures >= self._auth_fail_limit:
                return FeedHalted(
                    f"websocket auth failed name={self._name} "
                    f"status={status} count={self.auth_failures}"
                )
        else:
            log.warning(
                "websocket disconnected name=%s (%s) count=%d",
                self._name,
                _safe_exc(exc),
                self.disconnects,
            )
        if now - self._outage_since >= self._outage_s:
            return FeedHalted(
                f"websocket outage exceeded {self._outage_s:.0f}s "
                f"name={self._name} disconnects={self.disconnects}"
            )
        return None

    async def _consume(self) -> None:
        socket = self._socket
        if socket is None:
            raise ConnectionError("websocket closed")
        watch = asyncio.create_task(self._watch()) if self._reconnect else None
        try:
            async for message in socket:
                self._note_activity()
                payload = _object_payload(message)
                waiter = self._waiter
                if waiter is not None and waiter[0](payload):
                    self._waiter = None
                    if not waiter[1].done():
                        waiter[1].set_result(payload)
                    continue
                await self._data.put(payload)
        finally:
            if watch is not None:
                watch.cancel()
                await asyncio.gather(watch, return_exceptions=True)
        if self._reconnect and not self._closed:
            raise ConnectionError("websocket closed")

    def _note_activity(self) -> None:
        self._last_activity = self._mono()

    async def _watch(self) -> None:
        step = self._silence_s if self._silence_s < 1.0 else 1.0
        while not self._closed:
            await self._clock.sleep(step)
            if self._closed or not self._connected:
                continue
            last = self._last_activity
            if last is None or self._mono() - last < self._silence_s:
                continue
            self.silence_trips += 1
            log.warning(
                "websocket silent name=%s seconds=%.0f count=%d",
                self._name,
                self._silence_s,
                self.silence_trips,
            )
            await self._drop_socket()

    async def _replay_subscriptions(self) -> None:
        for frame in list(self._subscriptions):
            socket = self._socket
            if socket is None:
                raise ConnectionError("websocket closed")
            await socket.send(json.dumps(frame))
            await self._read_matching(_matcher_for(frame))

    async def _read_matching(self, matcher: Callable[[dict[str, object]], bool]) -> None:
        socket = self._socket
        if socket is None:
            raise ConnectionError("websocket closed")
        async for message in socket:
            self._note_activity()
            payload = _object_payload(message)
            if matcher(payload):
                return
            await self._data.put(payload)
        raise ConnectionError("websocket closed before its response arrived")

    async def _drop_socket(self) -> None:
        self._connected = False
        context, socket = self._context, self._socket
        self._context = None
        self._socket = None
        if socket is not None:
            close = getattr(socket, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    log.debug("websocket close raised", exc_info=True)
        if context is not None:
            try:
                await context.__aexit__(None, None, None)
            except Exception:
                log.debug("websocket context close raised", exc_info=True)

    def _remember(self, frame: Mapping[str, object]) -> None:
        method = frame.get("method")
        if method not in _SUBSCRIPTION_METHODS:
            return
        kept = [item for item in self._subscriptions if item.get("method") != method]
        kept.append(dict(frame))
        self._subscriptions = kept

    async def send(
        self,
        frame: dict[str, object],
        *,
        is_response: Callable[[dict[str, object]], bool],
    ) -> dict[str, object]:
        """Write ``frame`` and return the first inbound frame ``is_response`` accepts."""
        async with self._send_lock:
            socket = await self._ensure()
            future: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
            self._waiter = (is_response, future)
            try:
                await socket.send(json.dumps(frame))
                async with self._clock.timeout(_ACK_TIMEOUT_S):
                    ack = await future
            finally:
                if self._waiter is not None and self._waiter[1] is future:
                    self._waiter = None
            self._remember(frame)
            return ack

    async def frames(self) -> AsyncIterator[object]:
        """Yield data frames in arrival order; end (or raise) when the socket does."""
        await self._ensure()
        while True:
            item = await self._data.get()
            if item is _END:
                if self._failure is not None:
                    raise self._failure
                return
            yield item

    async def aclose(self) -> None:
        self._closed = True
        self._stopped.set()
        self._ready.set()
        await self._drop_socket()
        if self._reader is not None:
            self._reader.cancel()
            await asyncio.gather(self._reader, return_exceptions=True)
            self._reader = None


def _is_portal_ack(payload: dict[str, object]) -> bool:
    """PumpPortal subscription ack: a ``message`` frame that is not a data frame."""
    return "message" in payload and "txType" not in payload


def _is_rpc_response(request_id: object) -> Callable[[dict[str, object]], bool]:
    """JSON-RPC response matcher: same id, carrying a result or an error."""

    def matches(payload: dict[str, object]) -> bool:
        return payload.get("id") == request_id and ("result" in payload or "error" in payload)

    return matches


class RoutedReadTransport:
    """A :class:`ReadTransport` that routes each method to the channel carrying it.

    Portal subscriptions and ``logsSubscribe`` are websocket-only methods: they
    are sent over their persistent :class:`WebsocketSession` and the
    acknowledgement is read back from that socket. Every other allowlisted call
    is a plain JSON-RPC POST over the injected HTTP transport. The read-only
    boundary still gates every method before this transport is invoked; routing
    changes the channel, never the destination set.
    """

    def __init__(
        self,
        *,
        http: ReadTransport,
        portal: WebsocketSession,
        logs: WebsocketSession,
    ) -> None:
        self._http = http
        self._portal = portal
        self._logs = logs

    async def send(self, url: str, frame: dict[str, object]) -> object:
        method = frame.get("method")
        if method in ALLOWED_PORTAL_METHODS:
            return await self._portal.send(frame, is_response=_is_portal_ack)
        if method == "logsSubscribe":
            return await self._logs.send(frame, is_response=_is_rpc_response(frame.get("id")))
        return await self._http.send(url, frame)

    def portal_frames(self) -> AsyncIterator[object]:
        """The portal session's data frames (creations and migrations)."""
        return self._portal.frames()

    def logs_frames(self) -> AsyncIterator[object]:
        """The logs session's data frames (logsNotification payloads)."""
        return self._logs.frames()

    def entry_block(self) -> str | None:
        """Why new entries must wait, or None when both sockets are up and fresh."""
        parts: list[str] = []
        for name, session in (("pumpportal", self._portal), ("logs", self._logs)):
            why = session.block_reason()
            if why:
                parts.append(f"{name} {why}")
        if not parts:
            return None
        return ", ".join(parts)

    def counter_text(self) -> str:
        """Reconnect counters for the live-paper progress line."""
        return (
            f" portal_disconnects={self._portal.disconnects}"
            f" portal_reconnects={self._portal.reconnects}"
            f" logs_disconnects={self._logs.disconnects}"
            f" logs_reconnects={self._logs.reconnects}"
        )

    async def aclose(self) -> None:
        await self._portal.aclose()
        await self._logs.aclose()


class FeedGate:
    """Live-paper view of the two sockets. Bound once the transport exists."""

    def __init__(self) -> None:
        self._block: Callable[[], str | None] = lambda: None
        self._counters: Callable[[], str] = lambda: ""

    def bind(self, block: Callable[[], str | None], counters: Callable[[], str]) -> None:
        self._block = block
        self._counters = counters

    def block_reason(self) -> str | None:
        reason = self._block()
        if reason is None:
            return None
        text = str(reason).strip()
        return text or None

    def counters(self) -> str:
        return self._counters()


class Arrival(NamedTuple):
    """One decoded inbound frame, or the end of one socket, stamped with its arrival time.

    ``payload`` is None only on a socket's final arrival. ``failure`` is set when the
    socket ended by raising instead of closing.
    """

    stream: str
    ts: float
    payload: dict[str, object] | None = None
    failure: BaseException | None = None


async def read_arrivals(
    frames: AsyncIterator[object],
    *,
    stream: str,
    now: Callable[[], float],
    inbox: asyncio.Queue[Arrival],
    wake: asyncio.Event,
) -> None:
    """Drain one socket into ``inbox`` as ``Arrival`` records, then mark its end.

    Runs as its own task. Every queued arrival sets ``wake`` so the consumer can wait on
    both sockets at once. The consumer waits only on ``wake`` and ``inbox``, so a consumer
    timeout never cancels the socket generator and a quiet socket is not finalised. A decode
    failure or socket error is queued as the last arrival and re-raised by the consumer.
    Cancellation is not caught; it ends the task at shutdown.
    """
    try:
        async for message in frames:
            ts = now()
            await inbox.put(Arrival(stream, ts, _object_payload(message)))
            wake.set()
    except Exception as exc:
        await inbox.put(Arrival(stream, now(), failure=exc))
        wake.set()
        return
    await inbox.put(Arrival(stream, now()))
    wake.set()


class RecordingJsonRpc:
    """Read transport that records getTransaction responses before returning them.

    ``rpc`` and ``portal`` go through ``ReadOnlyBoundary``, which refuses any
    method outside its allowlist before the inner transport is called. A
    getTransaction response is recorded as a transaction frame
    ``{signature, response}`` so a rebuild can answer that read from the feed.
    Other allowlisted methods are not feed frames: a rebuild refuses unknown
    streams, and a subscribe response does not produce an observation.
    """

    def __init__(
        self,
        endpoint: str,
        transport: ReadTransport,
        recorder: _FrameRecorder | None,
        clock: Clock,
    ) -> None:
        del clock
        self._inner = transport
        self._recorder = recorder
        self._boundary = ReadOnlyBoundary(endpoint=endpoint, transport=self)

    async def send(self, url: str, frame: dict[str, object]) -> object:
        response = await self._inner.send(url, frame)
        self._record_transaction(frame, response)
        return response

    async def rpc(self, method: str, params: list[object]) -> object:
        return await self._boundary.rpc(method, params)

    async def portal(self, method: str) -> object:
        return await self._boundary.portal(method)

    def _record_transaction(self, frame: Mapping[str, object], response: object) -> None:
        if self._recorder is None or frame.get("method") != "getTransaction":
            return
        params = frame.get("params")
        signature = params[0] if isinstance(params, list) and params else None
        if not isinstance(signature, str) or not isinstance(response, dict):
            return
        self._recorder.record_frame(
            {
                "stream": TRANSACTION_STREAM,
                "payload": {"signature": signature, "response": response},
            }
        )
