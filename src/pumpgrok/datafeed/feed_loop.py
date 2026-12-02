"""run --record session and live serve paper cycles.

The dataset recorder lives at the dataset directory. Portal and logs frames are
recorded before they are pumped, and the clock is pinned to the frame's arrival
ts for the whole pump, so each observation is stamped with that ts rather than
a later processing time. Exactly one config frame records the WatchSet capacity.
getTransaction responses are recorded by the JSON-RPC wrapper during the pump,
at that same ts.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import tempfile
import traceback
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, closing
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit, urlunsplit

from pydantic import SecretStr

from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed import transport as feed_transport
from pumpgrok.datafeed.bridge import build_observation_bridge
from pumpgrok.datafeed.logs import PUMP_PROGRAM_ID, LogsFeed
from pumpgrok.datafeed.mintbook import MintBook
from pumpgrok.datafeed.portal import PortalFeed
from pumpgrok.datafeed.readonly import ReadOnlyBoundary, ReadTransport
from pumpgrok.datafeed.resync import RollingWindowLimiter
from pumpgrok.datafeed.transport import Arrival, FeedHalted, RecordingJsonRpc, read_arrivals
from pumpgrok.datafeed.watchset import MintHold, WatchSet
from pumpgrok.events.models import Event
from pumpgrok.events.sources import SourceSupervisor
from pumpgrok.replay.clock import Clock, format_ts_utc
from pumpgrok.replay.live_recorder import (
    CONFIG_STREAM,
    LOGS_STREAM,
    PORTAL_STREAM,
    LiveRecorder,
)
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.supervisor.live_paper import build_live_paper_root

log = logging.getLogger(__name__)

# The WatchSet capacity a recording admits with. One config frame persists it.
WATCH_CAPACITY = 64
_POLL_S = 0.05
_RATE_LIMIT = 10_000
_RATE_WINDOW_S = 10.0
_MAX_AGE_S = 10.0
# Fresh mints stay priced for _MAX_AGE_S. The book is much larger than a
# launch burst so a fifth new mint cannot kill the process; the oldest row
# is dropped when the cap is full (LivePriceSource.observe).
_MAX_OBSERVATIONS = 256
_INBOX_DEPTH = 16
# First skip, then every 32nd, so a repeating frame error stays visible
# without a line per frame.
_SKIP_LOG_EVERY = 32


class PinnedClock:
    """A clock whose ``now`` stays at the frame arrival ts until ``release``."""

    def __init__(self, inner: Clock) -> None:
        self._inner = inner
        self._pinned: float | None = None

    def pin(self, ts: float) -> None:
        self._pinned = ts

    def release(self) -> None:
        self._pinned = None

    def now(self) -> float:
        if self._pinned is not None:
            return self._pinned
        return self._inner.now()

    def monotonic(self) -> float:
        return self._inner.monotonic()

    def utc_iso(self) -> str:
        return format_ts_utc(self.now())

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)

    def timeout(self, seconds: float) -> AbstractAsyncContextManager[None]:
        return self._inner.timeout(seconds)


def recorder_factory(dataset_dir: Path, *, clock: Clock) -> LiveRecorder:
    """Default dataset recorder. Tests replace this to log call order."""
    return LiveRecorder(dataset_dir, clock=clock)


def _ws_url(endpoint: str) -> str:
    """The websocket form of an https RPC endpoint. Query and userinfo are dropped."""
    parts = urlsplit(endpoint)
    scheme = "wss" if parts.scheme == "https" else parts.scheme
    return urlunsplit((scheme, parts.netloc, parts.path, "", ""))


def _portal_allowed(payload: dict[str, object], mints: frozenset[str] | None) -> bool:
    """True when the portal frame may be admitted. A filter drops every other mint."""
    if mints is None:
        return True
    mint = payload.get("mint")
    return isinstance(mint, str) and mint in mints


class _PushFrames:
    """One frame is pushed, then pump_once reads it. An empty pull is a programming error."""

    def __init__(self) -> None:
        self._pending: deque[object] = deque()

    def push(self, frame: object) -> None:
        self._pending.append(frame)

    async def next_frame(self) -> object:
        if not self._pending:
            raise AssertionError("pump_once with no pushed frame")
        return self._pending.popleft()

    async def reconnect(self) -> None:
        return None


async def _no_event_consumers(_event: Event) -> None:
    """Curve ticks reach the dataset through the recorder, not an event consumer."""


_bus_drops: dict[str, int] = {}


def _refuse_dead_letter(event: Event) -> None:
    """A full lane must not abort the recording pump. The frame is already stored."""
    kind = str(event.kind)
    count = _bus_drops.get(kind, 0) + 1
    _bus_drops[kind] = count
    if count == 1 or count % _SKIP_LOG_EVERY == 0:
        log.warning("record bus dropped %s count=%d", kind, count)


def _take_next(inboxes: dict[str, asyncio.Queue[Arrival]], last: str) -> Arrival | None:
    """The next queued arrival. The socket after ``last`` goes first, so a burst on one socket
    yields to the other on every turn."""
    other = LOGS_STREAM if last == PORTAL_STREAM else PORTAL_STREAM
    for stream in (other, last):
        inbox = inboxes[stream]
        if not inbox.empty():
            return inbox.get_nowait()
    return None


async def _wait_for_arrival(wake: asyncio.Event, clock: PinnedClock, seconds: float) -> None:
    """Wait until a reader queues an arrival, or ``seconds`` pass on ``clock``."""
    try:
        async with clock.timeout(seconds):
            await wake.wait()
    except TimeoutError:
        return


async def _aclose(agen: AsyncIterator[object]) -> None:
    """Close an async generator. aiter() is typed as AsyncIterator, which has no aclose."""
    close = getattr(agen, "aclose", None)
    if close is None:
        return
    await close()


async def _apply(
    feed: PortalFeed | LogsFeed,
    frames: _PushFrames,
    payload: dict[str, object],
) -> None:
    frames.push(payload)
    await feed.pump_once()


class _SkipLog:
    """Rate-limited count of frames the pump skipped, keyed by stream."""

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    def note(self, stream: str, exc: BaseException) -> None:
        count = self.counts.get(stream, 0) + 1
        self.counts[stream] = count
        if count != 1 and count % _SKIP_LOG_EVERY != 0:
            return
        log.warning(
            "live frame skipped (%s %s) count=%d: %s | %s",
            stream,
            type(exc).__name__,
            count,
            exc,
            _short_exc(exc),
        )


def _short_exc(exc: BaseException) -> str:
    """The exception message plus the last few traceback lines, on one line."""
    lines = traceback.format_exception(type(exc), exc, exc.__traceback__)
    kept = [line.strip() for line in lines if line.strip()]
    return " ".join(kept[-3:])[:500]


_SKIP_LOG = _SkipLog()


def _journal_feed_halt(store: Any, clock: Clock, reason: str) -> None:
    """One source=paper note naming why the desk stopped. The process then exits."""
    ts_utc = format_ts_utc(clock.now())
    store.append(
        ts_utc=ts_utc,
        source="paper",
        correlation_id="desk",
        idempotency_key=f"feed-halt|{ts_utc}",
        type="JournalNote",
        payload={
            "source": "paper",
            "seat": "desk",
            "note_kind": "note",
            "text": f"feed halted: {reason}"[:500],
            "refs": [],
        },
    )


def _journal_feed_note(store: Any, clock: Clock, text: str) -> None:
    """One source=paper note. A ledger error must not take the socket down."""
    ts_utc = format_ts_utc(clock.now())
    try:
        store.append(
            ts_utc=ts_utc,
            source="paper",
            correlation_id="desk",
            idempotency_key=f"feed-note|{ts_utc}|{text[:40]}",
            type="JournalNote",
            payload={
                "source": "paper",
                "seat": "desk",
                "note_kind": "note",
                "text": text[:500],
                "refs": [],
            },
        )
    except Exception:
        log.warning("feed journal note failed")


def note_frame_skip(stream: str, exc: BaseException) -> None:
    """Record one skipped frame. The message and a short traceback are rate-limited."""
    _SKIP_LOG.note(stream, exc)


async def _deliver_frame(
    *,
    arrival: Arrival,
    recorder: LiveRecorder,
    portal: PortalFeed,
    logs: LogsFeed,
    portal_frames: _PushFrames,
    logs_frames: _PushFrames,
    mints: frozenset[str] | None,
) -> None:
    """Record and pump one frame. A bad frame is logged and skipped."""
    payload = arrival.payload
    if payload is None:
        return
    try:
        recorder.record_frame({"stream": arrival.stream, "payload": payload})
        if arrival.stream != PORTAL_STREAM:
            await _apply(logs, logs_frames, payload)
        elif _portal_allowed(payload, mints):
            await _apply(portal, portal_frames, payload)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        # One bad frame must not take the desk down. Risk refusals are
        # raised inside a seat, not here.
        note_frame_skip(arrival.stream, exc)


async def _pump(
    *,
    clock: PinnedClock,
    arrivals: Clock,
    deadline: float,
    portal: PortalFeed,
    logs: LogsFeed,
    recorder: LiveRecorder,
    portal_frames: _PushFrames,
    logs_frames: _PushFrames,
    portal_socket: AsyncIterator[object],
    logs_socket: AsyncIterator[object],
    mints: frozenset[str] | None,
) -> None:
    """Feed each arrival to its feed, alternating between sockets, until the deadline or both end.

    Each socket is drained by its own reader task into its own bounded inbox. When both have
    arrivals queued, the turn passes to the other socket, so a burst on one cannot run ahead
    of the other. A quiet poll never cancels a socket. A frame is recorded and pumped while the
    clock is pinned to its arrival ts, and the pin releases before the next arrival is taken.
    """
    wake = asyncio.Event()
    inboxes: dict[str, asyncio.Queue[Arrival]] = {
        PORTAL_STREAM: asyncio.Queue(maxsize=_INBOX_DEPTH),
        LOGS_STREAM: asyncio.Queue(maxsize=_INBOX_DEPTH),
    }
    readers = [
        asyncio.create_task(
            read_arrivals(
                portal_socket,
                stream=PORTAL_STREAM,
                now=arrivals.now,
                inbox=inboxes[PORTAL_STREAM],
                wake=wake,
            )
        ),
        asyncio.create_task(
            read_arrivals(
                logs_socket,
                stream=LOGS_STREAM,
                now=arrivals.now,
                inbox=inboxes[LOGS_STREAM],
                wake=wake,
            )
        ),
    ]
    open_streams = {PORTAL_STREAM, LOGS_STREAM}
    last = LOGS_STREAM
    try:
        while open_streams:
            remaining = deadline - clock.monotonic()
            if remaining <= 0:
                break
            arrival = _take_next(inboxes, last)
            if arrival is None:
                await _wait_for_arrival(wake, clock, min(_POLL_S, remaining))
                wake.clear()
                continue
            last = arrival.stream
            payload = arrival.payload
            if payload is None:
                if arrival.failure is not None:
                    if isinstance(arrival.failure, FeedHalted):
                        log.error(
                            "live paper feed halted (%s): %s",
                            arrival.stream,
                            arrival.failure,
                        )
                        raise arrival.failure
                    log.error(
                        "live paper feed halted (%s %s)",
                        arrival.stream,
                        type(arrival.failure).__name__,
                    )
                    break
                open_streams.discard(arrival.stream)
                continue
            clock.pin(arrival.ts)
            try:
                await _deliver_frame(
                    arrival=arrival,
                    recorder=recorder,
                    portal=portal,
                    logs=logs,
                    portal_frames=portal_frames,
                    logs_frames=logs_frames,
                    mints=mints,
                )
            finally:
                clock.release()
    finally:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        await _aclose(portal_socket)
        await _aclose(logs_socket)


async def _record_session(
    dataset_dir: Path,
    *,
    duration_s: float,
    mints: frozenset[str] | None,
    clock: Clock,
    transport: ReadTransport,
    recorder_factory: Callable[..., LiveRecorder],
    endpoint: str,
    budget: RiskBudget,
    limits: EngineLimits,
    rng_seed: int,
    max_age_s: float,
    max_observations: int,
    portal_ws_url: str,
    api_key: SecretStr | None = None,
) -> Path:
    pinned = PinnedClock(clock)
    recorder = recorder_factory(dataset_dir, clock=pinned)
    recorder.record_frame({"stream": CONFIG_STREAM, "payload": {"watch_capacity": WATCH_CAPACITY}})
    rpc = RecordingJsonRpc(endpoint, transport, recorder, pinned)
    started = pinned.monotonic()
    deadline = started + duration_s
    with tempfile.TemporaryDirectory() as scratch:
        scratch_path = Path(scratch)
        root = await build_live_paper_root(
            mode="paper",
            endpoint=endpoint,
            transport=rpc,
            clock=pinned,
            rng_seed=rng_seed,
            data_dir=scratch_path,
            budget=budget,
            limits=limits,
            max_age_s=max_age_s,
            max_observations=max_observations,
        )
        try:
            boundary = ReadOnlyBoundary(endpoint=endpoint, transport=rpc)
            limiter = RollingWindowLimiter(pinned, limit=_RATE_LIMIT, window_s=_RATE_WINDOW_S)
            watch = WatchSet(max_watched_mints=WATCH_CAPACITY)
            mintbook = MintBook(watch=watch)
            bridge = build_observation_bridge(
                clock=pinned,
                handler=_no_event_consumers,
                dlq=_refuse_dead_letter,
                recorder=recorder,
                price=root.prices,
            )
            portal_frames, logs_frames = _PushFrames(), _PushFrames()
            cursor = scratch_path / "feed-cursor.sqlite"
            with closing(SourceSupervisor(pinned, make_rng(rng_seed), path=cursor)) as supervisor:
                portal = PortalFeed(
                    boundary=boundary,
                    frames=portal_frames,
                    clock=pinned,
                    supervisor=supervisor,
                    mintbook=mintbook,
                    bridge=bridge,
                    limiter=limiter,
                )
                logs = LogsFeed(
                    boundary=boundary,
                    frames=logs_frames,
                    clock=pinned,
                    supervisor=supervisor,
                    watch=watch,
                    bridge=bridge,
                    limiter=limiter,
                )
                await _started(
                    bridge.bus,
                    _pump(
                        clock=pinned,
                        arrivals=clock,
                        deadline=deadline,
                        portal=portal,
                        logs=logs,
                        recorder=recorder,
                        portal_frames=portal_frames,
                        logs_frames=logs_frames,
                        portal_socket=feed_transport.open_websocket(
                            portal_ws_url, stream=PORTAL_STREAM, clock=clock
                        ),
                        logs_socket=feed_transport.open_websocket(
                            _ws_url(endpoint),
                            stream=LOGS_STREAM,
                            api_key=api_key,
                            clock=clock,
                        ),
                        mints=mints,
                    ),
                )
            recorder.seal(portal.gaps, logs.gaps)
        finally:
            root.close()
    return dataset_dir


def record_session(
    dataset_dir: Path,
    *,
    duration_s: float,
    mints: frozenset[str] | None,
    clock: Clock,
    transport: ReadTransport,
    recorder_factory: Callable[..., LiveRecorder],
    endpoint: str,
    budget: RiskBudget,
    limits: EngineLimits,
    rng_seed: int = 0,
    max_age_s: float = _MAX_AGE_S,
    max_observations: int = _MAX_OBSERVATIONS,
    portal_ws_url: str | None = None,
    api_key: SecretStr | None = None,
) -> Path:
    """Record a paper session into ``dataset_dir`` and seal it.

    Runs for ``duration_s`` on ``clock``, or until both frame sources end.
    Returns the sealed directory.
    """
    if isinstance(duration_s, bool) or not isinstance(duration_s, (int, float)) or duration_s <= 0:
        raise ValueError("duration_s must be positive")
    portal_url = portal_ws_url if portal_ws_url is not None else _ws_url(endpoint)
    return asyncio.run(
        _record_session(
            dataset_dir,
            duration_s=float(duration_s),
            mints=mints,
            clock=clock,
            transport=transport,
            recorder_factory=recorder_factory,
            endpoint=endpoint,
            budget=budget,
            limits=limits,
            rng_seed=rng_seed,
            max_age_s=max_age_s,
            max_observations=max_observations,
            portal_ws_url=portal_url,
            api_key=api_key,
        )
    )


async def _paper_cycle(root: object) -> None:
    """One paper cycle: the two portal subscriptions and one logs subscription."""
    boundary = root.boundary  # type: ignore[attr-defined]
    await boundary.portal("subscribeNewToken")
    await boundary.portal("subscribeMigration")
    await boundary.rpc(
        "logsSubscribe",
        [{"mentions": [PUMP_PROGRAM_ID]}, {"commitment": "confirmed"}],
    )


async def _until_stopped(root: object, clock: Clock) -> None:
    """Subscribe once, then wait until SIGTERM or SIGINT.

    The subscriptions are sent once. The wait only checks for a stop signal, so repeated
    cycles never stack server-side subscriptions.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        installed.append(sig)
    try:
        await _paper_cycle(root)
        while not stop.is_set():
            await clock.sleep(1.0)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)


# How long one ``--once`` serve cycle pumps live frames after subscribing.
_ONCE_PUMP_WINDOW_S = 30.0


async def _pump_until_stopped(pump: Coroutine[Any, Any, None]) -> None:
    """Run the serve pump until SIGTERM or SIGINT, or until the pump itself ends."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        installed.append(sig)
    pump_task = asyncio.create_task(pump)
    stop_task = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({pump_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if pump_task.done() and not pump_task.cancelled():
            failure = pump_task.exception()
            if failure is not None:
                raise failure
    finally:
        pump_task.cancel()
        stop_task.cancel()
        await asyncio.gather(pump_task, stop_task, return_exceptions=True)
        for sig in installed:
            loop.remove_signal_handler(sig)


def _bind_stop(stop: asyncio.Event) -> list[signal.Signals]:
    """Point SIGINT and SIGTERM at ``stop``. Signals the loop cannot take are skipped."""
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        installed.append(sig)
    return installed


def _task_error(task: asyncio.Task[object]) -> BaseException | None:
    if task.done() and not task.cancelled():
        return task.exception()
    return None


async def _started(bus: Any, work: Awaitable[None]) -> None:
    """Run ``work`` while ``bus`` delivers. Shutdown runs even when ``work`` fails.

    The live paper root builds the bus and never used to start it. Priority-1
    trades then queued until the lane cap, and the dead-letter sink raised
    ``RuntimeError`` on every later frame. Curve ticks (priority 2) were
    stored and never handed to the strategy.
    """
    await bus.start()
    try:
        await work
    finally:
        await bus.shutdown()


async def _dispatch_pump(
    *,
    once: bool,
    pump: Coroutine[Any, Any, None],
    side: Coroutine[Any, Any, None] | None,
) -> None:
    if side is not None:
        await _run_with_companion(pump, side, until_stopped=not once)
    elif once:
        await pump
    else:
        await _pump_until_stopped(pump)


async def _run_with_companion(
    pump: Coroutine[Any, Any, None],
    companion: Coroutine[Any, Any, None],
    *,
    until_stopped: bool,
) -> None:
    """Run the frame pump and a desk loop together.

    ``until_stopped`` also ends both on SIGTERM or SIGINT. The first failure
    is re-raised after both tasks are cancelled.
    """
    pump_task = asyncio.create_task(pump)
    side_task = asyncio.create_task(companion)
    installed: list[signal.Signals] = []
    stop_task: asyncio.Task[bool] | None = None
    if until_stopped:
        stop = asyncio.Event()
        installed = _bind_stop(stop)
        stop_task = asyncio.create_task(stop.wait())
    waiters: list[Any] = [pump_task, side_task]
    if stop_task is not None:
        waiters.append(stop_task)
    try:
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        failure = _task_error(pump_task) or _task_error(side_task)
        if failure is not None:
            raise failure
    finally:
        for task in (pump_task, side_task, stop_task):
            if task is not None:
                task.cancel()
        pending = [task for task in (pump_task, side_task, stop_task) if task is not None]
        await asyncio.gather(*pending, return_exceptions=True)
        for sig in installed:
            asyncio.get_running_loop().remove_signal_handler(sig)


async def _serve(
    *,
    endpoint: str,
    transport: ReadTransport,
    clock: Clock,
    data_dir: Path,
    budget: RiskBudget,
    limits: EngineLimits,
    once: bool,
    rng_seed: int,
    max_age_s: float,
    max_observations: int,
    portal_ws_url: str | None = None,
    pump_window_s: float | None = None,
    session_factory: Callable[[str], feed_transport.WebsocketSession] | None = None,
    api_key: SecretStr | None = None,
    event_handler: Callable[[Any], Any] | None = None,
    killswitch_dir: Path | None = None,
    companion: Callable[[Any], Coroutine[Any, Any, None]] | None = None,
    on_curve: Callable[[Any], None] | None = None,
    silence_s: float = 60.0,
    outage_s: float = 600.0,
    auth_fail_limit: int = 3,
    feed_gate: Any | None = None,
    hold_mint: MintHold | None = None,
    feed_segment_bytes: int | None = None,
    feed_keep_segments: int | None = None,
) -> int:
    """Serve the live-data paper desk: subscribe on the sockets, then pump them.

    The subscriptions are websocket-only methods, so the boundary's transport is
    the routed one: portal subscriptions go over the PumpPortal socket, the logs
    subscription over the RPC websocket, and plain RPC reads over HTTP. Frames
    arriving on the two sockets are pumped through the same PortalFeed/LogsFeed
    pair the recorder composes, into the live paper root's bridge.
    """
    portal_url = portal_ws_url if portal_ws_url is not None else _ws_url(endpoint)
    logs_url = _ws_url(endpoint)

    def _production_session(url: str) -> feed_transport.WebsocketSession:
        # The provider key authenticates the RPC logs socket only. PumpPortal is not that RPC.
        key = api_key if url == logs_url else None
        name = "logs" if url == logs_url else "pumpportal"
        return feed_transport.WebsocketSession(
            url,
            clock=clock,
            api_key=key,
            reconnect=True,
            name=name,
            silence_s=silence_s,
            outage_s=outage_s,
            auth_fail_limit=auth_fail_limit,
        )

    factory = session_factory if session_factory is not None else _production_session
    routed = feed_transport.RoutedReadTransport(
        http=transport,
        portal=factory(portal_url),
        logs=factory(_ws_url(endpoint)),
    )
    if feed_gate is not None:
        feed_gate.bind(routed.entry_block, routed.counter_text)
    rpc = RecordingJsonRpc(endpoint, routed, None, clock)
    code = 0
    root = await build_live_paper_root(
        mode="paper",
        endpoint=endpoint,
        transport=rpc,
        clock=clock,
        rng_seed=rng_seed,
        data_dir=data_dir,
        budget=budget,
        limits=limits,
        max_age_s=max_age_s,
        max_observations=max_observations,
        handler=cast("Callable[[Event], Awaitable[None]] | None", event_handler),
        killswitch_dir=killswitch_dir,
        on_curve=on_curve,
        feed_segment_bytes=feed_segment_bytes,
        feed_keep_segments=feed_keep_segments,
    )
    portal = getattr(routed, "_portal", None)
    if portal is not None and hasattr(portal, "_note"):
        portal._note = lambda text: _journal_feed_note(root.store, clock, text)
    try:
        pinned = PinnedClock(clock)
        watch = WatchSet(max_watched_mints=WATCH_CAPACITY)
        if hold_mint is not None:
            hold_mint.bind(watch)
        mintbook = MintBook(watch=watch)
        limiter = RollingWindowLimiter(pinned, limit=_RATE_LIMIT, window_s=_RATE_WINDOW_S)
        portal_frames, logs_frames = _PushFrames(), _PushFrames()
        # One supervisor per feed: the pump pins the shared clock to each
        # arrival in turn, and arrivals interleave across the two sockets, so
        # a supervisor shared by both feeds would see the other feed's earlier
        # arrivals as non-monotonic frame timestamps.
        with (
            closing(
                SourceSupervisor(
                    pinned, make_rng(rng_seed), path=data_dir / "portal-feed-cursor.sqlite"
                )
            ) as portal_supervisor,
            closing(
                SourceSupervisor(
                    pinned, make_rng(rng_seed), path=data_dir / "logs-feed-cursor.sqlite"
                )
            ) as logs_supervisor,
        ):
            portal = PortalFeed(
                boundary=root.boundary,
                frames=portal_frames,
                clock=pinned,
                supervisor=portal_supervisor,
                mintbook=mintbook,
                bridge=root.bridge,
                limiter=limiter,
            )
            logs = LogsFeed(
                boundary=root.boundary,
                frames=logs_frames,
                clock=pinned,
                supervisor=logs_supervisor,
                watch=watch,
                bridge=root.bridge,
                limiter=limiter,
            )
            await portal.subscribe()
            await logs.subscribe()
            window = _ONCE_PUMP_WINDOW_S if pump_window_s is None else pump_window_s
            pump = _pump(
                clock=pinned,
                arrivals=clock,
                deadline=pinned.monotonic() + window if once else float("inf"),
                portal=portal,
                logs=logs,
                recorder=root.bridge.recorder,
                portal_frames=portal_frames,
                logs_frames=logs_frames,
                portal_socket=routed.portal_frames(),
                logs_socket=routed.logs_frames(),
                mints=None,
            )
            side = companion(root) if companion is not None else None
            await _started(root.bridge.bus, _dispatch_pump(once=once, pump=pump, side=side))
    except FeedHalted as exc:
        log.error("live paper feed halted: %s", exc)
        _journal_feed_halt(root.store, clock, str(exc))
        code = 1
    finally:
        root.close()
        await routed.aclose()
    return code


def serve_once(
    *,
    endpoint: str,
    transport: ReadTransport,
    clock: Clock,
    data_dir: Path,
    budget: RiskBudget,
    limits: EngineLimits,
    once: bool = True,
    rng_seed: int = 0,
    max_age_s: float = _MAX_AGE_S,
    max_observations: int = _MAX_OBSERVATIONS,
    portal_ws_url: str | None = None,
    pump_window_s: float | None = None,
    session_factory: Callable[[str], feed_transport.WebsocketSession] | None = None,
    api_key: SecretStr | None = None,
    event_handler: Callable[[Any], Any] | None = None,
    killswitch_dir: Path | None = None,
    companion: Callable[[Any], Coroutine[Any, Any, None]] | None = None,
    on_curve: Callable[[Any], None] | None = None,
    silence_s: float = 60.0,
    outage_s: float = 600.0,
    auth_fail_limit: int = 3,
    feed_gate: Any | None = None,
    hold_mint: MintHold | None = None,
    feed_segment_bytes: int | None = None,
    feed_keep_segments: int | None = None,
) -> int:
    """Build the live-data paper root, subscribe on the sockets and pump live frames.

    ``once`` subscribes and pumps for one bounded window (``pump_window_s``,
    default :data:`_ONCE_PUMP_WINDOW_S`). Without it, the pump runs until
    SIGTERM or SIGINT. Returns 0.
    """
    return asyncio.run(
        _serve(
            endpoint=endpoint,
            transport=transport,
            clock=clock,
            data_dir=data_dir,
            budget=budget,
            limits=limits,
            once=once,
            rng_seed=rng_seed,
            max_age_s=max_age_s,
            max_observations=max_observations,
            portal_ws_url=portal_ws_url,
            pump_window_s=pump_window_s,
            session_factory=session_factory,
            api_key=api_key,
            event_handler=event_handler,
            killswitch_dir=killswitch_dir,
            companion=companion,
            on_curve=on_curve,
            silence_s=silence_s,
            outage_s=outage_s,
            auth_fail_limit=auth_fail_limit,
            feed_gate=feed_gate,
            hold_mint=hold_mint,
            feed_segment_bytes=feed_segment_bytes,
            feed_keep_segments=feed_keep_segments,
        )
    )
