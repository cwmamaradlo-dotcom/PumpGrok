"""Continuous live-data paper session.

One long-running process trades on the live PumpPortal and RPC feeds and
appends ``source=paper`` rows to the gate ledger ``var/ledger.sqlite``.
Restart reads that chain back (:func:`recover`) before the next tick, so
open positions, the kill latch and the human autonomy level survive a
crash. Buys go through the intent router, which journals and places
nothing below ``autonomous-paper``. Sells go through the exit rules. Both
reach the paper adapter, so the daily-loss halt, the kill switch and the
risk limits still apply.

The curve-layout entry gate is unchanged: a live RPC buy is still refused
until that gate admits the price. A fill the adapter does accept is
``source=paper`` and counts toward the live gate's paper window. This
module does not sign, does not broadcast, and does not construct a live
adapter.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from pumpgrok.config.settings import ExitsSettings
from pumpgrok.core.adapter import OrderRequest, Side
from pumpgrok.core.errors import OrderRejectedError
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed import transport as datafeed_transport
from pumpgrok.datafeed.curve_read import FRESH_CURVE_S, JupiterMark, RpcCurveReader, accept_fresh
from pumpgrok.datafeed.events import CurveObservation
from pumpgrok.datafeed.price import LivePriceSource
from pumpgrok.datafeed.transport import FeedGate
from pumpgrok.datafeed.watchset import MintHold
from pumpgrok.events.models import Event
from pumpgrok.execution.paper_adapter import PaperAdapter
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.ledger.autonomy import read_autonomy
from pumpgrok.ledger.paths import DESK_DATA_DIR, PAPER_LEDGER_PATH
from pumpgrok.ledger.store import LedgerInconsistent, LedgerStore
from pumpgrok.replay.clock import Clock, WallClock, format_ts_utc, parse_ts_utc
from pumpgrok.replay.rng import make_rng
from pumpgrok.risk.engine import RiskEngine
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.strategies.allocation import Allocation, AllocationError
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.liquidity import sol_meets_liquidity_floor
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor.exit_rules import ExitRules
from pumpgrok.supervisor.held_marks import HeldMarks
from pumpgrok.supervisor.intent_router import IntentRouter
from pumpgrok.supervisor.live_paper import LivePaperRoot, strategy_factory
from pumpgrok.supervisor.recovery import RestoredState, recover
from pumpgrok.supervisor.scheduler.replay_runtime import _await_order
from pumpgrok.supervisor.scheduler.supervisor import ROSTER, SEAT_CADENCES, TICK_S, Supervisor
from pumpgrok.supervisor.seat_task import SeatContext
from pumpgrok.tools.risk.kill_switch import flatten_hook_for

log = logging.getLogger(__name__)

_SNIPER = "bot-04-sniper"
_EXIT = "bot-06-exit"
_RISK = "bot-02-risk"
_SLIPPAGE_BPS = 100
# Trading seats wait long enough that one paper confirmation (at most 20s,
# twice) finishes inside the seat timeout.
_TRADE_CADENCE_S = 20.0
_PRICE_SCALE = 1_000_000
_MAX_RESERVE = 10**24
# Strategy ticks waiting for the next sniper cycle. Newest wins; the book stays bounded.
_TICK_INBOX_CAP = 1024
_PROGRESS_EVERY = 30
# First drop or skip, then every 32nd, so a repeating cause stays visible.
_LOG_EVERY = 32
# Per-mint watermarks and the tape handed to decide(). Both stay bounded.
_MINT_MARK_CAP = 4096
_TAPE_CAP = 4096
# Inside the declared bounds. The operator's active param set overrides it.
_DEFAULT_PARAMS: dict[str, dict[str, Any]] = {"momentum_breakout": {"breakout_bps": 500}}


def _reserve(value: object) -> int | None:
    """A positive integer reserve inside the hard cap, else None."""
    if type(value) is not int or value <= 0 or value > _MAX_RESERVE:
        return None
    return value


def _measured_sol(real: object, virtual: int) -> int | None:
    """Real SOL lamports for the liquidity floor, or recorded ``S`` when absent.

    Zero real SOL is a measurement. A non-integer or negative real figure
    drops the tick. Virtual SOL is only the fallback for fixture ticks that
    never recorded a separate real reserve.
    """
    if real is None:
        return virtual
    if type(real) is not int or real < 0 or real > _MAX_RESERVE:
        return None
    return real


def tick_from_event(event: Event) -> Tick | None:
    """One strategy tick from a curve event, or None when the payload is unusable.

    Token names and other text on the frame are ignored. ``S`` is virtual
    SOL and prices the tick. ``sol_lamports`` is real SOL when the payload
    carries ``real_sol_lamports``, otherwise the recorded ``S`` (fixtures
    store one integer for both). A trade ``sol_amount`` is not a reserve.
    """
    payload = event.payload if str(event.kind) == "curve_tick" else None
    if not isinstance(payload, Mapping):
        return None
    mint = payload.get("mint")
    sol = _reserve(payload.get("S"))
    tokens = _reserve(payload.get("T"))
    if not isinstance(mint, str) or not mint.strip() or sol is None or tokens is None:
        return None
    price = (sol * _PRICE_SCALE) // tokens
    raw_ts = payload.get("ts_utc")
    stamp = raw_ts if isinstance(raw_ts, str) and raw_ts else event.occurred_at
    try:
        ts = parse_ts_utc(stamp)
    except (ValueError, OverflowError, OSError):
        return None
    if price <= 0:
        return None
    measured = _measured_sol(payload.get("real_sol_lamports"), sol)
    if measured is None:
        return None
    return Tick(ts=ts, mint=mint, price_lamports=price, sol_lamports=measured)


def tick_from_observation(observation: CurveObservation) -> Tick | None:
    """One strategy tick from a live curve observation, or None when it cannot be priced."""
    sol = _reserve(observation.s_lamports)
    tokens = _reserve(observation.t_units)
    if sol is None or tokens is None or not observation.mint.strip():
        return None
    price = (sol * _PRICE_SCALE) // tokens
    if price <= 0:
        return None
    try:
        ts = parse_ts_utc(observation.ts_utc)
    except (ValueError, OverflowError, OSError):
        return None
    measured = _measured_sol(observation.real_sol_lamports, sol)
    if measured is None:
        return None
    return Tick(ts=ts, mint=observation.mint, price_lamports=price, sol_lamports=measured)


class TickInbox:
    """Bounded queue of strategy ticks. A full inbox drops the oldest and counts it."""

    def __init__(self, cap: int = _TICK_INBOX_CAP) -> None:
        self.ticks: deque[Tick] = deque()
        self.dropped = 0
        self._cap = cap

    def push(self, tick: Tick) -> None:
        if len(self.ticks) >= self._cap:
            self.ticks.popleft()
            self.dropped += 1
            if self.dropped == 1 or self.dropped % _LOG_EVERY == 0:
                log.warning("paper tick inbox full; dropped %d oldest", self.dropped)
        self.ticks.append(tick)


class _LiveCurves:
    """Exit-rule curve reads over the live price source. No graduation cache.

    A quiet mint ages out of ``prices.curve`` after the live window. The
    fallback is a fresh curve-account read, accepted only inside that same
    window. A stale fallback is not a price.
    """

    def __init__(
        self,
        prices: LivePriceSource,
        *,
        fallback: Any = None,
        clock: Clock | None = None,
        max_age_s: float = FRESH_CURVE_S,
    ) -> None:
        self._prices = prices
        self._fallback = fallback
        self._clock = clock
        self._max_age_s = max_age_s

    async def curve(self, mint: str) -> Any:
        snapshot = await self._prices.curve(mint)
        if snapshot is not None:
            return snapshot
        if self._fallback is None or self._clock is None:
            return None
        fresh = await self._fallback(mint)
        if not isinstance(fresh, CurveSnapshot):
            return None
        return accept_fresh(fresh, now=self._clock.now(), max_age_s=self._max_age_s)

    def last_open_reserves(self, mint: str) -> tuple[int, int] | None:
        del mint
        return None


async def run_guarded_ticks(
    tick: Callable[[], Awaitable[object]],
    sleep: Callable[[float], Awaitable[None]],
    *,
    once: bool,
    max_ticks: int | None = None,
    status: Callable[[], str] | None = None,
) -> int:
    """Run paper ticks. Returns 0, or 1 when the ledger is inconsistent.

    A tick that raises is logged and the desk continues. ``CancelledError``
    propagates. A corrupt ledger stops the loop, fail closed. Risk refusals
    stay inside the seat and are not swallowed here.
    """
    done = 0
    failures = 0
    while True:
        try:
            await tick()
        except asyncio.CancelledError:
            raise
        except LedgerInconsistent:
            log.error("live paper halted: ledger inconsistent")
            return 1
        except Exception as exc:
            failures += 1
            if failures == 1 or failures % _LOG_EVERY == 0:
                log.warning(
                    "live paper tick failed (%s): %s; desk continues (failures=%d)",
                    type(exc).__name__,
                    exc,
                    failures,
                )
        done += 1
        if done % _PROGRESS_EVERY == 0:
            extra = status() if status is not None else ""
            log.info("live paper running ticks=%d%s", done, extra)
        if once or (max_ticks is not None and done >= max_ticks):
            return 0
        await sleep(TICK_S)


class PaperSession:
    """The paper desk for one ledger: supervisor, strategy, router, exits, adapter."""

    def __init__(
        self,
        *,
        store: LedgerStore,
        clock: Clock,
        adapter: PaperAdapter,
        risk: RiskEngine,
        curves: Any,
        budget: RiskBudget,
        exits: ExitsSettings | None = None,
        strategies: dict[str, Any] | None = None,
        strategy_ids: tuple[str, ...] = ("momentum_breakout",),
        params: dict[str, dict[str, Any]] | None = None,
        inbox: deque[Tick] | None = None,
        seat_cadences: Mapping[str, float] | None = None,
        seed: int = 0,
        feed_gate: FeedGate | None = None,
        liquidity_margin_bps: int = 0,
        hold_mint: Any = None,
    ) -> None:
        self._store = store
        self._clock = clock
        self._adapter = adapter
        self._risk = risk
        self._budget = budget
        self._inbox: deque[Tick] = inbox if inbox is not None else deque()
        self._ticks: list[Tick] = []
        self._last_by_mint: OrderedDict[str, float] = OrderedDict()
        self.dropped_ticks = 0
        self.skipped_signals = 0
        self._skip_seq = 0
        self._feed_gate = feed_gate
        self._entries_held = False
        margin = liquidity_margin_bps
        if isinstance(margin, bool) or not isinstance(margin, int) or margin < 0:
            margin = 0
        self._liquidity_margin_bps = margin
        self.waiting_for_liquidity = 0
        merged = {key: dict(value) for key, value in _DEFAULT_PARAMS.items()}
        for key, value in (params or {}).items():
            merged.setdefault(key, {}).update(value)
        self._params = merged
        self._ids = IdFactory(clock, make_rng(seed))
        built = (
            strategies
            if strategies is not None
            else {sid: strategy_factory(sid)(self._params.get(sid, {})) for sid in strategy_ids}
        )
        if not built:
            raise ValueError("paper session needs at least one strategy")
        self._strategies = built
        self._allocation = Allocation(
            desk_budget_lamports=budget.paper_equity_lamports,
            slices_lamports=dict.fromkeys(built, budget.paper_equity_lamports),
        )
        self._router = IntentRouter(
            store=store,
            place=self._place,
            clock=clock,
            source="paper",
            correlation_id="intent-router",
        )
        self._exits = (
            ExitRules(
                store=store,
                curves=curves,
                exits=exits if exits is not None else ExitsSettings(),
                clock=clock,
                place_sell=self._sell,
            )
            if curves is not None
            else None
        )
        if curves is not None and getattr(curves, "_fallback", None) is not None:
            adapter._curve_fallback = curves._fallback
        self._held = (
            HeldMarks(
                adapter=adapter,
                curves=curves,
                store=store,
                clock=clock,
                hold_mint=hold_mint,
            )
            if curves is not None
            else None
        )
        risk.attach_flatten_hook(
            flatten_hook_for(store, adapter.inflight_barrier, adapter.close_position)
        )
        cadences = dict(SEAT_CADENCES)
        cadences[_SNIPER] = _TRADE_CADENCE_S
        cadences[_EXIT] = _TRADE_CADENCE_S
        if seat_cadences is not None:
            cadences.update(seat_cadences)
        cycles: dict[str, Callable[[SeatContext], Awaitable[Mapping[str, Any] | None]]] = (
            dict.fromkeys(ROSTER, self._idle)
        )
        cycles[_RISK] = self._risk_cycle
        cycles[_SNIPER] = self._sniper_cycle
        cycles[_EXIT] = self._exit_cycle
        self._supervisor = Supervisor(
            store=store,
            clock=clock,
            rng=make_rng(seed),
            cycles=cycles,
            mode="paper",
            source="paper",
            correlation_id="desk",
            risk=risk,
            budget=budget,
            seat_cadences=cadences,
        )
        # Restart reconciliation: the chain must verify, then open positions
        # are restored before any seat places. A fresh ledger verifies empty.
        self.restored: RestoredState = recover(store, clock)

    @property
    def supervisor(self) -> Supervisor:
        return self._supervisor

    @property
    def store(self) -> LedgerStore:
        return self._store

    def push(self, tick: Tick) -> None:
        """Queue one market tick for the next sniper cycle."""
        self._inbox.append(tick)

    @property
    def price_state(self) -> dict[str, str]:
        """``priced`` or ``blind`` for each open mint this session has refreshed."""
        if self._held is None:
            return {}
        return dict(self._held.state)

    async def tick(self) -> dict[str, str]:
        """One supervisor tick. Due seats run in roster order."""
        if self._held is not None:
            await self._held.refresh()
        return await self._supervisor.tick_once(heartbeats=False)

    def _sync_autonomy(self) -> str:
        """Copy the ledger's human level onto the risk engine before an order.

        The router re-reads the ledger itself. The engine mints an autonomous
        approval only at ``autonomous-paper``, so a level change is honoured
        on the next order without rebuilding the engine.
        """
        level = read_autonomy(self._store)
        if level == "autonomous-paper":
            self._risk._autonomy = "autonomous-paper"
        else:
            self._risk._autonomy = "manual-ticket"
        return level

    def _drain(self) -> list[Intent]:
        """Step every queued tick once. A backwards stamp is dropped per mint."""
        intents: list[Intent] = []
        while self._inbox:
            tick = self._inbox.popleft()
            if not self._admit(tick):
                continue
            self._ticks.append(tick)
            extra = len(self._ticks) - _TAPE_CAP
            if extra > 0:
                del self._ticks[:extra]
            intents.extend(self._intents_for(tick))
        return intents

    def _admit(self, tick: Tick) -> bool:
        """Keep a tick whose stamp is not behind that mint's last accepted stamp."""
        last = self._last_by_mint.get(tick.mint)
        if last is not None and tick.ts < last:
            self.dropped_ticks += 1
            if self.dropped_ticks == 1 or self.dropped_ticks % _LOG_EVERY == 0:
                log.warning(
                    "paper tick dropped mint=%s behind last; dropped=%d",
                    tick.mint,
                    self.dropped_ticks,
                )
            return False
        self._last_by_mint[tick.mint] = tick.ts
        self._last_by_mint.move_to_end(tick.mint)
        while len(self._last_by_mint) > _MINT_MARK_CAP:
            self._last_by_mint.popitem(last=False)
        return True

    def _signal_buy_size(self) -> int:
        """Buy size RISK will see for a sub-minimum strategy stub.

        The baselines ask for 0.001 SOL. ``_sized`` lifts that to the risk
        minimum, then caps it. The liquidity floor is that size times the
        budget multiple, so the signal uses the same product.
        """
        equity = self._budget.paper_equity_lamports
        trade_cap = int(self._budget.max_trade_fraction * equity)
        token_cap = int(self._budget.max_token_fraction * equity)
        cap = trade_cap if trade_cap < token_cap else token_cap
        minimum = int(self._risk._limits.min_trade_lamports)
        if cap < minimum:
            return 0
        return minimum

    def _below_liquidity(self, tick: Tick) -> bool:
        """True when this tick measures curve SOL under the signal floor."""
        sol = getattr(tick, "sol_lamports", None)
        if sol is None:
            return False
        return not sol_meets_liquidity_floor(
            sol,
            multiple=int(self._budget.liquidity_floor_multiple),
            size_lamports=self._signal_buy_size(),
            margin_bps=self._liquidity_margin_bps,
        )

    def _note_liquidity_wait(self, strategy: Any) -> None:
        total = getattr(strategy, "waiting_for_liquidity", 0)
        if isinstance(total, bool) or not isinstance(total, int):
            return
        if total <= self.waiting_for_liquidity:
            return
        self.waiting_for_liquidity = total
        if total == 1 or total % _LOG_EVERY == 0:
            log.info("waiting_for_liquidity count=%d", total)

    def _intents_for(self, tick: Tick) -> list[Intent]:
        tape = tuple(self._ticks)
        found: list[Intent] = []
        size = self._signal_buy_size()
        for strategy_id, strategy in self._strategies.items():
            strategy.on_tick(tick)
            context = StrategyContext(
                tape=tape,
                params=dict(self._params.get(strategy_id, {})),
                now=tick.ts,
                liquidity_floor_multiple=int(self._budget.liquidity_floor_multiple),
                order_size_lamports=size,
                liquidity_margin_bps=self._liquidity_margin_bps,
            )
            intent = strategy.decide(context)
            self._note_liquidity_wait(strategy)
            if intent is None:
                continue
            if self._below_liquidity(tick):
                self.waiting_for_liquidity += 1
                if self.waiting_for_liquidity == 1 or self.waiting_for_liquidity % _LOG_EVERY == 0:
                    log.info("waiting_for_liquidity count=%d", self.waiting_for_liquidity)
                continue
            prepared = self._prepare(intent, strategy_id)
            if prepared is not None:
                found.append(prepared)
        return found

    def _prepare(self, intent: Intent, strategy_id: str) -> Intent | None:
        if intent.strategy_id != strategy_id:
            self._journal_skip(intent, "strategy id mismatch")
            return None
        sized = self._sized(intent)
        if sized is None:
            return None
        try:
            self._allocation.spend(sized.strategy_id, sized.size_lamports)
        except AllocationError as exc:
            self._journal_skip(sized, f"sizing {exc}")
            return None
        return sized

    def _sized(self, intent: Intent) -> Intent | None:
        """Lift a stub buy up to the risk minimum, still inside the trade cap.

        The baseline strategies ask for 0.001 SOL. The engine refuses a buy
        below ``min_trade_lamports`` (0.01 SOL) and only caps a size down, so
        that stub can never become an entry. The lifted size stays inside
        ``max_trade_fraction`` and ``max_token_fraction``. A cap that cannot
        hold the minimum is journaled and not sent.
        """
        if intent.side != "buy":
            return intent
        equity = self._budget.paper_equity_lamports
        trade_cap = int(self._budget.max_trade_fraction * equity)
        token_cap = int(self._budget.max_token_fraction * equity)
        cap = trade_cap if trade_cap < token_cap else token_cap
        minimum = int(self._risk._limits.min_trade_lamports)
        size = intent.size_lamports if intent.size_lamports > minimum else minimum
        size = min(size, cap)
        if size < minimum:
            self._journal_skip(intent, f"sizing cap {cap} below minimum {minimum}")
            return None
        if size == intent.size_lamports:
            return intent
        return Intent(
            strategy_id=intent.strategy_id,
            side=intent.side,
            mint=intent.mint,
            size_lamports=size,
            reason=intent.reason,
        )

    def _journal_skip(self, intent: Intent, reason: str) -> None:
        """Record a signal that did not become an entry. ``source`` is paper."""
        self.skipped_signals += 1
        self._skip_seq += 1
        clean = " ".join(reason.split())[:240]
        ts_utc = format_ts_utc(self._clock.now())
        self._store.append(
            ts_utc=ts_utc,
            source="paper",
            correlation_id="intent-router",
            idempotency_key=(
                f"signal-skip|{intent.strategy_id}|{intent.mint}|{self._skip_seq}|{ts_utc}"
            ),
            type="JournalNote",
            payload={
                "source": "paper",
                "seat": _SNIPER,
                "note_kind": "signal",
                "text": (
                    f"signal not entered {intent.strategy_id} {intent.side} "
                    f"{intent.mint} {intent.size_lamports}: {clean}"
                ),
                "refs": [],
            },
        )
        if self.skipped_signals == 1 or self.skipped_signals % _LOG_EVERY == 0:
            log.info(
                "paper signal not entered mint=%s reason=%s skips=%d",
                intent.mint,
                clean,
                self.skipped_signals,
            )

    async def _place(self, request: OrderRequest) -> Any:
        self._sync_autonomy()
        seat = _EXIT if request.side is Side.SELL else _SNIPER
        return await _await_order(
            self._clock,
            self._adapter.place(
                request,
                seat=seat,
                source="paper",
                correlation_id="intent-router",
                exit_reason=request.exit_reason,
            ),
        )

    async def _sell(self, mint: str, ticket: str, units: int, rule: str) -> dict[str, Any]:
        self._sync_autonomy()
        request = OrderRequest(
            ticket_id=ticket,
            mint=mint,
            side=Side.SELL,
            decision_id=self._ids.ulid(),
            token_units=units,
            max_slippage_bps=_SLIPPAGE_BPS,
            approval_id=f"apr-{self._ids.ulid()}",
            exit_reason=rule,  # type: ignore[arg-type]
            correlation_id="exit-rules",
        )
        fill = await _await_order(
            self._clock,
            self._adapter.place(
                request,
                seat=_EXIT,
                source="paper",
                correlation_id="exit-rules",
                exit_reason=rule,
            ),
        )
        status = getattr(fill, "status", "unknown")
        reason = getattr(fill, "reason", "") or ""
        return {"status": str(status), "reason": str(reason)}

    async def _idle(self, ctx: SeatContext) -> dict[str, Any]:
        del ctx
        return {}

    async def _risk_cycle(self, ctx: SeatContext) -> dict[str, Any]:
        del ctx
        self._sync_autonomy()
        await self._risk.poll_kill_sources()
        halt = self._risk.evaluate_halts(source="paper", correlation_id="desk")
        return {"halt": halt or ""}

    def _pause_reason(self) -> str | None:
        if self._feed_gate is None:
            return None
        return self._feed_gate.block_reason()

    def _note_pause(self, reason: str | None) -> None:
        """Journal the transition into and out of a stale-feed entry pause."""
        if reason is not None and not self._entries_held:
            self._entries_held = True
            self._journal_feed(f"entries paused: {reason}")
            return
        if reason is None and self._entries_held:
            self._entries_held = False
            self._journal_feed("entries resumed")

    def _journal_feed(self, text: str) -> None:
        self._skip_seq += 1
        ts_utc = format_ts_utc(self._clock.now())
        self._store.append(
            ts_utc=ts_utc,
            source="paper",
            correlation_id="desk",
            idempotency_key=f"feed-pause|{self._skip_seq}|{ts_utc}",
            type="JournalNote",
            payload={
                "source": "paper",
                "seat": _SNIPER,
                "note_kind": "note",
                "text": text[:500],
                "refs": [],
            },
        )
        log.info("paper %s", text)

    async def _sniper_cycle(self, ctx: SeatContext) -> dict[str, Any]:
        del ctx
        reason = self._pause_reason()
        self._note_pause(reason)
        if reason is not None:
            # Ticks stay queued. Exits and risk keep their own cycles.
            return {"routed": 0, "paused": reason}
        routed = 0
        for intent in self._drain():
            if await self._route(intent):
                routed += 1
        return {"routed": routed, "skipped": self.skipped_signals}

    async def _route(self, intent: Intent) -> bool:
        """Place one intent. A refusal is journaled and does not stop the next one."""
        try:
            result = await self._router.route(intent)
        except OrderRejectedError as exc:
            detail = exc.detail.strip()
            reason = exc.reason if not detail else f"{exc.reason} {detail}"
            self._journal_skip(intent, reason)
            return False
        if result.status != "placed":
            self.skipped_signals += 1
            if self.skipped_signals == 1 or self.skipped_signals % _LOG_EVERY == 0:
                log.info(
                    "paper signal not entered mint=%s reason=%s skips=%d",
                    intent.mint,
                    result.reason or result.status,
                    self.skipped_signals,
                )
            return False
        return True

    async def _exit_cycle(self, ctx: SeatContext) -> dict[str, Any]:
        del ctx
        if self._exits is None:
            return {"sold": 0}
        sold = await self._exits.check(self._clock.now())
        return {"sold": len(sold)}


def serve_live_paper(
    *,
    endpoint: str,
    budget: RiskBudget,
    limits: EngineLimits,
    clock: Clock | None = None,
    exits: ExitsSettings | None = None,
    api_key: SecretStr | None = None,
    seed: int = 0,
    once: bool = False,
    portal_ws_url: str | None = None,
    data_dir: Path | None = None,
    killswitch_dir: Path | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
    strategy_ids: tuple[str, ...] = ("momentum_breakout",),
    params: dict[str, dict[str, Any]] | None = None,
    session_factory: Callable[[str], Any] | None = None,
    pump_window_s: float | None = None,
    max_observations: int | None = None,
    silence_s: float = 60.0,
    outage_s: float = 600.0,
    auth_fail_limit: int = 3,
    liquidity_margin_bps: int = 0,
    feed_segment_bytes: int | None = None,
    feed_keep_segments: int | None = None,
) -> int:
    """Run the paper desk on the live feed until stopped, or for one window.

    The ledger is ``var/ledger.sqlite`` (``data_dir / ledger.sqlite``).
    Rows the adapter accepts are ``source=paper``. Returns 0.
    """
    # Deferred: the feed loop imports this module's neighbours, not this module.
    from pumpgrok.datafeed import feed_loop  # noqa: PLC0415
    from pumpgrok.supervisor.health import HealthServer  # noqa: PLC0415

    used_clock = clock if clock is not None else WallClock()
    box = TickInbox()
    gate = FeedGate()
    hold = MintHold()
    exit_settings = exits if exits is not None else ExitsSettings()
    root_dir = data_dir if data_dir is not None else PAPER_LEDGER_PATH.parent
    latch_dir = killswitch_dir if killswitch_dir is not None else DESK_DATA_DIR

    def _on_curve(observation: CurveObservation) -> None:
        # Every curve tick reaches the strategy here. The bus coalesces
        # priority-2 ticks, so the strategy does not wait on that delivery.
        tick = tick_from_observation(observation)
        if tick is not None:
            box.push(tick)

    def _companion(root: LivePaperRoot) -> Any:
        session = PaperSession(
            store=root.store,
            clock=used_clock,
            adapter=root.adapter,
            risk=root.risk,
            curves=_LiveCurves(
                root.prices,
                fallback=RpcCurveReader(
                    root.boundary, used_clock, migration=JupiterMark(used_clock)
                ),
                clock=used_clock,
            ),
            budget=budget,
            exits=exit_settings,
            strategy_ids=strategy_ids,
            params=params,
            inbox=box.ticks,
            seed=seed,
            feed_gate=gate,
            liquidity_margin_bps=liquidity_margin_bps,
            hold_mint=hold,
        )

        async def _loop() -> None:
            server: HealthServer | None = None
            if port > 0:
                server = HealthServer(
                    used_clock,
                    session.supervisor.health_status,
                    session.supervisor.ready,
                )
                await server.start(host, port)
                log.info(
                    "live paper listening on %s:%d (ledger_source=paper)",
                    host,
                    port,
                )

            def _status() -> str:
                return (
                    f" observations={len(root.prices)} price_dropped={root.prices.dropped}"
                    f" tick_dropped={session.dropped_ticks} inbox_dropped={box.dropped}"
                    f" signals_skipped={session.skipped_signals}"
                    f" waiting_for_liquidity={session.waiting_for_liquidity}"
                    f"{gate.counters()}"
                )

            try:
                await run_guarded_ticks(
                    session.tick,
                    used_clock.sleep,
                    once=once,
                    status=_status,
                )
            finally:
                if server is not None:
                    await server.stop()

        return _loop()

    try:
        transport = datafeed_transport.make_read_transport(
            endpoint, api_key=api_key, clock=used_clock
        )
    except ValueError as exc:
        raise ValueError("live paper endpoint is invalid") from exc
    return feed_loop.serve_once(
        endpoint=endpoint,
        transport=transport,
        clock=used_clock,
        data_dir=root_dir,
        budget=budget,
        limits=limits,
        once=once,
        rng_seed=seed,
        portal_ws_url=portal_ws_url,
        pump_window_s=pump_window_s,
        session_factory=session_factory,
        api_key=api_key,
        killswitch_dir=latch_dir,
        companion=_companion,
        on_curve=_on_curve,
        silence_s=silence_s,
        outage_s=outage_s,
        auth_fail_limit=auth_fail_limit,
        feed_gate=gate,
        hold_mint=hold,
        feed_segment_bytes=feed_segment_bytes,
        feed_keep_segments=feed_keep_segments,
        max_observations=(
            max_observations if max_observations is not None else feed_loop._MAX_OBSERVATIONS
        ),
    )


def paper_stamp(clock: Clock) -> str:
    """UTC stamp for a paper row. Exposed for tests that append autonomy first."""
    return format_ts_utc(clock.now())
