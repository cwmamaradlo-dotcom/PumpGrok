"""Durably record curve observations in the existing replay dataset format."""

import gzip
import hashlib
import json
import logging
import os
import re
import tempfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import IO

from pumpgrok.core.errors import PumpgrokError
from pumpgrok.datafeed.events import CurveObservation
from pumpgrok.datafeed.resync import Gap, GapLedger
from pumpgrok.replay.clock import Clock, parse_ts_utc
from pumpgrok.replay.fixtures import (
    EVENTS_NAME,
    MANIFEST_NAME,
    CorruptFixture,
    FixtureManifest,
    load_dataset,
)

# Closed feed gaps. The file exists only once a gap has closed.
GAPS_NAME = "gaps.jsonl"
# Raw feed frames, one line per frame, appended by record_frame before their observation.
FEED_NAME = "feed.jsonl"
# Stream names a feed.jsonl frame carries. The live wrapper writes them; replay routes on them.
# PORTAL_STREAM and LOGS_STREAM hold the raw inbound frames of the two feeds. TRANSACTION_STREAM
# holds one getTransaction response, keyed by signature, for each truncated notification.
# CONFIG_STREAM holds exactly one frame per dataset: the WatchSet capacity that decided admission.
PORTAL_STREAM = "pumpportal"
LOGS_STREAM = "logs"
TRANSACTION_STREAM = "transaction"
CONFIG_STREAM = "config"
# The only data files a live dataset may hold. Any other *.jsonl is refused at seal time.
_DATA_FILES = (EVENTS_NAME, GAPS_NAME, FEED_NAME)
# Torn-tail repair and the last-frame day check read at most this many trailing bytes.
_TAIL_SCAN = 1 << 20
# Active feed.jsonl rotates at this size. Older segments are gzipped, then pruned.
DEFAULT_FEED_SEGMENT_BYTES = 512 * 1024 * 1024
DEFAULT_FEED_KEEP_SEGMENTS = 3

log = logging.getLogger(__name__)


class DatasetConflict(PumpgrokError):
    """The dataset directory already holds entries, so no fresh dataset can start there."""

    code = "dataset_conflict"


def _sync_directory(path: Path) -> None:
    """Persist directory entries before acknowledging their creation."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ensure_directory(path: Path) -> None:
    """Create each missing ancestor and persist its entry in its parent."""
    if path.is_dir():
        return
    _ensure_directory(path.parent)
    try:
        path.mkdir()
    except FileExistsError:
        if not path.is_dir():
            raise
    else:
        _sync_directory(path.parent)


def _split_foreign(path: Path) -> tuple[list[str], list[str]]:
    """Sidecars are kept. A foreign ``*.jsonl`` is a second dataset and is refused.

    A box-store snapshot such as ``feed.jsonl.box-store-snap-...`` does not end
    in ``.jsonl``. It is a sidecar: logged once, never deleted, and it does not
    drop live frames.
    """
    sidecars: list[str] = []
    conflicts: list[str] = []
    for entry in path.iterdir():
        name = entry.name
        if name in _DATA_FILES or name == MANIFEST_NAME:
            continue
        if name.endswith(".jsonl"):
            conflicts.append(name)
        else:
            sidecars.append(name)
    return sorted(sidecars), sorted(conflicts)


def _require_fresh_dataset(path: Path, noted: set[str]) -> None:
    """Refuse a foreign jsonl before the first write. Sidecars are logged once."""
    if not path.exists():
        return
    if not path.is_dir():
        raise DatasetConflict("dataset path is not a directory", dataset=path.name)
    sidecars, conflicts = _split_foreign(path)
    if conflicts:
        raise DatasetConflict(
            "dataset directory holds foreign entries", dataset=path.name, entries=conflicts
        )
    if sidecars and path.name not in noted:
        noted.add(path.name)
        log.warning(
            "dataset %s ignoring sidecar files: %s",
            path.name,
            ", ".join(sidecars[:8]),
        )


def _write_durably(stream: IO[bytes], data: bytes) -> None:
    if stream.write(data) != len(data):
        raise OSError("incomplete observation write")
    stream.flush()
    os.fsync(stream.fileno())


def _append_record(path: Path, data: bytes) -> None:
    """Append one durable record. A new file's bytes are durable before its name is synced.

    The first observation is published only after this returns, so a crash cannot leave a
    published tick whose file name or bytes are not yet durable.
    """
    if path.exists():
        with path.open("ab") as stream:
            _write_durably(stream, data)
        return
    with path.open("xb") as stream:
        _write_durably(stream, data)
    _sync_directory(path.parent)


def _hash_file(path: Path) -> str:
    """sha256 of a file, one chunk at a time. The digest matches reading it whole."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while True:
            chunk = stream.read(_TAIL_SCAN)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _digest_data_files(dataset_dir: Path) -> dict[str, str]:
    """Digest every permitted data file. Any other *.jsonl is refused, never omitted."""
    if any(path.name not in _DATA_FILES for path in dataset_dir.glob("*.jsonl")):
        raise ValueError("dataset contains an unlisted JSONL file")
    return {
        name: _hash_file(dataset_dir / name)
        for name in _DATA_FILES
        if (dataset_dir / name).exists()
    }


def _is_resumable(path: Path) -> bool:
    """An unsealed recording. Sidecars do not block resume; a foreign jsonl does."""
    if not path.is_dir():
        return False
    names = [entry.name for entry in path.iterdir()]
    if any(name.endswith(".jsonl") and name not in _DATA_FILES for name in names):
        return False
    return any(name in _DATA_FILES for name in names)


def _refuse_constant(name: str) -> None:
    raise ValueError(f"non-finite JSON constant {name}")


def _is_record(line: bytes) -> bool:
    """True when the line is one complete JSON object, the only shape a data file holds."""
    try:
        value = json.loads(line.decode("utf-8"), parse_constant=_refuse_constant)
    except ValueError:
        return False
    return isinstance(value, dict)


def _read_tail(path: Path, limit: int) -> tuple[int, bytes]:
    """The last ``limit`` bytes and the absolute offset they start at. Never reads the prefix."""
    size = path.stat().st_size
    window = size if size < limit else limit
    with path.open("rb") as stream:
        stream.seek(size - window)
        return size - window, stream.read(window)


def _truncate(path: Path, kept: int, size: int) -> int:
    if kept >= size:
        return 0
    with path.open("r+b") as stream:
        stream.truncate(kept)
        stream.flush()
        os.fsync(stream.fileno())
    return size - kept


def _recover_streamed_tail(path: Path) -> int:
    """Events and gaps stay small enough to scan line by line. A bad earlier line still fails."""
    size = path.stat().st_size
    kept = 0
    number = 0
    with path.open("rb") as stream:
        while True:
            line = stream.readline()
            if not line:
                break
            number += 1
            body = line[:-1] if line.endswith(b"\n") else line
            last = stream.tell() == size
            if _is_record(body) and line.endswith(b"\n"):
                kept = stream.tell()
                continue
            if last:
                break
            raise CorruptFixture("line is not valid JSON", file=path.name, line=number)
    return _truncate(path, kept, size)


def _recover_feed_tail(path: Path) -> int:
    """Drop a torn final feed line by inspecting only the tail. Earlier bytes stay on disk."""
    size = path.stat().st_size
    if size == 0:
        return 0
    origin, data = _read_tail(path, _TAIL_SCAN)
    if not data:
        return 0
    if data.endswith(b"\n"):
        body = data[:-1]
        previous = body.rfind(b"\n")
        last_line = body[previous + 1 :]
        if _is_record(last_line):
            return 0
        kept = origin + previous + 1 if previous >= 0 else origin
    else:
        previous = data.rfind(b"\n")
        kept = origin + previous + 1 if previous >= 0 else origin
    return _truncate(path, kept, size)


def _recover_torn_tail(path: Path) -> int:
    """Drop a torn final line. The raw feed is tail-scanned; events and gaps are streamed."""
    if path.stat().st_size == 0:
        return 0
    if path.name == FEED_NAME:
        return _recover_feed_tail(path)
    return _recover_streamed_tail(path)


def _utc_day(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).strftime("%Y-%m-%d")


def _last_frame_ts(path: Path) -> float | None:
    """Timestamp of the last complete feed frame, from the tail only."""
    if not path.is_file() or path.stat().st_size == 0:
        return None
    _origin, data = _read_tail(path, _TAIL_SCAN)
    if data.endswith(b"\n"):
        data = data[:-1]
    previous = data.rfind(b"\n")
    raw = data[previous + 1 :]
    try:
        record = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    ts = record.get("ts") if isinstance(record, dict) else None
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        return None
    return float(ts)


def iter_feed_lines(dataset_dir: Path) -> Iterator[bytes]:
    """Feed frames in order: gzipped segments from oldest to newest, then the active file.

    Each item is one line without a trailing newline. A missing file yields nothing.
    """
    for path in sorted(dataset_dir.glob("feed.jsonl.*.gz")):
        with gzip.open(path, "rb") as stream:
            for line in stream:
                yield line.rstrip(b"\r\n")
    active = dataset_dir / FEED_NAME
    if active.is_file():
        with active.open("rb") as stream:
            for line in stream:
                yield line.rstrip(b"\r\n")


def _gzip_stream(source: Path, dest: Path) -> None:
    with source.open("rb") as raw, gzip.open(dest, "wb") as archived:
        while True:
            chunk = raw.read(_TAIL_SCAN)
            if not chunk:
                break
            archived.write(chunk)


def seal_directory(
    dataset_dir: Path,
    *,
    recorded_from_utc: str,
    recorded_to_utc: str,
    sources: dict[str, str],
    notes: str,
    seed_hint: int = 0,
    dataset_name: str | None = None,
) -> None:
    """Write the manifest for a directory of data files, then accept it with the replay loader.

    The one sealing path: LiveRecorder.seal and the replay maintenance verbs both call it. The
    manifest is linked into place only after its bytes are durable; a dataset the loader refuses
    has its manifest removed again.
    """
    linked = False
    try:
        manifest = FixtureManifest(
            dataset=dataset_name or dataset_dir.name,
            recorded_from_utc=recorded_from_utc,
            recorded_to_utc=recorded_to_utc,
            seed_hint=seed_hint,
            sources=sources,
            sha256=_digest_data_files(dataset_dir),
            notes=notes,
        )
        encoded = (manifest.model_dump_json(indent=2) + "\n").encode("utf-8")
        with tempfile.NamedTemporaryFile(dir=dataset_dir, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                if stream.write(encoded) != len(encoded):
                    raise OSError("incomplete manifest write")
                stream.flush()
                os.fsync(stream.fileno())
                os.link(temporary, dataset_dir / MANIFEST_NAME)
                linked = True
            finally:
                temporary.unlink(missing_ok=True)
        # The replay loader is the acceptance test: a dataset it refuses is never sealed.
        load_dataset(dataset_dir)
        _sync_directory(dataset_dir)
    except BaseException:
        if linked:
            try:
                (dataset_dir / MANIFEST_NAME).unlink()
                _sync_directory(dataset_dir)
            except BaseException as cleanup_error:
                raise RuntimeError(
                    "manifest rollback durability is indeterminate"
                ) from cleanup_error
        raise


class LiveRecorder:
    """Append ticks before publication and seal their exact bytes with a manifest."""

    def __init__(
        self,
        dataset_dir: Path,
        *,
        clock: Clock,
        dataset_name: str | None = None,
        segment_bytes: int = DEFAULT_FEED_SEGMENT_BYTES,
        keep_segments: int = DEFAULT_FEED_KEEP_SEGMENTS,
    ) -> None:
        if type(segment_bytes) is not int or segment_bytes <= 0:
            raise ValueError("segment_bytes must be a positive integer")
        if type(keep_segments) is not int or keep_segments < 0:
            raise ValueError("keep_segments must be a non-negative integer")
        self.dataset_dir = dataset_dir
        self.dataset_name = dataset_name
        self.clock = clock
        self._segment_bytes = segment_bytes
        self._keep_segments = keep_segments
        self._first_utc: str | None = None
        self._last_utc: str | None = None
        self._last_epoch: float | None = None
        self._sources: dict[str, str] = {}
        self._feed_day: str | None = None
        self._failed = False
        self._sealed = False
        self._claimed = False
        self._sidecar_noted: set[str] = set()
        self.recovered_tails: dict[str, int] = {}
        if _is_resumable(dataset_dir):
            self._resume()

    def _resume(self) -> None:
        """Startup recovery: drop each data file's torn final line, then re-derive its span."""
        for name in _DATA_FILES:
            path = self.dataset_dir / name
            if path.is_file():
                dropped = _recover_torn_tail(path)
                if dropped:
                    self.recovered_tails[name] = dropped
        self._restore_state()
        self._cap_active_feed()

    def _restore_state(self) -> None:
        """Re-derive the span and sources of events.jsonl, one line at a time."""
        path = self.dataset_dir / EVENTS_NAME
        if not path.is_file():
            return
        number = 0
        with path.open("rb") as stream:
            for raw in stream:
                number += 1
                line = raw.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                    stamp, source = record["ts_utc"], record["source"]
                    epoch = parse_ts_utc(stamp)
                    if not isinstance(source, str):
                        raise TypeError("source is not a string")
                except (KeyError, TypeError, ValueError):
                    raise CorruptFixture(
                        "event record cannot be resumed", file=EVENTS_NAME, line=number
                    ) from None
                if self._first_utc is None:
                    self._first_utc = stamp
                self._last_utc = stamp
                self._last_epoch = epoch
                self._sources[source] = source

    def record(self, observation: CurveObservation) -> None:
        if self._sealed or self._failed:
            raise RuntimeError("recorder is sealed or failed")
        epoch = observation.validate()
        if self._last_epoch is not None and epoch < self._last_epoch:
            raise ValueError("observation timestamps must not go backwards")
        FixtureManifest._plain_dataset_name(self.dataset_name or self.dataset_dir.name)
        data = (json.dumps(observation.replay_tick(), separators=(",", ":")) + "\n").encode("utf-8")
        self._persist(EVENTS_NAME, data)
        if self._first_utc is None:
            self._first_utc = observation.ts_utc
        self._last_utc = observation.ts_utc
        self._last_epoch = epoch
        self._sources[observation.source] = observation.source

    def record_gap(self, gap: Gap) -> None:
        """Durably append one closed feed gap to gaps.jsonl. An open gap has no end to record."""
        if self._sealed or self._failed:
            raise RuntimeError("recorder is sealed or failed")
        if gap.end_ts_utc is None:
            raise ValueError("only closed gaps are recorded")
        if parse_ts_utc(gap.end_ts_utc) < parse_ts_utc(gap.start_ts_utc):
            raise ValueError("gap ends before it starts")
        FixtureManifest._plain_dataset_name(self.dataset_name or self.dataset_dir.name)
        line = {
            "start_ts_utc": gap.start_ts_utc,
            "end_ts_utc": gap.end_ts_utc,
            "reason": gap.reason,
        }
        data = (json.dumps(line, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        self._persist(GAPS_NAME, data)

    def record_frame(self, raw: dict[str, object]) -> None:
        """Durably append one raw feed frame to feed.jsonl, stamped with the recorder's clock.

        ``raw`` holds exactly ``stream`` (the nonempty name of the feed that received the frame)
        and ``payload`` (the decoded JSON object as received). Ordering contract: the frame is
        durable before the observation it produces is appended to events.jsonl, so the caller
        records the frame before the frame reaches the bridge. A rebuild stamps each observation
        with the ts of the frame that produced it, so the live wrapper must stamp them the same way.
        """
        if self._sealed or self._failed:
            raise RuntimeError("recorder is sealed or failed")
        if set(raw) != {"stream", "payload"}:
            raise ValueError("a frame holds exactly stream and payload")
        stream, payload = raw["stream"], raw["payload"]
        if not isinstance(stream, str) or not stream.strip():
            raise ValueError("stream must be a nonempty string")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        FixtureManifest._plain_dataset_name(self.dataset_name or self.dataset_dir.name)
        line = {"ts": self.clock.now(), "stream": stream, "payload": payload}
        data = (
            json.dumps(line, separators=(",", ":"), sort_keys=True, allow_nan=False) + "\n"
        ).encode("utf-8")
        self._rotate_feed(len(data))
        self._persist(FEED_NAME, data)
        self._feed_day = _utc_day(self.clock.now())

    def _rotate_feed(self, incoming: int) -> None:
        """Rotate or prune feed.jsonl before another frame would pass the cap or the UTC day."""
        path = self.dataset_dir / FEED_NAME
        if not path.is_file():
            return
        size = path.stat().st_size
        if self._feed_day is None:
            last = _last_frame_ts(path)
            self._feed_day = _utc_day(last) if last is not None else None
        today = _utc_day(self.clock.now())
        day_changed = self._feed_day is not None and self._feed_day != today
        if size > self._segment_bytes * 2:
            self._keep_feed_tail(path)
            self._feed_day = today
            return
        if not day_changed and size + incoming <= self._segment_bytes:
            return
        self._archive_feed(path)
        self._feed_day = None

    def _cap_active_feed(self) -> None:
        """Apply the same cap at startup, before any new frame is read into memory."""
        self._rotate_feed(0)

    def _keep_feed_tail(self, path: Path) -> None:
        """Replace an oversized feed with its last segment. The prefix is pruned, not loaded."""
        size = path.stat().st_size
        limit = self._segment_bytes
        with path.open("rb") as stream:
            stream.seek(size - limit)
            data = stream.read(limit)
        newline = data.find(b"\n")
        if newline >= 0:
            data = data[newline + 1 :]
        temporary = path.with_name(path.name + ".tail")
        temporary.write_bytes(data)
        os.replace(temporary, path)
        log.warning(
            "pruned oversized feed.jsonl from %d bytes to %d",
            size,
            path.stat().st_size,
        )

    def _archive_feed(self, path: Path) -> None:
        if self._keep_segments <= 0:
            path.unlink()
            log.warning("pruned feed.jsonl; feed_keep_segments is 0")
            return
        stamp = datetime.fromtimestamp(self.clock.now(), UTC).strftime("%Y%m%dT%H%M%S%fZ")
        dest = self.dataset_dir / f"feed.jsonl.{stamp}.gz"
        _gzip_stream(path, dest)
        path.unlink()
        self._prune_archives()
        log.info("rotated feed segment %s", dest.name)

    def _prune_archives(self) -> None:
        archives = sorted(self.dataset_dir.glob("feed.jsonl.*.gz"))
        extra = len(archives) - self._keep_segments
        for path in archives[:extra]:
            path.unlink()
            log.warning("pruned old feed segment %s", path.name)

    def _claim_dataset(self) -> None:
        """Refuse a directory holding foreign entries before this recorder's first write."""
        if not self._claimed:
            # Refused before anything is written, so a conflicting directory stays untouched.
            _require_fresh_dataset(self.dataset_dir, self._sidecar_noted)
            self._claimed = True

    def _persist(self, name: str, data: bytes) -> None:
        """Durably append to one data file. Any OSError fails the recorder for good."""
        self._claim_dataset()
        try:
            _ensure_directory(self.dataset_dir)
            if (self.dataset_dir / MANIFEST_NAME).exists():
                raise FileExistsError("dataset is already sealed")
            _append_record(self.dataset_dir / name, data)
        except OSError:
            self._failed = True
            raise

    def seal(self, *ledgers: GapLedger) -> None:
        """Close each given ledger's open gap at this instant, then seal. No open gap is dropped."""
        if self._sealed or self._failed:
            raise RuntimeError("recorder is sealed or failed")
        if self._first_utc is None or self._last_utc is None:
            raise ValueError("cannot seal a dataset without observations")
        try:
            for ledger in ledgers:
                ledger.close()
            seal_directory(
                self.dataset_dir,
                recorded_from_utc=self._first_utc,
                recorded_to_utc=self._last_utc,
                sources=self._sources,
                notes="Read-only curve observations",
            )
        except BaseException:
            self._failed = True
            raise

    def record_tick(self, tick: object) -> None:
        """Append one CurveTick's dump to events.jsonl, stamped by the tick itself.

        REC-03 surface: trim/seal keep the original event timestamps so a
        re-sealed window reproduces the source bytes exactly.
        """
        if self._sealed or self._failed:
            raise RuntimeError("recorder is sealed or failed")
        dumped = tick.model_dump(mode="json")  # type: ignore[attr-defined]
        stamp = str(dumped["ts_utc"])
        epoch = float(parse_ts_utc(stamp))
        if self._last_epoch is not None and epoch < self._last_epoch:
            raise ValueError("tick timestamps must be non-decreasing")
        FixtureManifest._plain_dataset_name(self.dataset_name or self.dataset_dir.name)
        data = (json.dumps(dumped, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        self._persist(EVENTS_NAME, data)
        if self._first_utc is None:
            self._first_utc = stamp
        self._last_utc = stamp
        self._last_epoch = epoch
        self._sources[str(dumped.get("source", "rest"))] = str(dumped.get("source", "rest"))

    def seal_dataset(self, dataset_name: str, *, seed_hint: int = 0) -> "Path":
        """REC-03 seal: named dataset manifest; return the dataset directory."""
        validate_dataset_name(dataset_name)
        if self._first_utc is None or self._last_utc is None:
            raise ValueError("cannot seal a dataset without observations")
        seal_directory(
            self.dataset_dir,
            recorded_from_utc=self._first_utc,
            recorded_to_utc=self._last_utc,
            sources=dict(self._sources),
            notes="",
            seed_hint=seed_hint,
            dataset_name=dataset_name,
        )
        self._sealed = True
        return self.dataset_dir


_NAME_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")


def validate_dataset_name(name: str) -> str:
    """Mirror ``FixtureManifest.dataset``: one plain name, no separators or '..'."""
    if not _NAME_RE.fullmatch(name) or ".." in name:
        raise ValueError("dataset must be a plain name without separators or '..'")
    return name
