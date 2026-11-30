# Recorder and live-data paper runbook

Continuous paper trading on the live feed is the path that accumulates the
paper window. It runs the supervisor, risk gates, strategy, paper adapter
and exit rules, and appends `source=paper` rows to `var/ledger.sqlite`.
Those rows are what `min_paper_days` and `performance_thresholds` count.
`run --mode live` stays refused (exit 3). The curve-layout entry gate is
unchanged: a live RPC buy is refused until that gate admits the price. A
fill the adapter accepts, including an exit of an open paper position, is
`source=paper`.

Finish onboarding first (`pumpgrok onboarding list`). The desk reads the
human autonomy level from the ledger (`manual-ticket` or
`autonomous-paper`), the daily-loss halt, the kill switch and the risk
limits. The RPC key stays in `PUMPGROK_RPC__API_KEY` and is sent as an
`x-api-key` header. Endpoint URLs stay keyless.

```bash
uv run pumpgrok run --mode paper --live-paper
```

`--once` runs one supervisor tick after the feed subscribes, then exits.
Stop the long-running process with SIGINT or SIGTERM. A restart reads
`var/ledger.sqlite`, checks the hash chain, and restores open positions
before the next order.

`pumpgrok live serve --rpc ENDPOINT` is the same desk. `--rpc` is required
there and has no default. `--once` exits after one tick.

Record a dataset from the live feed (this writes `var/datasets/NAME/`, not
the gate ledger):

```bash
uv run pumpgrok run --mode paper --record NAME --duration 300
```

`--record` needs a positive `--duration`, an RPC endpoint, and no `--replay`.
`--mints` is an optional comma-separated allowlist.

Seal a dataset from a replay source. The source is `--replay DIR` when
given, else the bundled smoke fixture. The sealed directory is the path
passed to `--record` (no `--duration`):

```bash
uv run pumpgrok run --mode paper --record my-dataset --replay tests/fixtures/replay/smoke
```

Replay the fixture offline:

```bash
uv run pumpgrok run --mode paper --once --replay tests/fixtures/replay/smoke
```

A bare `--duration` (without `--record`) is refused as not-implemented and
exits 5. Replay ledgers under `var/replay/` are `source=replay` and do not
count toward the live gate.
