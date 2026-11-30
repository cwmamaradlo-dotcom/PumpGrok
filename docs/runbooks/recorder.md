# Recorder and live-data paper runbook

Continuous paper trading on the live feed is the path that accumulates the
paper window. It runs the supervisor, risk gates, strategy, paper adapter
and exit rules, and appends `source=paper` rows to `var/ledger.sqlite`.
Those rows are what `min_paper_days` and `performance_thresholds` count.
`run --mode live` stays refused (exit 3) unless a human has set
`PUMPGROK_OD04_PROBE_REVIEW=approved`. A paper buy may use a decoded live
curve without that approval. The fill records
`layout_status=decoded_pending_review` and a journal note. This path never
sets the layout status to VERIFIED. A missing, zero, negative, or non-finite
price is refused. RISK KILL, the halt, the kill switch, autonomy, and the
risk limits still apply. A `source=replay` row never counts toward the
paper window, and a paper fill never satisfies the OD-04 live row.

Finish onboarding first (`pumpgrok onboarding list`). The desk reads the
human autonomy level from the ledger (`manual-ticket` or
`autonomous-paper`), the daily-loss halt, the kill switch and the risk
limits. The RPC key stays in `PUMPGROK_RPC__API_KEY` and is sent as an
`x-api-key` header. Endpoint URLs stay keyless. The live curve book
holds `PUMPGROK_DATA__OBSERVATION_CAP` mints (default 256). A full book
drops the oldest mint and keeps running. Logs are line-buffered.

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
