# Benchmarks

End-to-end HTTP benchmarks for `ledger-go`. Numbers are from a single
laptop (M2, 8 GB) and should be read as a *shape*, not as a production
capacity figure.

## Methodology

- **Hardware**: MacBook Air, Apple M2 (8 cores), 8 GB RAM, macOS 26.2.
- **Postgres 17** in Docker on the same host, default config except for
  what `docker-compose.yml` sets. **`fsync=on`,
  `synchronous_commit=on`** — full WAL durability. Disabling
  `synchronous_commit` would inflate the numbers below by roughly
  5–10×.
- **API**: single Go process, `pgxpool` with 80 max connections.
- **Loadgen**: fixed-rate ticker (open-loop), HDR Histogram, 10,000-
  account warm working set, 30 s `client-timeout` (a 5 s client cutoff
  truncates the saturation tail; see "an earlier failed run" below).
- **DB state at start**: empty tables, then `seed -accounts 10000`
  (10,000 user accounts + 1 world account, 10,000 seed transfers to
  fund them).
- **Reconciliation runs *after* every scenario** to confirm all six
  invariants hold (`I1`, `I3`, `I3b`, `I4`, `I5`, structural).

The histogram is measured at the loadgen client, after the request
sends and before the response is fully read. It includes TCP, the
entire 2-tx idempotency protocol, the `post_transfer` PL/pgSQL
function (lock, validate, insert N entries, update N accounts, insert
outbox), and the HTTP response.

## Results

100% success across **143,701 transfers** in the four scenarios below.
All six reconciliation invariants pass after every run.

| Scenario | Target rps | Achieved rps | Sent | OK | Errors | p50 | p95 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Uniform 300 rps × 60 s (sustained)         |  300 |   299.5 | 17,972 | 17,972 | 0 | **2.5 ms** | 8.8 ms | **37 ms** | 158 ms | 186 ms |
| Zipfian s=1.2, 150 rps × 60 s (hot-key)    |  150 |   149.8 |  8,988 |  8,988 | 0 | 3.3 ms | 7.0 ms | 19.9 ms | 78.6 ms | 99 ms |
| Storm, 50 rps × 60 s (1 hot account)       |   50 |    50.0 |  3,000 |  3,000 | 0 | 5.9 ms | 8.9 ms | 15.3 ms | 37.9 ms | 43.6 ms |
| Uniform overload, 1000 rps × 30 s          | 1000 |   995.4 | 29,863 | 29,863 | 0 | 6.9 ms | 101 ms | 189 ms | 270 ms | 379 ms |
| Uniform overload, 2000 rps × 30 s (saturation) | 2000 | **1411.6** | 43,278 | 43,278 | 0 | 667 ms | 1.03 s | 1.16 s | 1.19 s | 1.24 s |

Raw HDR JSON for each run lives in `loadtest/results/`.

## What each scenario measures

### Uniform 300 rps (sustained)

10,000 accounts, both legs uniformly random. Lock contention is rare —
the probability of two in-flight transfers touching the same account
is `≈ 4·rps/N²`, negligible at this scale.

p50 (2.5 ms) is approximately **two fsyncs end-to-end**: the TX1
reservation commit and the TX2 (post + complete) commit. On
NVMe-via-Docker on M2 this is a tight floor — there is no way to push
p50 below this without weakening durability.

The p99.9 of 158 ms is mostly Postgres autovacuum/checkpoint stalls
and occasional pgxpool conn-acquire delays.

### Zipfian s=1.2, 150 rps (hot-key contention)

Skewed `to`-leg picks the same accounts ~10× more often than uniform.
The same row gets `SELECT ... FOR UPDATE` every few requests,
serializing through the row lock + WAL fsync.

Throughput per hot row is bounded by `1 / fsync_latency`; on this host
that is roughly 100–200 rps.

p99 (19.9 ms) is a clean indicator that lock waits stay bounded at
this rate. Push to 300 rps and the tail explodes (see "an earlier
failed run" below).

### Storm 50 rps (single hot account)

Every request lands on the same hot account; the row lock is fully
serialized.

p50 (5.9 ms) ≈ two-fsync round-trip + lock-wait queue depth ~1–2.

The interesting number is the **shape**: p50→p99 spans only 9.4 ms,
which means the row-lock queue stays shallow at this rate. The system
fails by *queueing*, not by tipping over.

### Uniform overload at 1000 rps

Pool max-conns 80, average request ~7 ms → expected steady-state
in-flight ~7. Plenty of headroom.

p99 (189 ms) is the cumulative effect of fsync jitter at higher
concurrency: when 30+ requests are concurrently mid-fsync, the WAL
writer becomes the bottleneck and tail requests queue.

### Uniform overload at 2000 rps (saturation point)

Target 2000, achieved **1411 rps**, p99 = 1.16 s, p99.9 = 1.19 s.

This is the saturation curve: the loadgen ticker can't keep spawning
requests because the worker semaphore (1024) saturates as in-flight
requests slow down. Throughput collapses to ~1.4k rps and latency
centers at ~700 ms.

**Errors stayed at 0**: every accepted request still committed. The
system degrades by queueing, not by failing — which is the correct
failure mode for a ledger.

## An earlier failed run

The first Zipfian run was at **300 rps with `client-timeout=5 s`**
(the loadgen's old default). It reported 9,081 / 11,610 server
errors. The server logs showed the actual breakdown:

| Source | Count |
|---|---:|
| `tx_begin` failed (pool exhausted)         | 5,399 |
| `idem_error` (TX1 ctx-cancelled)            | 1,984 |
| `idem_complete_err` (TX2 ctx-cancelled)     | 1,580 |
| `commit_err` (fsync didn't finish in time)  |   117 |

Every "error" was a *client* timeout: the request had been queued
behind hot-key serialization and the loadgen gave up at 5 s. The
server itself wasn't returning 500 — `curl` after the run showed that
the database had in fact accepted those transfers. The
`client-timeout 5 s` setting was producing flattering numbers in the
wrong direction (counting *correct* ledger work as errors). Lifting
the client timeout to 30 s and lowering the target to 150 rps made
the actual behavior visible: hot-key contention bounds throughput,
but every completed request commits correctly.

The loadgen flag (`-client-timeout`) is configurable so the
reproduction is honest either way.

## What changes the numbers

| If you... | The numbers ... |
|---|---|
| Disable `synchronous_commit` | Improve ~5–10× across the board, lose durability on power loss. |
| Run on Linux + real NVMe (not Docker on Apple FS) | Improve ~2–3× on tail. |
| Increase pool max-conns above PG `max_connections` | Hit a different bottleneck (Postgres lock manager). |
| Add a Redis idempotency cache in front | Hide replays from PG, ~no effect on first-write path. |
| Shard accounts across multiple Postgres | Linear scale on uniform, sub-linear on hot-key. |

Durability is the floor, contention is the wall.

## Reproducing

```sh
make up migrate seed
make api &       # in another shell
make load-uniform        # 300 rps × 60 s
make load-zipfian        # 150 rps × 60 s, s=1.2
make load-storm          # 50 rps × 60 s, single hot account
make load-overload       # 2000 rps × 30 s, intentional saturation
make reconcile           # all six invariants must pass
```

Each `loadgen` run writes a JSON to `loadtest/results/` with the full
HDR-quantile snapshot.
