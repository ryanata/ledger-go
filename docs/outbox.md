# The outbox: design notes

## What it is

`outbox` holds one row per business event (`transfer.posted` etc.) inserted
in the **same Postgres transaction** as the ledger write that produced it.
A separate relay process drains those rows and publishes them downstream
(Kafka, NATS, an HTTP webhook — whatever the caller wants).

The point: an event cannot "go missing" because the application crashed
between the database commit and the publish. If the row is in the database,
it will eventually be relayed; if it isn't, the transfer didn't happen.

## Why LIST-partition by `published_at IS NULL`

The naive design is one table:

```sql
CREATE TABLE outbox (... published_at TIMESTAMPTZ);
```

The relay finds unpublished rows and sets `published_at = now()`. This
works, and breaks slowly, in two ways:

1. **Index bloat.** The unpublished-row query (`WHERE published_at IS NULL
   ORDER BY id`) wants a partial index on `published_at IS NULL`. Postgres
   handles partial indexes fine, but every row that gets *published*
   triggers an index entry deletion (and a tuple version chain
   extension). At sustained throughput, the partial index pays the full
   cost of every row that *was* unpublished, even though it now stores
   only a vanishing fraction of them. Autovacuum eventually catches up,
   but until it does the index-only scan paths the relay depends on
   degrade.

2. **Heap bloat.** Even with HOT updates, an `UPDATE` on a wide row
   (the `payload JSONB` column) produces a new tuple version. The dead
   tuple sits in the heap until autovacuum reclaims it. With
   `published_at IS NULL` queries scanning small fractions of a large
   table, the heap-to-live-row ratio gets ugly.

The list-partitioned design avoids both:

```sql
CREATE TABLE outbox ( ... published_at TIMESTAMPTZ )
  PARTITION BY LIST ((published_at IS NULL));

CREATE TABLE outbox_unpublished PARTITION OF outbox FOR VALUES IN (true);
CREATE TABLE outbox_published   PARTITION OF outbox FOR VALUES IN (false);
```

`UPDATE outbox SET published_at = now() WHERE id = ...` triggers a
**partition row movement**: the row physically migrates from
`outbox_unpublished` to `outbox_published`. The unpublished partition
stays small (at the relay's lag, not at the system's lifetime throughput).
Autovacuum on the small partition is cheap. The large `outbox_published`
partition is append-only from the relay's perspective.

A nice corollary: the relay's main query becomes a sequential scan of a
small table, which is faster than an index scan against a large table for
the kinds of LIMITs we use.

## Why no PRIMARY KEY on the partitioned table

Postgres requires every column referenced by the partition key to be in
the primary key. The partition key here is the *expression*
`(published_at IS NULL)`, which is not a column. Postgres rejects a PK in
that case.

We work around it with **per-partition** unique indexes:

```sql
CREATE UNIQUE INDEX outbox_unpublished_id_uniq ON outbox_unpublished(id);
CREATE UNIQUE INDEX outbox_published_id_uniq   ON outbox_published(id);
```

This is sufficient because:
- `id` is `BIGSERIAL` — unique system-wide by construction.
- No FK references `outbox.id` (events are immutable; their `id` is
  internal).
- The per-partition uniqueness gives every relay query the index path it
  needs.

The cost: a row with the same `id` *could* in principle appear in both
partitions. In practice it cannot — `BIGSERIAL` values are monotonic and
each row exists in exactly one partition at a time (the partition the
expression evaluates to). Worst case is debug confusion if someone
manually inserts; the test suite would catch it.

## Two relay strategies, both shipped

### Polling relay (`internal/outbox/poll.go`, `cmd/outboxrelay -mode poll`)

```sql
BEGIN;
SELECT id, payload FROM outbox
  WHERE published_at IS NULL
  ORDER BY id LIMIT 200
  FOR UPDATE SKIP LOCKED;
-- emit each event downstream
UPDATE outbox SET published_at = now() WHERE id = ANY($1);
COMMIT;
```

`FOR UPDATE SKIP LOCKED` makes this safely concurrent across N relay
workers: each worker grabs an exclusive batch, no two workers step on
each other, and a stuck worker's batch becomes visible to others when
its connection drops.

Pros:
- Trivial to operate. No replication slot. No publication. Standard
  Postgres permissions.
- Perfectly portable across Postgres versions, providers, and replicas.
- Easy to scale horizontally — add another relay process.
- Easy to drain backlogs (`LIMIT` is a knob).

Cons:
- Fixed-interval latency floor (`tick` interval, 200 ms in our config).
- Wakes Postgres N times per second whether or not there's work to do.
- Index/heap pressure on the unpublished partition is small (because of
  partition row movement), but nonzero.

### Logical-replication relay (`internal/outbox/wal.go`, `cmd/outboxrelay -mode wal`)

We create a `pgoutput`-format logical replication slot and a publication
on `outbox_unpublished`:

```sql
SELECT pg_create_logical_replication_slot('ledger_outbox','pgoutput');
CREATE PUBLICATION ledger_outbox_pub FOR TABLE outbox_unpublished;
```

The relay opens a `replication=database` connection and streams every
INSERT into `outbox_unpublished` as a `pgoutput` v1 message. We parse
the protocol with `jackc/pglogrepl`, ack `WALWritePosition` on a 10-s
heartbeat, and emit the event.

Pros:
- Latency is ~milliseconds, bounded by the WAL write + decode round
  trip, not by a poll interval.
- Zero query load on the primary (the slot is a stream, not a polling
  query).
- Backpressure is built in: the slot retains WAL until the relay acks.
- Scales naturally to multiple downstream consumers (one slot per
  consumer group).

Cons:
- Requires `wal_level=logical` and a replication-grade role.
- Operational footprint: replication slots can pin WAL forever if the
  relay is down (a disk-fill risk on the primary). Monitor
  `pg_replication_slots.confirmed_flush_lsn` lag, `pg_wal` size, and
  replica behavior.
- `published_at` is not updated by the WAL relay path. We rely on a
  janitor pass (or the polling relay running in parallel) to mark rows
  published once the downstream ack returns.

### Why ship both

These are *operationally different*, not algorithmically different:
- The polling path is what an SRE on call at 3 a.m. wants. No magic.
- The WAL path is what a real production deployment will want once the
  team is comfortable with replication slots — it has the better tail
  latency and lower steady-state load.

Both are wired up and selectable at the relay binary's `-mode` flag, so
the deployment story is "start with poll, migrate to wal when you're
ready, no schema changes required".

## Failure modes

**Relay crashes mid-batch (poll).** The transaction containing the
`UPDATE` either commits (rows are marked published, downstream emit
happened) or it doesn't (rows stay unpublished, next poll picks them up).
The downstream may see duplicates if the emit succeeded but the commit
didn't — that is a deliberate at-least-once guarantee, and downstream
consumers are expected to dedupe by event `id`.

**Relay crashes mid-batch (WAL).** The slot retains WAL up to the last
acked `WALWritePosition`. On reconnect we resume from there. Same
at-least-once semantics, same downstream-dedupe expectation.

**Postgres restarts.** The slot survives. The poll-relay reconnects.
No event is lost as long as the disk survived.

**Disk fills because slot lag grows.** This is the operational hazard
of WAL-based relays. The mitigation is monitoring + alerting, not a
software fix. Slot-cleanup playbook: drop the slot, switch to poll
mode, reseed downstream from backfill.

**An event is published but downstream rejects it forever.** The poll
relay would loop on the same row. The current implementation logs and
moves on after the `UPDATE`; a real deployment needs a "stuck event"
table or DLQ. Out of scope for this implementation, but the schema
already supports adding a `delivery_attempts` and `last_error` column
non-destructively.

## What this design *isn't*

The contract is **at-least-once with durable ordering by `id`**, not
exactly-once. Nothing that delivers messages to a remote system over
an unreliable network can be exactly-once.

The design is single-region. A regional partition between primary and
relay will stall the relay (poll: queries fail; WAL: slot lag grows).
That is the same failure mode as any other consumer of a single
primary.
