# pg-logical-replication-lab

> This project was built with OpenAI Codex and Anthropic Claude.

A compact Rust lab that demonstrates PostgreSQL logical decoding with the
built-in `pgoutput` plugin, explicit LSN checkpoints, crash replay, and an
idempotent sink.

This repository focuses on the hardest correctness boundary in a CDC pipeline:

> What happens if the consumer crashes after the sink commit but before the
> PostgreSQL replication slot is acknowledged?

The answer is **at-least-once delivery with effectively-once sink effects**.
PostgreSQL may replay the transaction, while the sink's deterministic key makes
the replay harmless.

## What it demonstrates

- PostgreSQL 17 with `wal_level=logical`
- transactional domain events via `pg_logical_emit_message`
- `pgoutput` protocol-v1 decoding in Rust
- checkpoint updates in the same transaction as sink writes
- replication-slot advancement only after the durable sink commit
- deterministic idempotency key: `(consumer_name, commit_lsn, event_index)`
- deliberate crash injection and safe replay

## Architecture

```mermaid
flowchart LR
    A["Order transaction"] --> B["PostgreSQL WAL"]
    B --> C["pgoutput peek"]
    C --> D["Rust consumer"]
    D --> E["Sink events + checkpoint"]
    E --> F["Advance replication slot"]
    F -. "crash before advance: replay" .-> C
```

The order row and logical JSON message are written in the **same source
transaction**. On the consumer side, sink effects and the durable checkpoint
are written in the **same sink transaction**. Only after that transaction
commits does the consumer call `pg_replication_slot_advance`.

## Quick start

Requirements:

- Rust stable
- Docker with Compose v2

```bash
git clone https://github.com/zorba1029/postgres-cdc.git
cd postgres-cdc
make check
make demo
```

`make check` is the canonical local verification command on macOS and Linux.
It runs rustfmt, Clippy with warnings denied, and unit tests. GitHub Actions runs
that exact command; it is CI only and contains no deployment step.

Equivalent manual commands:

```bash
docker compose up -d --wait
cargo run -- setup
cargo run -- produce --count 3
cargo run -- consume --once
cargo run -- inspect
```

Run continuously:

```bash
RUST_LOG=info cargo run -- consume
```

## Logging

Logs always go to the terminal. Set `LOG_FILE` to also append them, without
colors, to a file. `RUST_LOG` controls the level:

| Level | Shows |
|---|---|
| `info` (default) | peek batches, sink commits (`inserted`/`duplicates`), slot advancement, replay warnings |
| `debug` | every decoded `BEGIN` / `MESSAGE` / `COMMIT`, ignored row-change messages, slot advance target |
| `trace` | every raw pgoutput row (tag, LSN, size) |

```bash
LOG_FILE=logs/lab.log RUST_LOG=pg_logical_replication_lab=debug make crash-replay
grep -E 'REPLAY|crash|slot advanced' logs/lab.log
```

Each line carries `cmd` and `pid`, so runs appended to the same file (such as
the crashed consumer and its replay) stay distinguishable.

## Crash/replay proof

```bash
make crash-replay
```

The script intentionally exits with code `86` after the sink transaction is
committed but before the slot advances. The second consumer run receives the
same WAL transaction again. `ON CONFLICT DO NOTHING` prevents a duplicate
observable effect, and the consumer then advances the slot.

Expected final line:

```text
PASS: replay occurred without duplicate sink effects
```

## Commands

| Command | Purpose |
|---|---|
| `make check` | Run the same format, lint, and unit checks used by CI |
| `make demo` | Start PostgreSQL and run the basic end-to-end demo |
| `make crash-replay` | Prove replay does not duplicate sink effects |
| `make down` | Stop PostgreSQL; data in `./pgdata` is kept |
| `make reset` | Stop PostgreSQL and delete `./pgdata` for a clean start |
| `cargo run -- setup` | Create source/sink tables, publication, and slot |
| `cargo run -- produce --count N` | Insert N orders and transactional WAL messages |
| `cargo run -- consume` | Poll and process continuously |
| `cargo run -- consume --once` | Process one available batch and exit |
| `cargo run -- consume --once --crash-after-sink` | Simulate the critical crash window |
| `cargo run -- inspect` | Show row counts, checkpoint, and slot state |

## Correctness invariants

1. **No event without its order**: `pg_logical_emit_message(true, ...)` rolls
   back with the source transaction.
2. **No acknowledged but missing sink effect**: the slot advances only after
   the sink transaction commits.
3. **Replay is harmless**: the sink key is stable for a transaction and event
   position, so replay cannot create another effect.
4. **Checkpoint matches the acknowledgment boundary**: it stores the commit's
   end LSN, the same LSN used to advance the slot.
5. **Checkpoint never moves backwards**: its upsert uses `GREATEST`.

## Why SQL peeking instead of `START_REPLICATION`?

The lab deliberately uses `pg_logical_slot_peek_binary_changes` as a small,
inspectable transport while still decoding the real `pgoutput` binary format.
That keeps the repository focused on transaction boundaries, checkpoints, and
replay correctness.

A production follow-up would replace polling with the streaming replication
protocol (`START_REPLICATION ... LOGICAL`) and standby-status feedback. The
sink/checkpoint transaction and idempotency design would remain the same.

## Important limitations

- The parser handles `Begin`, `Commit`, and transactional logical messages. It
  intentionally ignores row-level `Relation`, `Insert`, `Update`, and `Delete`
  messages.
- Peeking is capped by `PEEK_BATCH_SIZE`. A transaction larger than that cap is
  deliberately left uncommitted by the consumer; raise the cap for the lab or
  use streaming transaction handling in a production implementation.
- Source and sink tables share one PostgreSQL instance for an easy local demo.
  A real pipeline normally uses a separate sink or broker.
- `pg_replication_slot_advance` is appropriate for this bounded lab, not a
  replacement for feedback on a long-running replication connection.
- Replication slots retain WAL. Monitor retained bytes and alert before disk
  pressure becomes an outage.
- DDL/schema evolution is outside this first version.

## Portfolio notes

This is original portfolio code, not a tutorial transcription. The interesting
part is not the binary parser by itself; it is the placement of the durability
boundary and the executable crash/replay proof.

## License

MIT

