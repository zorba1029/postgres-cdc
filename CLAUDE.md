# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A small Rust lab (single binary crate) demonstrating PostgreSQL logical decoding with `pgoutput`, LSN checkpoints, and crash replay into an idempotent sink. The point of the repo is the placement of the durability boundary, not the parser: delivery is at-least-once, sink effects are effectively-once.

## Commands

```bash
make check          # canonical verification: rustfmt --check, clippy -D warnings, cargo test. CI runs exactly this.
make demo           # start Postgres, then setup -> produce 3 -> consume --once -> inspect
make crash-replay   # end-to-end proof: crash after sink commit (exit 86), replay, assert no duplicates
make down           # stop Postgres, keep ./pgdata
make reset          # stop Postgres and delete ./pgdata (tables, slot, checkpoint)

cargo test decodes_commit_boundary      # run a single test by name
cargo run -- setup | produce --count N | consume [--once] [--crash-after-sink] | inspect
```

- Unit tests live only in `src/pgoutput.rs` and need no database. Everything else is verified end to end with `make demo` / `make crash-replay`, which need Docker (Postgres 17 on `localhost:5432`, `wal_level=logical`).
- Configuration comes from process environment variables with defaults in `src/config.rs`. `.env.example` documents them, but the binary does **not** load a `.env` file; export variables or prefix the command.
- Logging: `RUST_LOG=pg_logical_replication_lab=debug` (or `trace` for raw pgoutput rows); `LOG_FILE=logs/lab.log` additionally appends uncolored logs to a file.

## Architecture

Source and sink share one Postgres instance. `main.rs` holds the CLI plus `setup` (DDL, publication, slot), `produce`, and `inspect`; `consumer.rs` is the consume loop; `pgoutput.rs` is a pure binary decoder; `config.rs` reads env vars.

Data flow:

1. **Produce**: one source transaction inserts a `source_orders` row and calls `pg_logical_emit_message(true, 'order-events', <json>)`. The domain event is the transactional logical message, not the row change.
2. **Peek**: the consumer polls `pg_logical_slot_peek_binary_changes` (proto_version 1, `messages=true`). Peeking does not consume; the same rows return until the slot is advanced. This is a deliberate substitute for `START_REPLICATION` streaming.
3. **Decode**: `pgoutput::decode` handles only `B` (Begin), `C` (Commit), and `M` (logical message). Every other tag (Relation/Insert/Update/Delete) becomes `Message::Other` and is ignored. Non-transactional messages and prefixes other than `order-events` are skipped.
4. **Persist**: events are buffered until `Commit`, then `persist_transaction` writes `cdc_sink_events` rows and the `cdc_checkpoints` upsert in **one sink transaction**.
5. **Acknowledge**: only after that commit does `advance_slot` call `pg_replication_slot_advance` to the commit's `end_lsn`.

### Invariants to preserve when changing the consumer

- The slot advances only after the sink transaction commits; never reorder steps 4 and 5.
- Sink writes and the checkpoint update stay in the same transaction.
- The idempotency key is `(consumer_name, commit_lsn, event_index)` with `ON CONFLICT DO NOTHING`; `event_index` is the event's position within its source transaction, so it must stay deterministic across replays.
- The checkpoint stores the commit's `end_lsn` (the same LSN used to advance the slot) and never moves backwards (`GREATEST`).
- A peek batch that ends before `Commit` (transaction larger than `PEEK_BATCH_SIZE`) writes nothing and advances nothing.

### Things that are easy to break

- `--crash-after-sink` exits with code `86` via `std::process::exit` between steps 4 and 5; `scripts/crash-replay.sh` asserts that exact code. It only fires for a transaction that carried events.
- The `LOG_FILE` writer is synchronous on purpose: `process::exit` would drop lines held by a buffered/background writer.
- `SLOT_NAME` and `PUBLICATION_NAME` are validated against `[a-z_][a-z0-9_]*` because the publication name is interpolated into DDL.
- The `M` message layout assumes protocol v1 (no streamed-transaction xid field). Raising `proto_version` requires changing the decoder.
- `setup` is idempotent (`IF NOT EXISTS` / existence checks); schema changes to existing tables need `make reset` to take effect locally.
