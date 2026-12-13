use crate::{
    config::Config,
    pgoutput::{self, Message},
};
use anyhow::{bail, Context, Result};
use serde_json::Value;
use sqlx::{PgPool, Row};
use tokio::time::sleep;
use tracing::{debug, info, info_span, trace, warn, Instrument};

#[derive(Debug)]
struct PendingEvent {
    source_xid: i64,
    message_lsn: u64,
    prefix: String,
    payload: Value,
}

pub async fn run(pool: &PgPool, config: &Config, once: bool, crash_after_sink: bool) -> Result<()> {
    let mut stop = std::pin::pin!(tokio::signal::ctrl_c());

    info!(once, crash_after_sink, "consumer started");
    let mut batch_no: u64 = 0;
    loop {
        batch_no += 1;
        let batch = consume_batch(pool, config, crash_after_sink)
            .instrument(info_span!("batch", n = batch_no));
        tokio::select! {
            result = &mut stop => {
                result?;
                info!("shutdown requested");
                return Ok(());
            }
            result = batch => {
                let commits = result?;
                if once {
                    info!(commits, "one-shot consume complete");
                    return Ok(());
                }
                if commits == 0 {
                    sleep(config.poll_interval).await;
                }
            }
        }
    }
}

async fn consume_batch(pool: &PgPool, config: &Config, crash_after_sink: bool) -> Result<usize> {
    let rows = sqlx::query(
        r#"
        SELECT lsn::text AS lsn, xid::text AS xid, data
        FROM pg_logical_slot_peek_binary_changes(
            $1::name,
            NULL,
            $2::integer,
            'proto_version', '1',
            'publication_names', $3::text,
            'messages', 'true'
        )
        "#,
    )
    .bind(&config.slot_name)
    .bind(config.peek_batch_size)
    .bind(&config.publication_name)
    .fetch_all(pool)
    .await?;

    if rows.is_empty() {
        debug!("no WAL messages available");
        return Ok(0);
    }
    // peek does not consume: the same rows come back until the slot is advanced.
    info!(
        rows = rows.len(),
        first_lsn = %rows.first().map(|r| r.get::<String, _>("lsn")).unwrap_or_default(),
        last_lsn = %rows.last().map(|r| r.get::<String, _>("lsn")).unwrap_or_default(),
        "peeked WAL changes (slot not moved yet)"
    );

    let mut current_xid: Option<i64> = None;
    let mut pending = Vec::<PendingEvent>::new();
    let mut commits = 0;

    for row in rows {
        let row_lsn: String = row.try_get("lsn")?;
        let row_xid = row
            .try_get::<Option<String>, _>("xid")?
            .and_then(|value| value.parse::<i64>().ok());
        let data: Vec<u8> = row.try_get("data")?;
        trace!(
            lsn = %row_lsn,
            xid = ?row_xid,
            tag = %data.first().map(|b| *b as char).unwrap_or('?'),
            bytes = data.len(),
            "raw pgoutput row"
        );

        match pgoutput::decode(&data)
            .with_context(|| format!("decode pgoutput message at {row_lsn}"))?
        {
            Message::Begin { xid, .. } => {
                if !pending.is_empty() {
                    bail!("new transaction began while pending events were not committed");
                }
                current_xid = Some(i64::from(xid));
                debug!(xid, lsn = %row_lsn, "BEGIN");
            }
            Message::Logical {
                transactional,
                message_lsn,
                prefix,
                content,
            } => {
                if !transactional || prefix != "order-events" {
                    debug!(%prefix, transactional, "skipping logical message");
                    continue;
                }
                let payload = serde_json::from_slice(&content)
                    .context("order-events payload is not valid JSON")?;
                debug!(
                    message_lsn = %pgoutput::format_lsn(message_lsn),
                    payload = %String::from_utf8_lossy(&content),
                    "MESSAGE buffered until COMMIT"
                );
                pending.push(PendingEvent {
                    source_xid: current_xid.or(row_xid).unwrap_or_default(),
                    message_lsn,
                    prefix,
                    payload,
                });
            }
            Message::Commit {
                commit_lsn,
                end_lsn,
            } => {
                debug!(
                    xid = ?current_xid,
                    commit_lsn = %pgoutput::format_lsn(commit_lsn),
                    end_lsn = %pgoutput::format_lsn(end_lsn),
                    events = pending.len(),
                    "COMMIT"
                );
                persist_transaction(pool, config, commit_lsn, end_lsn, &pending).await?;
                commits += 1;

                if crash_after_sink && !pending.is_empty() {
                    warn!(
                        commit_lsn = %pgoutput::format_lsn(commit_lsn),
                        "simulating crash after durable sink commit and before slot advancement"
                    );
                    std::process::exit(86);
                }

                advance_slot(pool, config, end_lsn).await?;
                info!(
                    commit_lsn = %pgoutput::format_lsn(commit_lsn),
                    end_lsn = %pgoutput::format_lsn(end_lsn),
                    events = pending.len(),
                    "transaction durable; slot advanced"
                );
                pending.clear();
                current_xid = None;
            }
            Message::Other => {
                debug!(
                    lsn = %row_lsn,
                    tag = %data.first().map(|b| *b as char).unwrap_or('?'),
                    "ignored pgoutput message (row change/relation)"
                );
            }
        }
    }

    if !pending.is_empty() {
        warn!(
            pending = pending.len(),
            "peek batch ended before COMMIT; no sink or checkpoint changes were made"
        );
    }

    Ok(commits)
}

async fn persist_transaction(
    pool: &PgPool,
    config: &Config,
    commit_lsn: u64,
    checkpoint_lsn: u64,
    events: &[PendingEvent],
) -> Result<()> {
    let commit_lsn = pgoutput::format_lsn(commit_lsn);
    let checkpoint_lsn = pgoutput::format_lsn(checkpoint_lsn);
    let mut tx = pool.begin().await?;
    let mut inserted = 0u64;
    let mut duplicates = 0u64;

    for (event_index, event) in events.iter().enumerate() {
        let result = sqlx::query(
            r#"
            INSERT INTO cdc_sink_events (
                consumer_name,
                commit_lsn,
                event_index,
                source_xid,
                message_lsn,
                prefix,
                payload
            )
            VALUES ($1, $2::pg_lsn, $3, $4, $5::pg_lsn, $6, $7)
            ON CONFLICT (consumer_name, commit_lsn, event_index) DO NOTHING
            "#,
        )
        .bind(&config.consumer_name)
        .bind(&commit_lsn)
        .bind(event_index as i32)
        .bind(event.source_xid)
        .bind(pgoutput::format_lsn(event.message_lsn))
        .bind(&event.prefix)
        .bind(&event.payload)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 1 {
            inserted += 1;
        } else {
            duplicates += 1;
        }
    }
    if duplicates > 0 {
        // The visible proof of at-least-once delivery being made harmless.
        warn!(
            %commit_lsn,
            duplicates,
            "REPLAY detected: sink rows already exist; ON CONFLICT DO NOTHING skipped them"
        );
    }

    sqlx::query(
        r#"
        INSERT INTO cdc_checkpoints (consumer_name, confirmed_lsn)
        VALUES ($1, $2::pg_lsn)
        ON CONFLICT (consumer_name) DO UPDATE
        SET confirmed_lsn = GREATEST(cdc_checkpoints.confirmed_lsn, EXCLUDED.confirmed_lsn),
            updated_at = now()
        "#,
    )
    .bind(&config.consumer_name)
    .bind(&checkpoint_lsn)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    info!(
        %commit_lsn,
        inserted,
        duplicates,
        checkpoint = %checkpoint_lsn,
        "sink transaction committed (events + checkpoint)"
    );
    Ok(())
}

async fn advance_slot(pool: &PgPool, config: &Config, end_lsn: u64) -> Result<()> {
    let end_lsn = pgoutput::format_lsn(end_lsn);
    sqlx::query("SELECT * FROM pg_replication_slot_advance($1::name, $2::pg_lsn)")
        .bind(&config.slot_name)
        .bind(&end_lsn)
        .execute(pool)
        .await?;
    debug!(slot = %config.slot_name, to = %end_lsn, "slot advanced");
    Ok(())
}
