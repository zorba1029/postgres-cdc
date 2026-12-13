mod config;
mod consumer;
mod pgoutput;

use anyhow::Result;
use clap::{Parser, Subcommand};
use config::Config;
use serde_json::json;
use sqlx::{postgres::PgPoolOptions, Row};
use tracing::{debug, info};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(author, version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Create the source/sink tables, publication, and pgoutput replication slot.
    Setup,
    /// Insert orders and emit transactional logical messages in the same commit.
    Produce {
        #[arg(long, default_value_t = 3)]
        count: u32,
    },
    /// Read pgoutput, atomically persist sink rows + checkpoint, then advance the slot.
    Consume {
        /// Exit after the first peek batch instead of polling continuously.
        #[arg(long)]
        once: bool,
        /// Exit after the sink commit but before slot advancement to demonstrate replay.
        #[arg(long)]
        crash_after_sink: bool,
    },
    /// Print source rows, sink rows, the durable checkpoint, and slot state.
    Inspect,
}

impl Command {
    fn name(&self) -> &'static str {
        match self {
            Command::Setup => "setup",
            Command::Produce { .. } => "produce",
            Command::Consume { .. } => "consume",
            Command::Inspect => "inspect",
        }
    }
}

/// Span fields are formatted once per formatter type and cached. A distinct type for the
/// file layer keeps the terminal's ANSI-colored span fields out of the log file.
struct PlainFields;

impl<'w> tracing_subscriber::fmt::FormatFields<'w> for PlainFields {
    fn format_fields<R: tracing_subscriber::field::RecordFields>(
        &self,
        writer: tracing_subscriber::fmt::format::Writer<'w>,
        fields: R,
    ) -> std::fmt::Result {
        tracing_subscriber::fmt::format::DefaultFields::new().format_fields(writer, fields)
    }
}

/// Logs go to the terminal, and also to `LOG_FILE` (appended, no colors) when it is set.
/// The file writer is synchronous on purpose: the crash simulation calls
/// `std::process::exit`, which would drop lines still buffered by a background writer.
fn init_logging() -> Result<()> {
    use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "pg_logical_replication_lab=info".into());
    let file_layer = match std::env::var("LOG_FILE") {
        Ok(path) if !path.is_empty() => {
            if let Some(parent) = std::path::Path::new(&path).parent() {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)?;
            Some(
                fmt::layer()
                    .with_ansi(false)
                    .fmt_fields(PlainFields)
                    .with_target(false)
                    .with_writer(std::sync::Mutex::new(file)),
            )
        }
        _ => None,
    };

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt::layer().compact().with_target(false))
        .with(file_layer)
        .init();
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging()?;

    let cli = Cli::parse();
    // Every line from this process carries the command and pid, so runs appended to
    // one log file (e.g. the crash run and the replay run) stay distinguishable.
    let _run =
        tracing::info_span!("run", cmd = cli.command.name(), pid = std::process::id()).entered();
    let config = Config::from_env()?;
    debug!(
        slot = %config.slot_name,
        publication = %config.publication_name,
        consumer = %config.consumer_name,
        peek_batch_size = config.peek_batch_size,
        "config loaded"
    );
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&config.database_url)
        .await?;

    match cli.command {
        Command::Setup => setup(&pool, &config).await?,
        Command::Produce { count } => produce(&pool, count).await?,
        Command::Consume {
            once,
            crash_after_sink,
        } => consumer::run(&pool, &config, once, crash_after_sink).await?,
        Command::Inspect => inspect(&pool, &config).await?,
    }

    Ok(())
}

async fn setup(pool: &sqlx::PgPool, config: &Config) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS source_orders (
            id UUID PRIMARY KEY,
            customer_id TEXT NOT NULL,
            status TEXT NOT NULL,
            total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS cdc_sink_events (
            consumer_name TEXT NOT NULL,
            commit_lsn PG_LSN NOT NULL,
            event_index INTEGER NOT NULL,
            source_xid BIGINT NOT NULL,
            message_lsn PG_LSN NOT NULL,
            prefix TEXT NOT NULL,
            payload JSONB NOT NULL,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (consumer_name, commit_lsn, event_index)
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS cdc_checkpoints (
            consumer_name TEXT PRIMARY KEY,
            confirmed_lsn PG_LSN NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        "#,
    )
    .execute(pool)
    .await?;

    let publication_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)")
            .bind(&config.publication_name)
            .fetch_one(pool)
            .await?;

    if !publication_exists {
        let statement = format!(
            "CREATE PUBLICATION {} FOR TABLE source_orders",
            config.publication_name
        );
        sqlx::query(&statement).execute(pool).await?;
        info!(publication = %config.publication_name, "created publication");
    }

    let slot_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
    )
    .bind(&config.slot_name)
    .fetch_one(pool)
    .await?;

    if !slot_exists {
        sqlx::query("SELECT * FROM pg_create_logical_replication_slot($1, 'pgoutput')")
            .bind(&config.slot_name)
            .execute(pool)
            .await?;
        info!(slot = %config.slot_name, "created logical replication slot");
    }

    info!("setup complete");
    Ok(())
}

async fn produce(pool: &sqlx::PgPool, count: u32) -> Result<()> {
    for sequence in 0..count {
        let order_id = Uuid::new_v4();
        let customer_id = format!("customer-{:03}", sequence + 1);
        let total_cents = 1_000_i64 + i64::from(sequence) * 250;
        let payload = json!({
            "event_type": "order.created",
            "order_id": order_id,
            "customer_id": customer_id,
            "status": "created",
            "total_cents": total_cents
        });

        let mut tx = pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO source_orders (id, customer_id, status, total_cents)
            VALUES ($1, $2, 'created', $3)
            "#,
        )
        .bind(order_id)
        .bind(&customer_id)
        .bind(total_cents)
        .execute(&mut *tx)
        .await?;

        // Because the message is transactional, a rollback removes both the row and event.
        let message_lsn: String = sqlx::query_scalar::<_, String>(
            "SELECT pg_logical_emit_message(true, 'order-events', $1::text)::text",
        )
        .bind(payload.to_string())
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;

        info!(%order_id, %message_lsn, "produced order and transactional WAL message");
    }
    Ok(())
}

async fn inspect(pool: &sqlx::PgPool, config: &Config) -> Result<()> {
    let source_count: i64 = sqlx::query_scalar("SELECT count(*) FROM source_orders")
        .fetch_one(pool)
        .await?;
    let sink_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM cdc_sink_events WHERE consumer_name = $1")
            .bind(&config.consumer_name)
            .fetch_one(pool)
            .await?;

    let checkpoint: Option<String> = sqlx::query_scalar(
        "SELECT confirmed_lsn::text FROM cdc_checkpoints WHERE consumer_name = $1",
    )
    .bind(&config.consumer_name)
    .fetch_optional(pool)
    .await?;

    let slot = sqlx::query(
        r#"
        SELECT confirmed_flush_lsn::text, restart_lsn::text, active
        FROM pg_replication_slots
        WHERE slot_name = $1
        "#,
    )
    .bind(&config.slot_name)
    .fetch_optional(pool)
    .await?;

    println!("source_orders={source_count}");
    println!("sink_events={sink_count}");
    println!("checkpoint={}", checkpoint.as_deref().unwrap_or("<none>"));
    if let Some(slot) = slot {
        println!(
            "slot confirmed_flush_lsn={} restart_lsn={} active={}",
            slot.try_get::<Option<String>, _>("confirmed_flush_lsn")?
                .as_deref()
                .unwrap_or("<none>"),
            slot.try_get::<Option<String>, _>("restart_lsn")?
                .as_deref()
                .unwrap_or("<none>"),
            slot.try_get::<bool, _>("active")?
        );
    } else {
        println!("slot=<missing>; run `cargo run -- setup`");
    }

    Ok(())
}
