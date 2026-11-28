use std::{net::SocketAddr, path::PathBuf};

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use minikv_core::{
    restore_snapshot, verify_snapshot, DurabilityMode, KvEngine, RecoveryPolicy, StorageConfig,
};
use minikv_server::{start_server, RequestEnvelope, ResponseEnvelope, ServerConfig};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tracing_subscriber::{fmt, EnvFilter};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(
    name = "minikv",
    version,
    about = "Mini KV Store — WAL-backed persistent KV database"
)]
struct Cli {
    /// Server host for online commands.
    #[arg(long, env = "MINIKV_HOST", default_value = "127.0.0.1", global = true)]
    host: String,

    /// Server port for online commands.
    #[arg(long, env = "MINIKV_PORT", default_value_t = 6380, global = true)]
    port: u16,

    /// Authentication token when connecting to an authenticated server.
    #[arg(long, env = "MINIKV_AUTH_TOKEN", global = true)]
    auth_token: Option<String>,

    /// Output raw JSON responses.
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Initialize a new empty database directory.
    Init { data_dir: PathBuf },
    /// Start the TCP server on the given database directory.
    Server(ServerArgs),
    /// Check server health.
    Ping,
    /// Set a key-value pair (with optional TTL in seconds).
    Set {
        key: String,
        value: String,
        #[arg(long)]
        ttl: Option<u64>,
    },
    /// Retrieve the value for a key.
    Get { key: String },
    /// Delete a key using a persistent WAL tombstone.
    Delete { key: String },
    /// Check whether a key currently exists (non-expired).
    Exists { key: String },
    /// Atomically increment an integer key.
    Incr {
        key: String,
        #[arg(long, default_value_t = 1)]
        delta: i64,
    },
    /// Set a TTL in seconds on an existing key.
    Expire { key: String, ttl_secs: u64 },
    /// Query remaining TTL (-1 persistent, -2 missing/expired).
    Ttl { key: String },
    /// Remove an existing TTL from a key.
    Persist { key: String },
    /// Show server and storage engine info.
    Info,
    /// Show operational counters and metrics.
    Stats,
    /// Compact WAL offline (with exclusive file lock) or online via --online.
    Compact {
        #[arg(long)]
        data: Option<PathBuf>,
        #[arg(long)]
        online: bool,
        #[arg(long)]
        repair_tail: bool,
    },
    /// Create, verify, or restore verified database snapshots.
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommands,
    },
}

#[derive(Debug, Args)]
struct ServerArgs {
    #[arg(long)]
    data: PathBuf,
    #[arg(long, default_value = "127.0.0.1:6380")]
    bind: SocketAddr,
    #[arg(long, default_value = "always")]
    durability: DurabilityMode,
    #[arg(long)]
    allow_remote: bool,
    #[arg(long)]
    repair_tail: bool,
    #[arg(long, default_value_t = 256)]
    max_connections: usize,
}

#[derive(Debug, Subcommand)]
enum SnapshotCommands {
    /// Create a verified snapshot from an offline database directory.
    Create {
        #[arg(long)]
        data: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        repair_tail: bool,
    },
    /// Verify a snapshot's metadata, SHA-256 digest, and every record CRC32C.
    Verify { snapshot_dir: PathBuf },
    /// Restore a verified snapshot into a new database directory.
    Restore {
        snapshot_dir: PathBuf,
        #[arg(long)]
        data: PathBuf,
    },
}

#[tokio::main]
async fn main() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Init { data_dir } => {
            KvEngine::init(&data_dir)?;
            println!("Initialized Mini KV database at {}", data_dir.display());
            Ok(())
        }
        Commands::Server(args) => {
            let storage_cfg = StorageConfig {
                durability: args.durability,
                recovery_policy: if args.repair_tail {
                    RecoveryPolicy::SalvageTornTail
                } else {
                    RecoveryPolicy::Strict
                },
                ..Default::default()
            };
            let engine = KvEngine::open(&args.data, storage_cfg)?;
            let srv_cfg = ServerConfig {
                bind_addr: args.bind,
                allow_remote: args.allow_remote,
                auth_token: cli.auth_token,
                max_connections: args.max_connections,
                ..Default::default()
            };
            let handle = start_server(engine, srv_cfg)
                .await
                .map_err(|e| anyhow::anyhow!(e))?;
            tracing::info!(addr = %handle.local_addr, data = %args.data.display(), "minikv server listening");

            wait_for_shutdown_signal().await;
            tracing::info!("shutting down minikv server");
            handle.shutdown().await?;
            Ok(())
        }
        Commands::Compact {
            data,
            online,
            repair_tail,
        } => {
            if online {
                let res = send_rpc(
                    &cli.host,
                    cli.port,
                    cli.auth_token.as_deref(),
                    "COMPACT",
                    serde_json::json!({}),
                )
                .await?;
                print_result(&res, cli.json, |v| {
                    println!(
                        "Compacted generation {} -> {} ({} live keys, {} -> {} bytes, {}ms)",
                        v["previous_generation"],
                        v["active_generation"],
                        v["live_keys"],
                        v["wal_bytes_before"],
                        v["wal_bytes_after"],
                        v["duration_ms"]
                    );
                });
                return Ok(());
            }
            let dir =
                data.context("--data <dir> is required for offline compaction (or pass --online)")?;
            let mut cfg = StorageConfig::default();
            if repair_tail {
                cfg.recovery_policy = RecoveryPolicy::SalvageTornTail;
            }
            let mut engine = KvEngine::open(&dir, cfg)?;
            let rep = engine.compact()?;
            println!(
                "Compacted generation {} -> {} ({} live keys, {} expired removed, {} -> {} bytes in {}ms)",
                rep.previous_generation,
                rep.active_generation,
                rep.live_keys,
                rep.expired_removed,
                rep.wal_bytes_before,
                rep.wal_bytes_after,
                rep.duration_ms
            );
            Ok(())
        }
        Commands::Snapshot { command } => match command {
            SnapshotCommands::Create {
                data,
                output,
                repair_tail,
            } => {
                let mut cfg = StorageConfig::default();
                if repair_tail {
                    cfg.recovery_policy = RecoveryPolicy::SalvageTornTail;
                }
                let mut engine = KvEngine::open(&data, cfg)?;
                let meta = engine.create_snapshot(&output)?;
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&meta)?);
                } else {
                    println!(
                        "Snapshot created at {} (seq={}, keys={}, sha256={})",
                        output.display(),
                        meta.seq,
                        meta.key_count,
                        meta.sha256
                    );
                }
                Ok(())
            }
            SnapshotCommands::Verify { snapshot_dir } => {
                let meta = verify_snapshot(&snapshot_dir, &StorageConfig::default())?;
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&meta)?);
                } else {
                    println!(
                        "Snapshot verified: {} (format=v{}, keys={}, sha256={})",
                        snapshot_dir.display(),
                        meta.format_version,
                        meta.key_count,
                        meta.sha256
                    );
                }
                Ok(())
            }
            SnapshotCommands::Restore { snapshot_dir, data } => {
                let meta = restore_snapshot(&snapshot_dir, &data, &StorageConfig::default())?;
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&meta)?);
                } else {
                    println!(
                        "Restored snapshot into {} ({} keys, sha256={})",
                        data.display(),
                        meta.key_count,
                        meta.sha256
                    );
                }
                Ok(())
            }
        },
        Commands::Ping => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "PING",
                serde_json::json!({}),
            )
            .await?;
            print_result(&res, cli.json, |_| println!("PONG"));
            Ok(())
        }
        Commands::Set { key, value, ttl } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "SET",
                serde_json::json!({"key": key, "value": value, "ttl_secs": ttl}),
            )
            .await?;
            print_result(&res, cli.json, |_| println!("OK"));
            Ok(())
        }
        Commands::Get { key } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "GET",
                serde_json::json!({"key": key}),
            )
            .await?;
            print_result(&res, cli.json, |v| {
                println!("{}", v["value"].as_str().unwrap_or_default());
            });
            Ok(())
        }
        Commands::Delete { key } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "DEL",
                serde_json::json!({"key": key}),
            )
            .await?;
            print_result(&res, cli.json, |v| {
                println!("deleted={}", v["deleted"]);
            });
            Ok(())
        }
        Commands::Exists { key } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "EXISTS",
                serde_json::json!({"key": key}),
            )
            .await?;
            print_result(&res, cli.json, |v| println!("{}", v["exists"]));
            Ok(())
        }
        Commands::Incr { key, delta } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "INCR",
                serde_json::json!({"key": key, "delta": delta}),
            )
            .await?;
            print_result(&res, cli.json, |v| println!("{}", v["value"]));
            Ok(())
        }
        Commands::Expire { key, ttl_secs } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "EXPIRE",
                serde_json::json!({"key": key, "ttl_secs": ttl_secs}),
            )
            .await?;
            print_result(&res, cli.json, |v| println!("updated={}", v["updated"]));
            Ok(())
        }
        Commands::Ttl { key } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "TTL",
                serde_json::json!({"key": key}),
            )
            .await?;
            print_result(&res, cli.json, |v| println!("{}", v["ttl_secs"]));
            Ok(())
        }
        Commands::Persist { key } => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "PERSIST",
                serde_json::json!({"key": key}),
            )
            .await?;
            print_result(&res, cli.json, |v| println!("persisted={}", v["persisted"]));
            Ok(())
        }
        Commands::Info => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "INFO",
                serde_json::json!({}),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        Commands::Stats => {
            let res = send_rpc(
                &cli.host,
                cli.port,
                cli.auth_token.as_deref(),
                "STATS",
                serde_json::json!({}),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
    }
}

async fn send_rpc(
    host: &str,
    port: u16,
    token: Option<&str>,
    op: &str,
    args: serde_json::Value,
) -> Result<serde_json::Value> {
    let stream = TcpStream::connect((host, port))
        .await
        .with_context(|| format!("failed connecting to minikv server at {host}:{port}"))?;
    let mut reader = BufReader::new(stream);

    if let Some(tok) = token {
        let auth_resp = send_frame(
            &mut reader,
            &RequestEnvelope {
                id: Uuid::new_v4().to_string(),
                op: "AUTH".into(),
                args: serde_json::json!({ "token": tok }),
            },
        )
        .await?;
        if !auth_resp.ok {
            if let Some(err) = auth_resp.error {
                bail!("{}: {}", err.code, err.message);
            }
            bail!("authentication failed with empty error payload");
        }
    }

    let resp = send_frame(
        &mut reader,
        &RequestEnvelope {
            id: Uuid::new_v4().to_string(),
            op: op.to_string(),
            args,
        },
    )
    .await?;

    if !resp.ok {
        if let Some(err) = resp.error {
            bail!("{}: {}", err.code, err.message);
        }
        bail!("request failed with empty error payload");
    }
    Ok(resp.result.unwrap_or(serde_json::Value::Null))
}

async fn send_frame(
    reader: &mut BufReader<TcpStream>,
    req: &RequestEnvelope,
) -> Result<ResponseEnvelope> {
    let mut payload = serde_json::to_vec(req)?;
    payload.push(b'\n');
    reader.get_mut().write_all(&payload).await?;
    reader.get_mut().flush().await?;

    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        bail!("server closed connection unexpectedly");
    }
    Ok(serde_json::from_str(&line)?)
}

fn print_result(val: &serde_json::Value, as_json: bool, f: impl FnOnce(&serde_json::Value)) {
    if as_json {
        println!("{}", serde_json::to_string_pretty(val).unwrap_or_default());
    } else {
        f(val);
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed installing SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
