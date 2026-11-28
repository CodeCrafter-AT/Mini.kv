use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use minikv_core::{DurabilityMode, KvEngine, KvError};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{watch, Mutex, Semaphore},
};

use crate::protocol::{MsetEntryArg, RequestEnvelope, ResponseEnvelope};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub allow_remote: bool,
    pub auth_token: Option<String>,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub idle_timeout_secs: u64,
    pub request_timeout_secs: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:6380".parse().expect("valid loopback addr"),
            allow_remote: false,
            auth_token: None,
            max_connections: 256,
            max_frame_bytes: 16 * 1024 * 1024 + 16 * 1024,
            idle_timeout_secs: 60,
            request_timeout_secs: 30,
        }
    }
}

impl ServerConfig {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !self.bind_addr.ip().is_loopback() {
            if !self.allow_remote {
                return Err(
                    "refusing non-loopback bind without explicit allow_remote=true (--allow-remote)"
                        .into(),
                );
            }
            if self.auth_token.as_ref().is_none_or(|t| t.trim().is_empty()) {
                return Err(
                    "remote binding requires a non-empty auth_token (--auth-token / MINIKV_AUTH_TOKEN)"
                        .into(),
                );
            }
        }
        if self.max_connections == 0 {
            return Err("max_connections must be > 0".into());
        }
        if self.max_frame_bytes < 1024 {
            return Err("max_frame_bytes must be >= 1024".into());
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct ServerMetrics {
    pub started_at: Instant,
    pub total_requests: AtomicU64,
    pub successful_requests: AtomicU64,
    pub failed_requests: AtomicU64,
    pub active_connections: AtomicUsize,
}

impl ServerMetrics {
    fn new() -> Self {
        Self {
            started_at: Instant::now(),
            total_requests: AtomicU64::new(0),
            successful_requests: AtomicU64::new(0),
            failed_requests: AtomicU64::new(0),
            active_connections: AtomicUsize::new(0),
        }
    }
}

pub struct ServerHandle {
    pub local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl ServerHandle {
    pub async fn shutdown(self) -> std::io::Result<()> {
        let _ = self.shutdown_tx.send(true);
        self.join_handle
            .await
            .map_err(|e| std::io::Error::other(format!("server task join error: {e}")))?
    }
}

/// Starts the async NDJSON TCP server around a single-writer `KvEngine`.
pub async fn start_server(
    engine: KvEngine,
    config: ServerConfig,
) -> std::result::Result<ServerHandle, String> {
    config.validate()?;

    let listener = TcpListener::bind(config.bind_addr)
        .await
        .map_err(|e| format!("failed binding TCP {}: {e}", config.bind_addr))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed reading local_addr: {e}"))?;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let batch_interval_ms = engine.config().batch_sync_interval_ms.max(10);
    let is_batch = engine.config().durability == DurabilityMode::Batch;

    let engine = Arc::new(Mutex::new(engine));
    let metrics = Arc::new(ServerMetrics::new());
    let conn_slots = Arc::new(Semaphore::new(config.max_connections));
    let config = Arc::new(config);

    // Periodic flush for batch durability mode so idle trailing batches sync promptly.
    if is_batch {
        let eng_flush = Arc::clone(&engine);
        let mut rx_flush = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(batch_interval_ms));
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let mut guard = eng_flush.lock().await;
                        let _ = guard.flush();
                    }
                    _ = rx_flush.changed() => {
                        if *rx_flush.borrow() {
                            break;
                        }
                    }
                }
            }
        });
    }

    let join_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                accept_res = listener.accept() => {
                    let (stream, peer) = match accept_res {
                        Ok(pair) => pair,
                        Err(e) => {
                            tracing::warn!(error = %e, "TCP accept error");
                            continue;
                        }
                    };

                    let Ok(permit) = Arc::clone(&conn_slots).try_acquire_owned() else {
                        tracing::warn!(peer = %peer, "connection limit reached; rejecting client");
                        drop(stream);
                        continue;
                    };

                    let eng = Arc::clone(&engine);
                    let cfg = Arc::clone(&config);
                    let met = Arc::clone(&metrics);
                    let rx = shutdown_rx.clone();

                    tokio::spawn(async move {
                        met.active_connections.fetch_add(1, Ordering::Relaxed);
                        handle_connection(stream, eng, cfg, met.clone(), rx).await;
                        met.active_connections.fetch_sub(1, Ordering::Relaxed);
                        drop(permit);
                    });
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }

        // Flush engine cleanly on graceful server shutdown.
        let mut guard = engine.lock().await;
        let _ = guard.flush();
        Ok(())
    });

    Ok(ServerHandle {
        local_addr,
        shutdown_tx,
        join_handle,
    })
}

async fn handle_connection(
    stream: TcpStream,
    engine: Arc<Mutex<KvEngine>>,
    config: Arc<ServerConfig>,
    metrics: Arc<ServerMetrics>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut authenticated = config.auth_token.is_none();

    let idle_dur = Duration::from_secs(config.idle_timeout_secs.max(1));
    let req_dur = Duration::from_secs(config.request_timeout_secs.max(1));

    loop {
        let read_res = tokio::select! {
            res = tokio::time::timeout(idle_dur, read_bounded_line(&mut reader, config.max_frame_bytes)) => res,
            _ = shutdown_rx.changed() => break,
        };

        let line = match read_res {
            Ok(Ok(Some(bytes))) => bytes,
            Ok(Ok(None)) => break, // Clean EOF
            Ok(Err(FrameError::TooLarge)) => {
                metrics.total_requests.fetch_add(1, Ordering::Relaxed);
                metrics.failed_requests.fetch_add(1, Ordering::Relaxed);
                let resp = ResponseEnvelope::err(
                    "",
                    "INVALID_REQUEST",
                    format!(
                        "frame exceeded max_frame_bytes ({})",
                        config.max_frame_bytes
                    ),
                );
                let _ = write_response(&mut write_half, &resp).await;
                break;
            }
            Ok(Err(FrameError::Io)) | Err(_) => break,
        };

        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }

        metrics.total_requests.fetch_add(1, Ordering::Relaxed);
        let mut close_after_write = false;
        let resp = match serde_json::from_slice::<RequestEnvelope>(&line) {
            Ok(req) => {
                let req_id = req.id.clone();
                if req.op.trim().eq_ignore_ascii_case("QUIT") {
                    close_after_write = true;
                }
                match tokio::time::timeout(
                    req_dur,
                    dispatch_request(req, &engine, &config, &metrics, &mut authenticated),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => ResponseEnvelope::err(req_id, "INTERNAL_ERROR", "request timed out"),
                }
            }
            Err(e) => ResponseEnvelope::err(
                "",
                "INVALID_REQUEST",
                format!("malformed JSON request: {e}"),
            ),
        };

        if resp.ok {
            metrics.successful_requests.fetch_add(1, Ordering::Relaxed);
        } else {
            metrics.failed_requests.fetch_add(1, Ordering::Relaxed);
        }

        if write_response(&mut write_half, &resp).await.is_err() || close_after_write {
            break;
        }
    }
}

async fn dispatch_request(
    req: RequestEnvelope,
    engine: &Arc<Mutex<KvEngine>>,
    config: &ServerConfig,
    metrics: &ServerMetrics,
    authenticated: &mut bool,
) -> ResponseEnvelope {
    let op = req.op.trim().to_ascii_uppercase();
    let id = req.id;

    if op == "QUIT" {
        return ResponseEnvelope::ok(id, serde_json::json!({ "bye": true }));
    }

    if op == "AUTH" {
        let Some(expected) = &config.auth_token else {
            *authenticated = true;
            return ResponseEnvelope::ok(id, serde_json::json!({ "authenticated": true }));
        };
        let Some(provided) = req.args.get("token").and_then(|v| v.as_str()) else {
            return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'token' argument");
        };
        if constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
            *authenticated = true;
            return ResponseEnvelope::ok(id, serde_json::json!({ "authenticated": true }));
        }
        return ResponseEnvelope::err(id, "AUTH_FAILED", "invalid authentication token");
    }

    if !*authenticated {
        return ResponseEnvelope::err(
            id,
            "AUTH_REQUIRED",
            "client must authenticate via AUTH first",
        );
    }

    match op.as_str() {
        "PING" => ResponseEnvelope::ok(id, serde_json::json!({ "pong": true })),
        "SET" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let Some(val) = req.args.get("value").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'value' string");
            };
            let ttl_secs = match parse_optional_u64(req.args.get("ttl_secs")) {
                Ok(t) => t,
                Err(msg) => return ResponseEnvelope::err(id, "INVALID_REQUEST", msg),
            };
            let mut guard = engine.lock().await;
            match guard.set(key.as_bytes(), val.as_bytes(), ttl_secs) {
                Ok(()) => ResponseEnvelope::ok(id, serde_json::json!({ "stored": true })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "GET" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let mut guard = engine.lock().await;
            match guard.get(key.as_bytes()) {
                Ok(bytes) => {
                    let s = String::from_utf8_lossy(&bytes).into_owned();
                    ResponseEnvelope::ok(id, serde_json::json!({ "value": s }))
                }
                Err(e) => map_kv_err(id, e),
            }
        }
        "DEL" | "DELETE" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let mut guard = engine.lock().await;
            match guard.del(key.as_bytes()) {
                Ok(deleted) => ResponseEnvelope::ok(id, serde_json::json!({ "deleted": deleted })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "EXISTS" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let mut guard = engine.lock().await;
            match guard.exists(key.as_bytes()) {
                Ok(exists) => ResponseEnvelope::ok(id, serde_json::json!({ "exists": exists })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "MSET" => {
            let Some(entries_val) = req.args.get("entries") else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'entries' array");
            };
            let entries: Vec<MsetEntryArg> = match serde_json::from_value(entries_val.clone()) {
                Ok(v) => v,
                Err(e) => {
                    return ResponseEnvelope::err(
                        id,
                        "INVALID_REQUEST",
                        format!("invalid 'entries' payload: {e}"),
                    )
                }
            };
            let refs: Vec<(&[u8], &[u8], Option<u64>)> = entries
                .iter()
                .map(|e| (e.key.as_bytes(), e.value.as_bytes(), e.ttl_secs))
                .collect();
            let mut guard = engine.lock().await;
            match guard.mset(&refs) {
                Ok(count) => ResponseEnvelope::ok(id, serde_json::json!({ "set_count": count })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "MGET" => {
            let Some(keys_val) = req.args.get("keys").and_then(|v| v.as_array()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'keys' array");
            };
            let mut keys = Vec::with_capacity(keys_val.len());
            for item in keys_val {
                let Some(k) = item.as_str() else {
                    return ResponseEnvelope::err(
                        id,
                        "INVALID_REQUEST",
                        "all items in 'keys' must be strings",
                    );
                };
                keys.push(k);
            }
            let key_bytes: Vec<&[u8]> = keys.iter().map(|s| s.as_bytes()).collect();
            let mut guard = engine.lock().await;
            match guard.mget(&key_bytes) {
                Ok(vals) => {
                    let mut out = BTreeMap::new();
                    for (k, v_opt) in keys.into_iter().zip(vals) {
                        out.insert(
                            k.to_string(),
                            v_opt.map(|b| String::from_utf8_lossy(&b).into_owned()),
                        );
                    }
                    ResponseEnvelope::ok(id, serde_json::json!({ "values": out }))
                }
                Err(e) => map_kv_err(id, e),
            }
        }
        "INCR" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let delta = match req.args.get("delta") {
                None | Some(serde_json::Value::Null) => 1,
                Some(v) => match v.as_i64() {
                    Some(d) => d,
                    None => {
                        return ResponseEnvelope::err(
                            id,
                            "INVALID_REQUEST",
                            "delta must be a 64-bit signed integer",
                        )
                    }
                },
            };
            let mut guard = engine.lock().await;
            match guard.incr(key.as_bytes(), delta) {
                Ok(val) => ResponseEnvelope::ok(id, serde_json::json!({ "value": val })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "EXPIRE" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let Some(ttl_secs) = req.args.get("ttl_secs").and_then(|v| v.as_u64()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'ttl_secs' integer");
            };
            let mut guard = engine.lock().await;
            match guard.expire(key.as_bytes(), ttl_secs) {
                Ok(updated) => ResponseEnvelope::ok(id, serde_json::json!({ "updated": updated })),
                Err(e) => map_kv_err(id, e),
            }
        }
        "TTL" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let mut guard = engine.lock().await;
            match guard.ttl(key.as_bytes()) {
                Ok(ttl_secs) => {
                    ResponseEnvelope::ok(id, serde_json::json!({ "ttl_secs": ttl_secs }))
                }
                Err(e) => map_kv_err(id, e),
            }
        }
        "PERSIST" => {
            let Some(key) = req.args.get("key").and_then(|v| v.as_str()) else {
                return ResponseEnvelope::err(id, "INVALID_REQUEST", "missing 'key' string");
            };
            let mut guard = engine.lock().await;
            match guard.persist(key.as_bytes()) {
                Ok(persisted) => {
                    ResponseEnvelope::ok(id, serde_json::json!({ "persisted": persisted }))
                }
                Err(e) => map_kv_err(id, e),
            }
        }
        "INFO" => {
            let mut guard = engine.lock().await;
            let info = guard.info();
            ResponseEnvelope::ok(
                id,
                serde_json::json!({
                    "version": info.version,
                    "data_dir": info.data_dir,
                    "active_generation": info.active_generation,
                    "durability": info.durability,
                    "live_keys": info.live_keys,
                    "wal_bytes": info.wal_bytes,
                    "last_seq": info.last_seq,
                    "uptime_secs": metrics.started_at.elapsed().as_secs(),
                }),
            )
        }
        "STATS" => {
            let mut guard = engine.lock().await;
            let info = guard.info();
            let estats = guard.stats();
            ResponseEnvelope::ok(
                id,
                serde_json::json!({
                    "uptime_secs": metrics.started_at.elapsed().as_secs(),
                    "total_requests": metrics.total_requests.load(Ordering::Relaxed),
                    "successful_requests": metrics.successful_requests.load(Ordering::Relaxed),
                    "failed_requests": metrics.failed_requests.load(Ordering::Relaxed),
                    "active_connections": metrics.active_connections.load(Ordering::Relaxed),
                    "get_count": estats.get_count,
                    "set_count": estats.set_count,
                    "delete_count": estats.delete_count,
                    "expired_keys": estats.expired_keys_reclaimed,
                    "compactions_completed": estats.compactions_completed,
                    "last_compaction_ms": estats.last_compaction_ms,
                    "live_keys": info.live_keys,
                    "wal_bytes": info.wal_bytes,
                }),
            )
        }
        "COMPACT" => {
            let mut guard = engine.lock().await;
            match guard.compact() {
                Ok(rep) => ResponseEnvelope::ok(
                    id,
                    serde_json::json!({
                        "compacted": true,
                        "previous_generation": rep.previous_generation,
                        "active_generation": rep.active_generation,
                        "live_keys": rep.live_keys,
                        "expired_removed": rep.expired_removed,
                        "wal_bytes_before": rep.wal_bytes_before,
                        "wal_bytes_after": rep.wal_bytes_after,
                        "duration_ms": rep.duration_ms,
                    }),
                ),
                Err(e) => map_kv_err(id, e),
            }
        }
        "FLUSH" => {
            let mut guard = engine.lock().await;
            match guard.flush() {
                Ok(()) => ResponseEnvelope::ok(id, serde_json::json!({ "flushed": true })),
                Err(e) => map_kv_err(id, e),
            }
        }
        _ => ResponseEnvelope::err(
            id,
            "INVALID_REQUEST",
            format!("unsupported operation '{}'", req.op),
        ),
    }
}

fn parse_optional_u64(val: Option<&serde_json::Value>) -> std::result::Result<Option<u64>, String> {
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| "ttl_secs must be a non-negative integer".to_string()),
    }
}

fn map_kv_err(id: String, err: KvError) -> ResponseEnvelope {
    let code = match err {
        KvError::KeyNotFound => "NOT_FOUND",
        KvError::KeyExpired => "EXPIRED",
        KvError::InvalidRequest(_) | KvError::InvalidConfig(_) => "INVALID_REQUEST",
        KvError::InvalidValue(_) => "INVALID_VALUE",
        KvError::Io(_)
        | KvError::Corruption { .. }
        | KvError::TornTail { .. }
        | KvError::SnapshotInvalid(_)
        | KvError::DatabaseAlreadyExists(_)
        | KvError::DatabaseNotInitialized(_)
        | KvError::DatabaseLocked(_) => "STORAGE_ERROR",
    };
    ResponseEnvelope::err(id, code, err.to_string())
}

/// Constant-time byte slice comparison without leaking secret length or prefix position via early exit.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..max_len {
        let ba = a.get(i).copied().unwrap_or(0);
        let bb = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(ba ^ bb);
    }
    diff == 0
}

enum FrameError {
    TooLarge,
    Io,
}

/// Reads a single `\n`-terminated line strictly bounded by `max_bytes` to prevent allocation exhaustion.
async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::result::Result<Option<Vec<u8>>, FrameError> {
    let mut out = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(|_| FrameError::Io)?;
        if available.is_empty() {
            if out.is_empty() {
                return Ok(None);
            }
            return Ok(Some(out));
        }

        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            if out.len() + newline_pos > max_bytes {
                reader.consume(newline_pos + 1);
                return Err(FrameError::TooLarge);
            }
            out.extend_from_slice(&available[..newline_pos]);
            reader.consume(newline_pos + 1);
            return Ok(Some(out));
        }

        let chunk_len = available.len();
        if out.len() + chunk_len > max_bytes {
            reader.consume(chunk_len);
            return Err(FrameError::TooLarge);
        }
        out.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

async fn write_response(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    resp: &ResponseEnvelope,
) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(resp).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await
}
