use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

use crate::{
    config::{DurabilityMode, RecoveryPolicy, StorageConfig},
    errors::{KvError, Result},
    snapshot::{write_snapshot, SnapshotMeta},
    wal::{encode_record, read_wal_records, WalOp, WalRecord},
};

pub const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: u32,
    pub active_generation: u64,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone)]
struct IndexEntry {
    value_offset: u64,
    val_len: u32,
    expires_at_ms: u64,
    seq: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EngineStats {
    pub get_count: u64,
    pub set_count: u64,
    pub delete_count: u64,
    pub expired_keys_reclaimed: u64,
    pub compactions_completed: u64,
    pub last_compaction_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineInfo {
    pub version: String,
    pub data_dir: String,
    pub active_generation: u64,
    pub durability: DurabilityMode,
    pub live_keys: usize,
    pub wal_bytes: u64,
    pub last_seq: u64,
}

#[derive(Debug, Clone)]
pub struct CompactionReport {
    pub previous_generation: u64,
    pub active_generation: u64,
    pub live_keys: usize,
    pub expired_removed: u64,
    pub wal_bytes_before: u64,
    pub wal_bytes_after: u64,
    pub duration_ms: u64,
}

pub fn wal_file_name(generation: u64) -> String {
    format!("wal_{generation:08}.log")
}

pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Persistent single-writer WAL-backed key-value storage engine.
pub struct KvEngine {
    data_dir: PathBuf,
    config: StorageConfig,
    _lock_file: File,
    manifest: Manifest,
    wal_write_file: File,
    wal_read_file: File,
    wal_bytes: u64,
    next_seq: u64,
    index: HashMap<Vec<u8>, IndexEntry>,
    pending_batch_ops: usize,
    last_batch_sync: Instant,
    has_unsynced_writes: bool,
    stats: EngineStats,
}

impl KvEngine {
    /// Initializes an empty database directory cleanly. Fails if already initialized.
    pub fn init(data_dir: &Path) -> Result<()> {
        let manifest_path = data_dir.join("manifest.json");
        if manifest_path.exists() {
            return Err(KvError::DatabaseAlreadyExists(
                data_dir.display().to_string(),
            ));
        }

        fs::create_dir_all(data_dir)?;
        let lock_file = acquire_exclusive_lock(data_dir)?;

        let wal_path = data_dir.join(wal_file_name(1));
        {
            let wf = File::create(&wal_path)?;
            wf.sync_all()?;
        }

        let manifest = Manifest {
            schema_version: SCHEMA_VERSION,
            active_generation: 1,
            created_at_ms: current_epoch_ms(),
        };
        write_manifest_atomic(data_dir, &manifest)?;
        drop(lock_file);
        Ok(())
    }

    /// Opens an initialized database, acquires exclusive lock, and replays WAL into the O(1) offset index.
    pub fn open(data_dir: &Path, config: StorageConfig) -> Result<Self> {
        config.validate()?;
        let manifest_path = data_dir.join("manifest.json");
        if !manifest_path.exists() {
            return Err(KvError::DatabaseNotInitialized(
                data_dir.display().to_string(),
            ));
        }

        let lock_file = acquire_exclusive_lock(data_dir)?;
        cleanup_leftover_tmp_files(data_dir)?;

        let raw_manifest = fs::read_to_string(&manifest_path)?;
        let manifest: Manifest =
            serde_json::from_str(&raw_manifest).map_err(|e| KvError::Corruption {
                offset: 0,
                reason: format!("corrupt manifest.json: {e}"),
            })?;
        if manifest.schema_version != SCHEMA_VERSION {
            return Err(KvError::InvalidConfig(format!(
                "unsupported schema_version {} (expected {SCHEMA_VERSION})",
                manifest.schema_version
            )));
        }

        let wal_path = data_dir.join(wal_file_name(manifest.active_generation));
        let mut wal_file = OpenOptions::new().read(true).write(true).open(&wal_path)?;
        let recovered = read_wal_records(&mut wal_file, &config)?;

        if let Some(torn_bytes) = recovered.torn_tail_bytes {
            let bak_name = format!(
                "{}.torn_{}.bak",
                wal_file_name(manifest.active_generation),
                current_epoch_ms()
            );
            let bak_path = data_dir.join(bak_name);
            fs::write(&bak_path, &torn_bytes)?;
            wal_file.set_len(recovered.valid_offset)?;
            wal_file.sync_all()?;
            tracing::warn!(
                valid_offset = recovered.valid_offset,
                torn_bytes = torn_bytes.len(),
                backup = %bak_path.display(),
                "salvaged torn WAL tail after preserving backup"
            );
        }

        let mut index = HashMap::new();
        let now_ms = current_epoch_ms();

        // Replay all records in strict log order before sweeping expired keys so
        // later PERSIST or EXPIRE records correctly override earlier short TTLs.
        for item in recovered.entries {
            let rec = item.record;
            match rec.op {
                WalOp::Set => {
                    index.insert(
                        rec.key,
                        IndexEntry {
                            value_offset: item.value_offset,
                            val_len: rec.value.len() as u32,
                            expires_at_ms: rec.expires_at_ms,
                            seq: rec.seq,
                        },
                    );
                }
                WalOp::Delete => {
                    index.remove(&rec.key);
                }
                WalOp::Expire => {
                    if let Some(entry) = index.get_mut(&rec.key) {
                        entry.expires_at_ms = rec.expires_at_ms;
                        entry.seq = rec.seq;
                    }
                }
                WalOp::Persist => {
                    if let Some(entry) = index.get_mut(&rec.key) {
                        entry.expires_at_ms = 0;
                        entry.seq = rec.seq;
                    }
                }
            }
        }

        let before_sweep = index.len();
        index.retain(|_, e| !is_expired(e.expires_at_ms, now_ms));
        let expired_during_recovery = (before_sweep - index.len()) as u64;

        wal_file.seek(SeekFrom::End(0))?;
        let wal_bytes = wal_file.metadata()?.len();
        let wal_read_file = File::open(&wal_path)?;

        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            config,
            _lock_file: lock_file,
            manifest,
            wal_write_file: wal_file,
            wal_read_file,
            wal_bytes,
            next_seq: recovered.last_seq + 1,
            index,
            pending_batch_ops: 0,
            last_batch_sync: Instant::now(),
            has_unsynced_writes: false,
            stats: EngineStats {
                expired_keys_reclaimed: expired_during_recovery,
                ..Default::default()
            },
        })
    }

    pub fn set(&mut self, key: &[u8], value: &[u8], ttl_secs: Option<u64>) -> Result<()> {
        let expires_at_ms = compute_expires_at(ttl_secs)?;
        self.set_with_deadline(key, value, expires_at_ms, true)
    }

    fn set_with_deadline(
        &mut self,
        key: &[u8],
        value: &[u8],
        expires_at_ms: u64,
        sync_per_policy: bool,
    ) -> Result<()> {
        self.validate_kv(key, value)?;
        if !self.index.contains_key(key) && self.index.len() >= self.config.max_keys {
            return Err(KvError::InvalidRequest(format!(
                "max_keys limit ({}) reached",
                self.config.max_keys
            )));
        }

        let seq = self.next_seq;
        let rec = WalRecord {
            op: WalOp::Set,
            seq,
            expires_at_ms,
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let encoded = encode_record(&rec)?;
        let rec_offset = self.wal_bytes;
        self.append_encoded_with_sync(&encoded, sync_per_policy)?;
        self.next_seq += 1;

        if expires_at_ms > 0 && is_expired(expires_at_ms, current_epoch_ms()) {
            self.index.remove(key);
        } else {
            let value_offset = rec_offset + 30 + key.len() as u64;
            self.index.insert(
                key.to_vec(),
                IndexEntry {
                    value_offset,
                    val_len: value.len() as u32,
                    expires_at_ms,
                    seq,
                },
            );
        }
        self.stats.set_count += 1;
        Ok(())
    }

    pub fn mset(&mut self, items: &[(&[u8], &[u8], Option<u64>)]) -> Result<usize> {
        let mut prepared = Vec::with_capacity(items.len());
        let mut new_keys = std::collections::HashSet::new();
        for (k, v, ttl) in items {
            self.validate_kv(k, v)?;
            let expires_at_ms = compute_expires_at(*ttl)?;
            if !self.index.contains_key(*k) {
                new_keys.insert(*k);
            }
            prepared.push((*k, *v, expires_at_ms));
        }
        if self.index.len() + new_keys.len() > self.config.max_keys {
            return Err(KvError::InvalidRequest(format!(
                "max_keys limit ({}) exceeded",
                self.config.max_keys
            )));
        }
        for (k, v, expires_at_ms) in prepared {
            self.set_with_deadline(k, v, expires_at_ms, false)?;
        }
        self.flush()?;
        Ok(items.len())
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Vec<u8>> {
        self.validate_key(key)?;
        self.stats.get_count += 1;
        let entry = self.get_live_entry(key)?;
        self.read_value_at(&entry)
    }

    pub fn mget(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            match self.get(k) {
                Ok(v) => out.push(Some(v)),
                Err(KvError::KeyNotFound | KvError::KeyExpired) => out.push(None),
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    pub fn del(&mut self, key: &[u8]) -> Result<bool> {
        self.validate_key(key)?;
        let existed = self.remove_if_expired_or_get(key);
        if !existed {
            return Ok(false);
        }

        let rec = WalRecord {
            op: WalOp::Delete,
            seq: self.next_seq,
            expires_at_ms: 0,
            key: key.to_vec(),
            value: Vec::new(),
        };
        let encoded = encode_record(&rec)?;
        self.append_encoded(&encoded)?;
        self.next_seq += 1;
        self.index.remove(key);
        self.stats.delete_count += 1;
        Ok(true)
    }

    pub fn exists(&mut self, key: &[u8]) -> Result<bool> {
        self.validate_key(key)?;
        Ok(self.remove_if_expired_or_get(key))
    }

    pub fn incr(&mut self, key: &[u8], delta: i64) -> Result<i64> {
        self.validate_key(key)?;
        let (current_val, preserved_expires_at_ms) = match self.get_live_entry(key) {
            Ok(entry) => {
                let raw = self.read_value_at(&entry)?;
                let text = std::str::from_utf8(&raw).map_err(|_| {
                    KvError::InvalidValue("existing value is not valid UTF-8 integer".into())
                })?;
                let parsed = text.trim().parse::<i64>().map_err(|_| {
                    KvError::InvalidValue(format!("value '{text}' is not a valid 64-bit integer"))
                })?;
                (parsed, entry.expires_at_ms)
            }
            Err(KvError::KeyNotFound | KvError::KeyExpired) => (0, 0),
            Err(e) => return Err(e),
        };

        let next_val = current_val
            .checked_add(delta)
            .ok_or_else(|| KvError::InvalidValue("integer increment overflow".into()))?;

        let serialized = next_val.to_string();
        self.set_with_deadline(key, serialized.as_bytes(), preserved_expires_at_ms, true)?;
        Ok(next_val)
    }

    pub fn expire(&mut self, key: &[u8], ttl_secs: u64) -> Result<bool> {
        self.validate_key(key)?;
        if !self.remove_if_expired_or_get(key) {
            return Ok(false);
        }

        if ttl_secs == 0 {
            return self.del(key);
        }

        let expires_at_ms = compute_expires_at(Some(ttl_secs))?;
        let seq = self.next_seq;
        let rec = WalRecord {
            op: WalOp::Expire,
            seq,
            expires_at_ms,
            key: key.to_vec(),
            value: Vec::new(),
        };
        let encoded = encode_record(&rec)?;
        self.append_encoded(&encoded)?;
        self.next_seq += 1;

        if let Some(entry) = self.index.get_mut(key) {
            entry.expires_at_ms = expires_at_ms;
            entry.seq = seq;
        }
        Ok(true)
    }

    /// Returns remaining TTL in seconds, `-1` if persistent, or `-2` if missing/expired.
    pub fn ttl(&mut self, key: &[u8]) -> Result<i64> {
        self.validate_key(key)?;
        match self.get_live_entry(key) {
            Ok(entry) => {
                if entry.expires_at_ms == 0 {
                    Ok(-1)
                } else {
                    let now = current_epoch_ms();
                    let rem_ms = entry.expires_at_ms.saturating_sub(now);
                    Ok((rem_ms / 1000) as i64)
                }
            }
            Err(KvError::KeyNotFound | KvError::KeyExpired) => Ok(-2),
            Err(e) => Err(e),
        }
    }

    pub fn persist(&mut self, key: &[u8]) -> Result<bool> {
        self.validate_key(key)?;
        let entry = match self.get_live_entry(key) {
            Ok(e) => e,
            Err(KvError::KeyNotFound | KvError::KeyExpired) => return Ok(false),
            Err(e) => return Err(e),
        };
        if entry.expires_at_ms == 0 {
            return Ok(false);
        }

        let seq = self.next_seq;
        let rec = WalRecord {
            op: WalOp::Persist,
            seq,
            expires_at_ms: 0,
            key: key.to_vec(),
            value: Vec::new(),
        };
        let encoded = encode_record(&rec)?;
        self.append_encoded(&encoded)?;
        self.next_seq += 1;

        if let Some(e) = self.index.get_mut(key) {
            e.expires_at_ms = 0;
            e.seq = seq;
        }
        Ok(true)
    }

    /// Reclaims deleted and expired entries by writing and verifying a fresh WAL generation.
    pub fn compact(&mut self) -> Result<CompactionReport> {
        let started = Instant::now();
        let prev_gen = self.manifest.active_generation;
        let next_gen = prev_gen + 1;
        let wal_bytes_before = self.wal_bytes;

        let expired_removed = self.sweep_expired();

        let tmp_wal_path = self
            .data_dir
            .join(format!("{}.tmp", wal_file_name(next_gen)));
        let final_wal_path = self.data_dir.join(wal_file_name(next_gen));

        let mut new_index = HashMap::with_capacity(self.index.len());
        let mut keys: Vec<Vec<u8>> = self.index.keys().cloned().collect();
        keys.sort();

        let mut seq_counter = 0u64;
        let mut offset_counter = 0u64;

        {
            let mut tmp_file = File::create(&tmp_wal_path)?;
            for key in keys {
                if let Some(entry) = self.index.get(&key).cloned() {
                    let val = self.read_value_at(&entry)?;
                    seq_counter += 1;
                    let rec = WalRecord {
                        op: WalOp::Set,
                        seq: seq_counter,
                        expires_at_ms: entry.expires_at_ms,
                        key: key.clone(),
                        value: val,
                    };
                    let encoded = encode_record(&rec)?;
                    tmp_file.write_all(&encoded)?;
                    let value_offset = offset_counter + 30 + key.len() as u64;
                    new_index.insert(
                        key,
                        IndexEntry {
                            value_offset,
                            val_len: entry.val_len,
                            expires_at_ms: entry.expires_at_ms,
                            seq: seq_counter,
                        },
                    );
                    offset_counter += encoded.len() as u64;
                }
            }
            tmp_file.sync_all()?;
        }

        // Verify newly written generation completely before activating it.
        {
            let mut verify_file = File::open(&tmp_wal_path)?;
            let mut strict_cfg = self.config.clone();
            strict_cfg.recovery_policy = RecoveryPolicy::Strict;
            let recovered = read_wal_records(&mut verify_file, &strict_cfg)?;
            if recovered.entries.len() != new_index.len() {
                let _ = fs::remove_file(&tmp_wal_path);
                return Err(KvError::Corruption {
                    offset: 0,
                    reason: "compacted generation verification record-count mismatch".into(),
                });
            }
        }

        fs::rename(&tmp_wal_path, &final_wal_path)?;
        let next_manifest = Manifest {
            schema_version: SCHEMA_VERSION,
            active_generation: next_gen,
            created_at_ms: self.manifest.created_at_ms,
        };
        write_manifest_atomic(&self.data_dir, &next_manifest)?;

        // Switch engine handles to the newly activated generation.
        let new_write_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&final_wal_path)?;
        let new_read_file = File::open(&final_wal_path)?;
        self.wal_write_file = new_write_file;
        self.wal_write_file.seek(SeekFrom::End(0))?;
        self.wal_read_file = new_read_file;
        self.manifest = next_manifest;
        self.index = new_index;
        self.wal_bytes = offset_counter;
        self.next_seq = seq_counter + 1;
        self.pending_batch_ops = 0;
        self.has_unsynced_writes = false;
        self.last_batch_sync = Instant::now();

        // Remove superseded WAL generation safely after manifest activation.
        let old_wal_path = self.data_dir.join(wal_file_name(prev_gen));
        let _ = fs::remove_file(old_wal_path);

        let duration_ms = started.elapsed().as_millis() as u64;
        self.stats.compactions_completed += 1;
        self.stats.last_compaction_ms = duration_ms;

        Ok(CompactionReport {
            previous_generation: prev_gen,
            active_generation: next_gen,
            live_keys: self.index.len(),
            expired_removed,
            wal_bytes_before,
            wal_bytes_after: self.wal_bytes,
            duration_ms,
        })
    }

    pub fn create_snapshot(&mut self, output_dir: &Path) -> Result<SnapshotMeta> {
        self.flush()?;
        self.sweep_expired();
        let mut keys: Vec<Vec<u8>> = self.index.keys().cloned().collect();
        keys.sort();

        let mut records = Vec::with_capacity(keys.len());
        for (idx, k) in keys.into_iter().enumerate() {
            if let Some(entry) = self.index.get(&k).cloned() {
                let value = self.read_value_at(&entry)?;
                records.push(WalRecord {
                    op: WalOp::Set,
                    seq: (idx as u64) + 1,
                    expires_at_ms: entry.expires_at_ms,
                    key: k,
                    value,
                });
            }
        }
        write_snapshot(output_dir, self.next_seq.saturating_sub(1), records)
    }

    pub fn sweep_expired(&mut self) -> u64 {
        let now = current_epoch_ms();
        let before = self.index.len();
        self.index.retain(|_, e| !is_expired(e.expires_at_ms, now));
        let removed = (before - self.index.len()) as u64;
        self.stats.expired_keys_reclaimed += removed;
        removed
    }

    pub fn flush(&mut self) -> Result<()> {
        self.wal_write_file.flush()?;
        if self.has_unsynced_writes && self.config.durability != DurabilityMode::None {
            self.wal_write_file.sync_data()?;
            self.has_unsynced_writes = false;
        }
        self.pending_batch_ops = 0;
        self.last_batch_sync = Instant::now();
        Ok(())
    }

    pub fn info(&mut self) -> EngineInfo {
        self.sweep_expired();
        EngineInfo {
            version: env!("CARGO_PKG_VERSION").to_string(),
            data_dir: self.data_dir.display().to_string(),
            active_generation: self.manifest.active_generation,
            durability: self.config.durability,
            live_keys: self.index.len(),
            wal_bytes: self.wal_bytes,
            last_seq: self.next_seq.saturating_sub(1),
        }
    }

    pub fn stats(&self) -> EngineStats {
        self.stats.clone()
    }

    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    fn validate_key(&self, key: &[u8]) -> Result<()> {
        if key.is_empty() || key.len() > self.config.max_key_size {
            return Err(KvError::InvalidRequest(format!(
                "key length {} out of bounds (1..={})",
                key.len(),
                self.config.max_key_size
            )));
        }
        Ok(())
    }

    fn validate_kv(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.validate_key(key)?;
        if value.len() > self.config.max_value_size {
            return Err(KvError::InvalidRequest(format!(
                "value length {} exceeds max_value_size ({})",
                value.len(),
                self.config.max_value_size
            )));
        }
        Ok(())
    }

    fn append_encoded(&mut self, encoded: &[u8]) -> Result<()> {
        self.append_encoded_with_sync(encoded, true)
    }

    fn append_encoded_with_sync(&mut self, encoded: &[u8], sync_per_policy: bool) -> Result<()> {
        let prev_wal_bytes = self.wal_bytes;
        if let Err(err) = self.wal_write_file.write_all(encoded) {
            let _ = self.wal_write_file.seek(SeekFrom::Start(prev_wal_bytes));
            let _ = self.wal_write_file.set_len(prev_wal_bytes);
            return Err(err.into());
        }
        self.wal_bytes += encoded.len() as u64;
        self.has_unsynced_writes = true;

        if !sync_per_policy {
            return Ok(());
        }

        match self.config.durability {
            DurabilityMode::Always => {
                self.wal_write_file.sync_data()?;
                self.has_unsynced_writes = false;
            }
            DurabilityMode::Batch => {
                self.pending_batch_ops += 1;
                if self.pending_batch_ops >= self.config.batch_sync_ops
                    || self.last_batch_sync.elapsed().as_millis() as u64
                        >= self.config.batch_sync_interval_ms
                {
                    self.wal_write_file.sync_data()?;
                    self.pending_batch_ops = 0;
                    self.has_unsynced_writes = false;
                    self.last_batch_sync = Instant::now();
                }
            }
            DurabilityMode::None => {}
        }
        Ok(())
    }

    fn get_live_entry(&mut self, key: &[u8]) -> Result<IndexEntry> {
        let Some(entry) = self.index.get(key).cloned() else {
            return Err(KvError::KeyNotFound);
        };
        if is_expired(entry.expires_at_ms, current_epoch_ms()) {
            self.index.remove(key);
            self.stats.expired_keys_reclaimed += 1;
            return Err(KvError::KeyExpired);
        }
        Ok(entry)
    }

    fn remove_if_expired_or_get(&mut self, key: &[u8]) -> bool {
        match self.get_live_entry(key) {
            Ok(_) => true,
            Err(KvError::KeyNotFound | KvError::KeyExpired) => false,
            Err(_) => false,
        }
    }

    fn read_value_at(&mut self, entry: &IndexEntry) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; entry.val_len as usize];
        self.wal_read_file
            .seek(SeekFrom::Start(entry.value_offset))?;
        self.wal_read_file.read_exact(&mut buf)?;
        Ok(buf)
    }
}

impl Drop for KvEngine {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

fn is_expired(expires_at_ms: u64, now_ms: u64) -> bool {
    expires_at_ms > 0 && now_ms >= expires_at_ms
}

fn compute_expires_at(ttl_secs: Option<u64>) -> Result<u64> {
    let Some(secs) = ttl_secs else {
        return Ok(0);
    };
    let delta_ms = secs
        .checked_mul(1000)
        .ok_or_else(|| KvError::InvalidRequest("TTL seconds overflow".into()))?;
    current_epoch_ms()
        .checked_add(delta_ms)
        .ok_or_else(|| KvError::InvalidRequest("expiration timestamp overflow".into()))
}

fn acquire_exclusive_lock(data_dir: &Path) -> Result<File> {
    let lock_path = data_dir.join("minikv.lock");
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)?;
    file.try_lock()
        .map_err(|_| KvError::DatabaseLocked(data_dir.display().to_string()))?;
    Ok(file)
}

fn write_manifest_atomic(data_dir: &Path, manifest: &Manifest) -> Result<()> {
    let tmp = data_dir.join("manifest.json.tmp");
    let final_path = data_dir.join("manifest.json");
    let json = serde_json::to_string_pretty(manifest)
        .map_err(|e| KvError::InvalidConfig(format!("manifest serialization failed: {e}")))?;
    {
        let mut f = File::create(&tmp)?;
        f.write_all(json.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &final_path)?;
    Ok(())
}

fn cleanup_leftover_tmp_files(data_dir: &Path) -> Result<()> {
    for entry in fs::read_dir(data_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".tmp") {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}
