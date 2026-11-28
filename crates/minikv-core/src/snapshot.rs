use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    config::StorageConfig,
    engine::{current_epoch_ms, wal_file_name, Manifest, SCHEMA_VERSION},
    errors::{KvError, Result},
    wal::{encode_record, read_wal_records, WalOp, WalRecord},
};

pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;
const SNAPSHOT_DATA_FILE: &str = "snapshot.dat";
const SNAPSHOT_META_FILE: &str = "snapshot.meta.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub format_version: u32,
    pub seq: u64,
    pub key_count: usize,
    pub data_bytes: u64,
    pub sha256: String,
    pub created_at_ms: u64,
}

/// Writes a crash-safe snapshot into `snapshot_dir` from an iterator of live records.
pub fn write_snapshot(
    snapshot_dir: &Path,
    last_seq: u64,
    records: Vec<WalRecord>,
) -> Result<SnapshotMeta> {
    if snapshot_dir.exists() {
        let mut entries = fs::read_dir(snapshot_dir)?;
        if entries.next().is_some() {
            return Err(KvError::SnapshotInvalid(format!(
                "snapshot destination '{}' already exists and is not empty",
                snapshot_dir.display()
            )));
        }
    } else {
        fs::create_dir_all(snapshot_dir)?;
    }

    let tmp_data = snapshot_dir.join(format!("{SNAPSHOT_DATA_FILE}.tmp"));
    let final_data = snapshot_dir.join(SNAPSHOT_DATA_FILE);
    let tmp_meta = snapshot_dir.join(format!("{SNAPSHOT_META_FILE}.tmp"));
    let final_meta = snapshot_dir.join(SNAPSHOT_META_FILE);

    let mut file = File::create(&tmp_data)?;
    let mut hasher = Sha256::new();
    let mut data_bytes: u64 = 0;

    for (idx, mut rec) in records.into_iter().enumerate() {
        rec.op = WalOp::Set;
        if rec.seq == 0 {
            rec.seq = (idx as u64) + 1;
        }
        let encoded = encode_record(&rec)?;
        file.write_all(&encoded)?;
        hasher.update(&encoded);
        data_bytes += encoded.len() as u64;
    }
    file.sync_all()?;
    drop(file);

    let sha256 = format!("{:x}", hasher.finalize());
    let meta = SnapshotMeta {
        format_version: SNAPSHOT_FORMAT_VERSION,
        seq: last_seq,
        key_count: count_lines_or_records_from_tmp(&tmp_data)?,
        data_bytes,
        sha256,
        created_at_ms: current_epoch_ms(),
    };

    fs::rename(&tmp_data, &final_data)?;
    let meta_json = serde_json::to_string_pretty(&meta)
        .map_err(|e| KvError::SnapshotInvalid(format!("failed serializing snapshot meta: {e}")))?;
    {
        let mut mf = File::create(&tmp_meta)?;
        mf.write_all(meta_json.as_bytes())?;
        mf.sync_all()?;
    }
    fs::rename(&tmp_meta, &final_meta)?;

    Ok(meta)
}

fn count_lines_or_records_from_tmp(path: &Path) -> Result<usize> {
    let mut f = File::open(path)?;
    let mut cfg = StorageConfig::default();
    cfg.max_value_size = 64 * 1024 * 1024;
    cfg.max_record_size = cfg.max_value_size + 16 * 1024;
    let recovered = read_wal_records(&mut f, &cfg)?;
    Ok(recovered.entries.len())
}

/// Verifies snapshot metadata, SHA-256 digest, and every WAL record CRC32C inside `snapshot.dat`.
pub fn verify_snapshot(snapshot_dir: &Path, config: &StorageConfig) -> Result<SnapshotMeta> {
    let meta_path = snapshot_dir.join(SNAPSHOT_META_FILE);
    let data_path = snapshot_dir.join(SNAPSHOT_DATA_FILE);

    if !meta_path.exists() || !data_path.exists() {
        return Err(KvError::SnapshotInvalid(format!(
            "snapshot at '{}' is incomplete (missing metadata or data file)",
            snapshot_dir.display()
        )));
    }

    let raw_meta = fs::read_to_string(&meta_path)?;
    let meta: SnapshotMeta = serde_json::from_str(&raw_meta)
        .map_err(|e| KvError::SnapshotInvalid(format!("corrupt snapshot metadata: {e}")))?;

    if meta.format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(KvError::SnapshotInvalid(format!(
            "unsupported snapshot format_version {}",
            meta.format_version
        )));
    }

    let mut file = File::open(&data_path)?;
    let actual_len = file.metadata()?.len();
    if actual_len != meta.data_bytes {
        return Err(KvError::SnapshotInvalid(format!(
            "snapshot data size mismatch: expected {}, actual {actual_len}",
            meta.data_bytes
        )));
    }

    let actual_sha256 = compute_file_sha256(&mut file)?;
    if actual_sha256 != meta.sha256 {
        return Err(KvError::SnapshotInvalid(format!(
            "snapshot SHA-256 mismatch: expected {}, actual {actual_sha256}",
            meta.sha256
        )));
    }

    let mut strict_cfg = config.clone();
    strict_cfg.recovery_policy = crate::config::RecoveryPolicy::Strict;
    let recovered = read_wal_records(&mut file, &strict_cfg)?;
    if recovered.entries.len() != meta.key_count {
        return Err(KvError::SnapshotInvalid(format!(
            "snapshot record count mismatch: expected {}, found {}",
            meta.key_count,
            recovered.entries.len()
        )));
    }

    Ok(meta)
}

/// Verifies a snapshot and restores it atomically into an uninitialized `target_data_dir`.
pub fn restore_snapshot(
    snapshot_dir: &Path,
    target_data_dir: &Path,
    config: &StorageConfig,
) -> Result<SnapshotMeta> {
    let meta = verify_snapshot(snapshot_dir, config)?;

    let manifest_path = target_data_dir.join("manifest.json");
    let wal1_path = target_data_dir.join(wal_file_name(1));
    if manifest_path.exists() || wal1_path.exists() {
        return Err(KvError::DatabaseAlreadyExists(
            target_data_dir.display().to_string(),
        ));
    }

    fs::create_dir_all(target_data_dir)?;

    let src_data = snapshot_dir.join(SNAPSHOT_DATA_FILE);
    let tmp_wal = target_data_dir.join(format!("{}.tmp", wal_file_name(1)));
    fs::copy(&src_data, &tmp_wal)?;
    {
        let wf = File::open(&tmp_wal)?;
        wf.sync_all()?;
    }
    fs::rename(&tmp_wal, &wal1_path)?;

    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        active_generation: 1,
        created_at_ms: current_epoch_ms(),
    };
    let tmp_manifest = target_data_dir.join("manifest.json.tmp");
    {
        let mut mf = File::create(&tmp_manifest)?;
        let json = serde_json::to_string_pretty(&manifest)
            .map_err(|e| KvError::SnapshotInvalid(e.to_string()))?;
        mf.write_all(json.as_bytes())?;
        mf.sync_all()?;
    }
    fs::rename(&tmp_manifest, &manifest_path)?;

    Ok(meta)
}

fn compute_file_sha256(file: &mut File) -> Result<String> {
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}
