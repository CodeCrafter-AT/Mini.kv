use serde::{Deserialize, Serialize};

use crate::errors::{KvError, Result};

/// Write synchronization durability contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum DurabilityMode {
    /// Synchronize each acknowledged write to disk (`sync_data`).
    #[default]
    Always,
    /// Synchronize after `batch_sync_ops` writes or `batch_sync_interval_ms`.
    Batch,
    /// Write to OS page cache without explicit fsync (for experiments/benchmarks only).
    None,
}

impl std::fmt::Display for DurabilityMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Always => f.write_str("always"),
            Self::Batch => f.write_str("batch"),
            Self::None => f.write_str("none"),
        }
    }
}

impl std::str::FromStr for DurabilityMode {
    type Err = KvError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "always" => Ok(Self::Always),
            "batch" => Ok(Self::Batch),
            "none" => Ok(Self::None),
            other => Err(KvError::InvalidConfig(format!(
                "invalid durability mode '{other}' (expected always|batch|none)"
            ))),
        }
    }
}

/// Policy for handling an incomplete or invalid trailing WAL record at EOF during startup recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryPolicy {
    /// Refuse to modify a damaged WAL automatically; report TornTail with exact offset.
    #[default]
    Strict,
    /// Back up damaged trailing bytes to `wal_<gen>.torn_<ts>.bak`, truncate to last valid record, and recover.
    SalvageTornTail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub max_key_size: usize,
    pub max_value_size: usize,
    pub max_record_size: usize,
    pub max_keys: usize,
    pub durability: DurabilityMode,
    pub batch_sync_ops: usize,
    pub batch_sync_interval_ms: u64,
    pub recovery_policy: RecoveryPolicy,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            max_key_size: 4 * 1024,
            max_value_size: 16 * 1024 * 1024,
            max_record_size: 16 * 1024 * 1024 + 8 * 1024,
            max_keys: 1_000_000,
            durability: DurabilityMode::Always,
            batch_sync_ops: 64,
            batch_sync_interval_ms: 50,
            recovery_policy: RecoveryPolicy::Strict,
        }
    }
}

impl StorageConfig {
    pub fn validate(&self) -> Result<()> {
        if self.max_key_size == 0 {
            return Err(KvError::InvalidConfig("max_key_size must be > 0".into()));
        }
        if self.max_value_size == 0 {
            return Err(KvError::InvalidConfig("max_value_size must be > 0".into()));
        }
        if self.max_record_size < self.max_key_size + self.max_value_size + 34 {
            return Err(KvError::InvalidConfig(
                "max_record_size must accommodate max_key_size + max_value_size + 34 bytes header/CRC".into(),
            ));
        }
        if self.max_keys == 0 {
            return Err(KvError::InvalidConfig("max_keys must be > 0".into()));
        }
        if self.durability == DurabilityMode::Batch && self.batch_sync_ops == 0 {
            return Err(KvError::InvalidConfig(
                "batch_sync_ops must be > 0 in batch durability mode".into(),
            ));
        }
        Ok(())
    }
}
