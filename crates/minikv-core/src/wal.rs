use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
};

use crc32c::crc32c;

use crate::{
    config::{RecoveryPolicy, StorageConfig},
    errors::{KvError, Result},
};

pub const WAL_MAGIC: &[u8; 4] = b"MKV1";
pub const WAL_VERSION: u8 = 1;
pub const HEADER_LEN: usize = 30;
pub const TRAILER_LEN: usize = 4;
pub const RECORD_OVERHEAD: usize = HEADER_LEN + TRAILER_LEN;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WalOp {
    Set = 1,
    Delete = 2,
    Expire = 3,
    Persist = 4,
}

impl WalOp {
    pub fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Set),
            2 => Some(Self::Delete),
            3 => Some(Self::Expire),
            4 => Some(Self::Persist),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub op: WalOp,
    pub seq: u64,
    pub expires_at_ms: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RecoveredEntry {
    pub record: WalRecord,
    pub record_offset: u64,
    pub value_offset: u64,
}

#[derive(Debug)]
pub struct RecoveredWal {
    pub entries: Vec<RecoveredEntry>,
    pub valid_offset: u64,
    pub last_seq: u64,
    pub torn_tail_bytes: Option<Vec<u8>>,
}

/// Encodes a WAL record in deterministic little-endian MKV1 format with trailing CRC32C.
pub fn encode_record(rec: &WalRecord) -> Result<Vec<u8>> {
    let key_len = u32::try_from(rec.key.len())
        .map_err(|_| KvError::InvalidRequest("key exceeds u32 length".into()))?;
    let val_len = u32::try_from(rec.value.len())
        .map_err(|_| KvError::InvalidRequest("value exceeds u32 length".into()))?;

    let total = RECORD_OVERHEAD
        .checked_add(rec.key.len())
        .and_then(|n| n.checked_add(rec.value.len()))
        .ok_or_else(|| KvError::InvalidRequest("record length overflow".into()))?;

    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(WAL_MAGIC);
    buf.push(WAL_VERSION);
    buf.push(rec.op as u8);
    buf.extend_from_slice(&rec.seq.to_le_bytes());
    buf.extend_from_slice(&rec.expires_at_ms.to_le_bytes());
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(&val_len.to_le_bytes());
    buf.extend_from_slice(&rec.key);
    buf.extend_from_slice(&rec.value);

    let checksum = crc32c(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    Ok(buf)
}

/// Reads and verifies all WAL records sequentially from offset 0.
pub fn read_wal_records(file: &mut File, config: &StorageConfig) -> Result<RecoveredWal> {
    let total_len = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;

    let mut entries = Vec::new();
    let mut offset: u64 = 0;
    let mut prev_seq: u64 = 0;

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < HEADER_LEN as u64 {
            return handle_torn_tail(
                file,
                offset,
                remaining,
                config.recovery_policy,
                entries,
                prev_seq,
            );
        }

        let mut hdr = [0u8; HEADER_LEN];
        file.read_exact(&mut hdr)?;

        if &hdr[0..4] != WAL_MAGIC {
            // Check if this is a truncated magic at the very end (< 4 bytes handled above)
            return Err(KvError::Corruption {
                offset,
                reason: format!("invalid record magic {:?}", &hdr[0..4]),
            });
        }

        let version = hdr[4];
        if version != WAL_VERSION {
            return Err(KvError::Corruption {
                offset,
                reason: format!("unsupported record version {version}"),
            });
        }

        let op = WalOp::from_byte(hdr[5]).ok_or_else(|| KvError::Corruption {
            offset,
            reason: format!("invalid operation type {}", hdr[5]),
        })?;

        let seq = u64::from_le_bytes(hdr[6..14].try_into().expect("8 bytes"));
        let expires_at_ms = u64::from_le_bytes(hdr[14..22].try_into().expect("8 bytes"));
        let key_len = u32::from_le_bytes(hdr[22..26].try_into().expect("4 bytes")) as usize;
        let val_len = u32::from_le_bytes(hdr[26..30].try_into().expect("4 bytes")) as usize;

        if key_len == 0 || key_len > config.max_key_size {
            return Err(KvError::Corruption {
                offset,
                reason: format!(
                    "key_len {key_len} out of bounds (1..={})",
                    config.max_key_size
                ),
            });
        }
        if val_len > config.max_value_size {
            return Err(KvError::Corruption {
                offset,
                reason: format!(
                    "val_len {val_len} exceeds max_value_size ({})",
                    config.max_value_size
                ),
            });
        }

        let rec_total = RECORD_OVERHEAD
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .ok_or_else(|| KvError::Corruption {
                offset,
                reason: "record size arithmetic overflow".into(),
            })?;
        if rec_total > config.max_record_size {
            return Err(KvError::Corruption {
                offset,
                reason: format!("record size {rec_total} exceeds max_record_size"),
            });
        }

        if (rec_total as u64) > remaining {
            return handle_torn_tail(
                file,
                offset,
                remaining,
                config.recovery_policy,
                entries,
                prev_seq,
            );
        }

        let mut payload = vec![0u8; key_len + val_len + TRAILER_LEN];
        file.read_exact(&mut payload)?;

        let key = payload[..key_len].to_vec();
        let value = payload[key_len..key_len + val_len].to_vec();
        let stored_crc = u32::from_le_bytes(
            payload[key_len + val_len..key_len + val_len + TRAILER_LEN]
                .try_into()
                .expect("4 bytes"),
        );

        let mut crc_input = Vec::with_capacity(HEADER_LEN + key_len + val_len);
        crc_input.extend_from_slice(&hdr);
        crc_input.extend_from_slice(&key);
        crc_input.extend_from_slice(&value);
        let computed_crc = crc32c(&crc_input);

        if stored_crc != computed_crc {
            return Err(KvError::Corruption {
                offset,
                reason: format!(
                    "CRC32C mismatch (expected 0x{stored_crc:08x}, computed 0x{computed_crc:08x})"
                ),
            });
        }

        if seq == 0 || seq <= prev_seq {
            return Err(KvError::Corruption {
                offset,
                reason: format!(
                    "non-monotonic sequence number {seq} (previous valid seq was {prev_seq})"
                ),
            });
        }

        let value_offset = offset + HEADER_LEN as u64 + key_len as u64;
        entries.push(RecoveredEntry {
            record: WalRecord {
                op,
                seq,
                expires_at_ms,
                key,
                value,
            },
            record_offset: offset,
            value_offset,
        });

        prev_seq = seq;
        offset += rec_total as u64;
    }

    Ok(RecoveredWal {
        entries,
        valid_offset: offset,
        last_seq: prev_seq,
        torn_tail_bytes: None,
    })
}

fn handle_torn_tail(
    file: &mut File,
    valid_offset: u64,
    tail_bytes_len: u64,
    policy: RecoveryPolicy,
    entries: Vec<RecoveredEntry>,
    last_seq: u64,
) -> Result<RecoveredWal> {
    match policy {
        RecoveryPolicy::Strict => Err(KvError::TornTail {
            valid_offset,
            tail_bytes: tail_bytes_len,
        }),
        RecoveryPolicy::SalvageTornTail => {
            file.seek(SeekFrom::Start(valid_offset))?;
            let mut tail = vec![0u8; tail_bytes_len as usize];
            file.read_exact(&mut tail)?;
            Ok(RecoveredWal {
                entries,
                valid_offset,
                last_seq,
                torn_tail_bytes: Some(tail),
            })
        }
    }
}
