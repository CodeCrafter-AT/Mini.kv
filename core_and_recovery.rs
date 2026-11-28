use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    thread,
    time::Duration,
};

use minikv_core::{
    config::{DurabilityMode, RecoveryPolicy, StorageConfig},
    engine::{wal_file_name, KvEngine},
    errors::KvError,
    restore_snapshot, verify_snapshot,
    wal::{encode_record, read_wal_records, WalOp, WalRecord},
};

#[test]
fn wal_roundtrip_set_get_del_exists_mset_mget_incr_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();

    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        db.set(b"k1", b"v1", None).unwrap();
        db.set(b"k1", b"v2", None).unwrap();
        assert_eq!(db.get(b"k1").unwrap(), b"v2");
        assert!(db.exists(b"k1").unwrap());

        assert_eq!(db.incr(b"visits", 1).unwrap(), 1);
        assert_eq!(db.incr(b"visits", 4).unwrap(), 5);
        assert!(matches!(
            db.incr(b"k1", 1).unwrap_err(),
            KvError::InvalidValue(_)
        ));

        db.mset(&[(b"a", b"1", None), (b"b", b"2", None)]).unwrap();
        let vals = db.mget(&[b"a", b"missing", b"b"]).unwrap();
        assert_eq!(vals, vec![Some(b"1".to_vec()), None, Some(b"2".to_vec())]);

        assert!(db.del(b"a").unwrap());
        assert!(!db.del(b"a").unwrap());
        assert!(!db.exists(b"a").unwrap());
    }

    // Reopen after clean restart and verify state reconstructed from WAL.
    let mut db2 = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
    assert_eq!(db2.get(b"k1").unwrap(), b"v2");
    assert_eq!(db2.get(b"visits").unwrap(), b"5");
    assert_eq!(db2.get(b"b").unwrap(), b"2");
    assert!(matches!(db2.get(b"a").unwrap_err(), KvError::KeyNotFound));
}

#[test]
fn ttl_expire_and_persist_survive_restart() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();

    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        db.set(b"ephemeral", b"gone-soon", Some(1)).unwrap();
        db.set(b"promoted", b"stays", Some(1)).unwrap();
        assert!(db.persist(b"promoted").unwrap());
        assert_eq!(db.ttl(b"promoted").unwrap(), -1);
        assert!(db.ttl(b"ephemeral").unwrap() >= 0);

        db.set(b"later", b"val", None).unwrap();
        assert!(db.expire(b"later", 60).unwrap());
        assert!(db.ttl(b"later").unwrap() > 0);
    }

    thread::sleep(Duration::from_millis(1150));

    let mut db2 = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
    assert!(matches!(
        db2.get(b"ephemeral").unwrap_err(),
        KvError::KeyNotFound
    ));
    assert_eq!(db2.ttl(b"ephemeral").unwrap(), -2);
    assert_eq!(db2.get(b"promoted").unwrap(), b"stays");
    assert_eq!(db2.ttl(b"promoted").unwrap(), -1);
    assert!(db2.ttl(b"later").unwrap() > 0);
}

#[test]
fn recovery_detects_truncated_tail_invalid_crc_middle_corruption_and_dup_seq() {
    // 1. Truncated final record: Strict rejects without modifying; SalvageTornTail backs up and recovers.
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        db.set(b"good1", b"val1", None).unwrap();
        db.set(b"good2", b"val2", None).unwrap();
    }

    let wal_path = tmp.path().join(wal_file_name(1));
    let original_len = fs::metadata(&wal_path).unwrap().len();
    {
        let f = OpenOptions::new().write(true).open(&wal_path).unwrap();
        f.set_len(original_len - 5).unwrap();
    }

    let err = KvEngine::open(tmp.path(), StorageConfig::default())
        .err()
        .unwrap();
    assert!(matches!(err, KvError::TornTail { .. }));
    // Verify Strict mode did NOT overwrite or truncate the damaged file.
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), original_len - 5);

    let salvage_cfg = StorageConfig {
        recovery_policy: RecoveryPolicy::SalvageTornTail,
        ..Default::default()
    };
    {
        let mut db = KvEngine::open(tmp.path(), salvage_cfg).unwrap();
        assert_eq!(db.get(b"good1").unwrap(), b"val1");
        assert!(matches!(
            db.get(b"good2").unwrap_err(),
            KvError::KeyNotFound
        ));
    }
    let has_bak = fs::read_dir(tmp.path())
        .unwrap()
        .flatten()
        .any(|e| e.file_name().to_string_lossy().contains(".torn_"));
    assert!(has_bak);

    // 2. Invalid checksum detected as Corruption.
    let tmp_crc = tempfile::tempdir().unwrap();
    KvEngine::init(tmp_crc.path()).unwrap();
    {
        let mut db = KvEngine::open(tmp_crc.path(), StorageConfig::default()).unwrap();
        db.set(b"k", b"value123", None).unwrap();
    }
    let crc_wal = tmp_crc.path().join(wal_file_name(1));
    let mut bytes = fs::read(&crc_wal).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&crc_wal, &bytes).unwrap();
    assert!(matches!(
        KvEngine::open(tmp_crc.path(), StorageConfig::default())
            .err()
            .unwrap(),
        KvError::Corruption { .. }
    ));

    // 3. Corruption in the middle of WAL is rejected even under SalvageTornTail.
    let tmp_mid = tempfile::tempdir().unwrap();
    KvEngine::init(tmp_mid.path()).unwrap();
    {
        let mut db = KvEngine::open(tmp_mid.path(), StorageConfig::default()).unwrap();
        db.set(b"first", b"111111", None).unwrap();
        db.set(b"second", b"222222", None).unwrap();
    }
    let mid_wal = tmp_mid.path().join(wal_file_name(1));
    let mut mid_bytes = fs::read(&mid_wal).unwrap();
    mid_bytes[32] ^= 0x55; // Corrupt first record key/value byte while second record follows
    fs::write(&mid_wal, &mid_bytes).unwrap();
    let salvage = StorageConfig {
        recovery_policy: RecoveryPolicy::SalvageTornTail,
        ..Default::default()
    };
    assert!(matches!(
        KvEngine::open(tmp_mid.path(), salvage).err().unwrap(),
        KvError::Corruption { .. }
    ));

    // 4. Duplicate sequence number rejected as Corruption.
    let tmp_seq = tempfile::tempdir().unwrap();
    KvEngine::init(tmp_seq.path()).unwrap();
    let seq_wal = tmp_seq.path().join(wal_file_name(1));
    let r1 = encode_record(&WalRecord {
        op: WalOp::Set,
        seq: 1,
        expires_at_ms: 0,
        key: b"a".to_vec(),
        value: b"1".to_vec(),
    })
    .unwrap();
    let r_dup = encode_record(&WalRecord {
        op: WalOp::Set,
        seq: 1,
        expires_at_ms: 0,
        key: b"b".to_vec(),
        value: b"2".to_vec(),
    })
    .unwrap();
    let mut f = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&seq_wal)
        .unwrap();
    f.write_all(&r1).unwrap();
    f.write_all(&r_dup).unwrap();
    f.sync_all().unwrap();
    assert!(matches!(
        KvEngine::open(tmp_seq.path(), StorageConfig::default())
            .err()
            .unwrap(),
        KvError::Corruption { .. }
    ));
}

#[test]
fn compaction_and_snapshots_preserve_live_state_and_reject_tampering() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();

    let snap_dir = tmp.path().join("backup_snap");
    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        for i in 0..50 {
            db.set(format!("k{i}").as_bytes(), b"old-value-payload", None)
                .unwrap();
        }
        for i in 0..40 {
            db.del(format!("k{i}").as_bytes()).unwrap();
        }
        db.set(b"exp", b"temp", Some(1)).unwrap();
        thread::sleep(Duration::from_millis(1100));

        let rep = db.compact().unwrap();
        assert_eq!(rep.live_keys, 10);
        assert!(rep.wal_bytes_after < rep.wal_bytes_before);
        assert_eq!(rep.active_generation, 2);

        // Simulate leftover crash `.tmp` file from an interrupted compaction
        fs::write(tmp.path().join("wal_00000003.log.tmp"), b"incomplete").unwrap();

        let meta = db.create_snapshot(&snap_dir).unwrap();
        assert_eq!(meta.key_count, 10);
    }

    // Reopen original DB after simulated crash `.tmp` leftover
    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        assert_eq!(db.info().live_keys, 10);
        assert_eq!(db.get(b"k45").unwrap(), b"old-value-payload");
        assert!(!tmp.path().join("wal_00000003.log.tmp").exists());
    }

    // Verify & restore snapshot into fresh directory
    let verified = verify_snapshot(&snap_dir, &StorageConfig::default()).unwrap();
    assert_eq!(verified.key_count, 10);

    let restored_dir = tmp.path().join("restored_db");
    restore_snapshot(&snap_dir, &restored_dir, &StorageConfig::default()).unwrap();

    // Refuses restoring over an already existing database
    assert!(matches!(
        restore_snapshot(&snap_dir, &restored_dir, &StorageConfig::default()).unwrap_err(),
        KvError::DatabaseAlreadyExists(_)
    ));

    let mut restored_db = KvEngine::open(&restored_dir, StorageConfig::default()).unwrap();
    assert_eq!(restored_db.get(b"k49").unwrap(), b"old-value-payload");

    // Corrupt snapshot data and confirm verification rejects it
    let mut snap_bytes = fs::read(snap_dir.join("snapshot.dat")).unwrap();
    snap_bytes[10] ^= 0xFF;
    fs::write(snap_dir.join("snapshot.dat"), &snap_bytes).unwrap();
    assert!(matches!(
        verify_snapshot(&snap_dir, &StorageConfig::default()).unwrap_err(),
        KvError::SnapshotInvalid(_)
    ));
}

#[test]
fn property_randomized_sequence_matches_reference_model_across_restarts_and_compaction() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();

    let cfg = StorageConfig {
        durability: DurabilityMode::Batch,
        ..Default::default()
    };
    let mut db = KvEngine::open(tmp.path(), cfg.clone()).unwrap();
    let mut model: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();

    // Deterministic xorshift64 PRNG for reproducible CI property testing
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for step in 0..400u64 {
        let key = format!("key_{}", next_u64() % 40).into_bytes();
        match next_u64() % 4 {
            0 | 1 => {
                let val = format!("val_{step}_{}", next_u64()).into_bytes();
                db.set(&key, &val, None).unwrap();
                model.insert(key, val);
            }
            2 => {
                let expected = model.remove(&key).is_some();
                assert_eq!(db.del(&key).unwrap(), expected);
            }
            _ => {
                let got = db.get(&key).ok();
                assert_eq!(got.as_ref(), model.get(&key));
            }
        }

        if step == 200 {
            db.compact().unwrap();
            drop(db);
            db = KvEngine::open(tmp.path(), cfg.clone()).unwrap();
        }
    }

    assert_eq!(db.info().live_keys, model.len());
    for (k, v) in &model {
        assert_eq!(&db.get(k).unwrap(), v);
    }

    // Compact after the remaining mutations and verify read_wal_records matches clean state
    db.compact().unwrap();
    drop(db);
    let mut f = fs::File::open(tmp.path().join(wal_file_name(3))).unwrap();
    let mut tmp_buf = Vec::new();
    f.read_to_end(&mut tmp_buf).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    let rec = read_wal_records(&mut f, &cfg).unwrap();
    assert_eq!(rec.entries.len(), model.len());
}

#[test]
fn crash_during_compaction_or_snapshot_and_lock_contention_and_mset_atomicity() {
    // 1. Simulated interrupted compaction leftover .tmp files are cleaned safely without losing gen 1.
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    {
        let mut db = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        db.set(b"k1", b"v1", None).unwrap();
        db.set(b"k2", b"v2", None).unwrap();
        // Locking prevents opening a second concurrent writer in the same process.
        let lock_err = KvEngine::open(tmp.path(), StorageConfig::default())
            .err()
            .unwrap();
        assert!(matches!(lock_err, KvError::DatabaseLocked(_)));
    }
    fs::write(tmp.path().join("wal_00000002.log.tmp"), b"partial-compact").unwrap();
    fs::write(tmp.path().join("manifest.json.tmp"), b"{partial").unwrap();

    {
        let mut db2 = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();
        assert_eq!(db2.get(b"k1").unwrap(), b"v1");
        assert_eq!(db2.get(b"k2").unwrap(), b"v2");
        assert!(!tmp.path().join("wal_00000002.log.tmp").exists());
        assert!(!tmp.path().join("manifest.json.tmp").exists());
    }

    // 2. MSET pre-validates max_keys before writing any WAL entry cleanly.
    let cap_dir = tempfile::tempdir().unwrap();
    KvEngine::init(cap_dir.path()).unwrap();
    let cap_cfg = StorageConfig {
        max_keys: 2,
        ..Default::default()
    };
    let mut cap_db = KvEngine::open(cap_dir.path(), cap_cfg).unwrap();
    cap_db.set(b"one", b"1", None).unwrap();
    let err = cap_db
        .mset(&[(b"two", b"2", None), (b"three", b"3", None)])
        .unwrap_err();
    assert!(matches!(err, KvError::InvalidRequest(_)));
    assert!(matches!(
        cap_db.get(b"two").unwrap_err(),
        KvError::KeyNotFound
    ));

    // 3. Repeated INCR preserves original TTL deadline rather than sliding-extending it.
    cap_db.set(b"ctr", b"10", Some(1)).unwrap();
    thread::sleep(Duration::from_millis(350));
    assert_eq!(cap_db.incr(b"ctr", 5).unwrap(), 15);
    thread::sleep(Duration::from_millis(800));
    assert!(matches!(
        cap_db.get(b"ctr").unwrap_err(),
        KvError::KeyExpired | KvError::KeyNotFound
    ));
}
