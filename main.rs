use std::time::Instant;

use minikv_core::{DurabilityMode, KvEngine, StorageConfig};

fn main() {
    println!("Mini KV Store Benchmark Suite");
    println!("=============================");

    for mode in [
        DurabilityMode::Always,
        DurabilityMode::Batch,
        DurabilityMode::None,
    ] {
        run_throughput_bench(mode, 1000, 64);
        run_throughput_bench(mode, 250, 16 * 1024);
    }
    run_recovery_and_compaction_bench(2000, 256);
}

fn run_throughput_bench(mode: DurabilityMode, count: usize, value_bytes: usize) {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    let cfg = StorageConfig {
        durability: mode,
        ..Default::default()
    };
    let mut db = KvEngine::open(tmp.path(), cfg).unwrap();

    let payload = vec![b'V'; value_bytes];
    let keys: Vec<Vec<u8>> = (0..count)
        .map(|i| format!("bench_key_{i:06}").into_bytes())
        .collect();

    // SET throughput
    let t_set = Instant::now();
    for k in &keys {
        db.set(k, &payload, None).unwrap();
    }
    db.flush().unwrap();
    let set_dur = t_set.elapsed();
    let set_ops = count as f64 / set_dur.as_secs_f64();

    // GET throughput
    let t_get = Instant::now();
    for k in &keys {
        let v = db.get(k).unwrap();
        assert_eq!(v.len(), value_bytes);
    }
    let get_dur = t_get.elapsed();
    let get_ops = count as f64 / get_dur.as_secs_f64();

    // Mixed 50% SET / 50% GET
    let t_mix = Instant::now();
    for (idx, k) in keys.iter().enumerate() {
        if idx % 2 == 0 {
            db.set(k, &payload, None).unwrap();
        } else {
            let _ = db.get(k).unwrap();
        }
    }
    db.flush().unwrap();
    let mix_dur = t_mix.elapsed();
    let mix_ops = count as f64 / mix_dur.as_secs_f64();

    println!(
        "durability={:<6} | count={:<5} | val={}B | SET: {:>9.1} ops/s ({:.2}ms) | GET: {:>9.1} ops/s ({:.2}ms) | MIXED: {:>9.1} ops/s ({:.2}ms)",
        mode.to_string(),
        count,
        value_bytes,
        set_ops,
        set_dur.as_secs_f64() * 1000.0,
        get_ops,
        get_dur.as_secs_f64() * 1000.0,
        mix_ops,
        mix_dur.as_secs_f64() * 1000.0
    );
}

fn run_recovery_and_compaction_bench(total_keys: usize, value_bytes: usize) {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    let cfg = StorageConfig {
        durability: DurabilityMode::Batch,
        ..Default::default()
    };
    let payload = vec![b'X'; value_bytes];

    {
        let mut db = KvEngine::open(tmp.path(), cfg.clone()).unwrap();
        for i in 0..total_keys {
            db.set(format!("rk_{i:06}").as_bytes(), &payload, None)
                .unwrap();
        }
        for i in 0..(total_keys / 2) {
            db.del(format!("rk_{i:06}").as_bytes()).unwrap();
        }
        db.flush().unwrap();
    }

    let t_rec = Instant::now();
    let mut db = KvEngine::open(tmp.path(), cfg).unwrap();
    let rec_ms = t_rec.elapsed().as_secs_f64() * 1000.0;

    let rep = db.compact().unwrap();
    println!(
        "recovery({} writes + {} deletes): {:.2}ms | compaction({} live keys): {}ms ({} -> {} bytes)",
        total_keys,
        total_keys / 2,
        rec_ms,
        rep.live_keys,
        rep.duration_ms,
        rep.wal_bytes_before,
        rep.wal_bytes_after
    );
}
