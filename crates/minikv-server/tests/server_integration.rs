use std::net::SocketAddr;

use minikv_core::{KvEngine, StorageConfig};
use minikv_server::{
    constant_time_eq, start_server, RequestEnvelope, ResponseEnvelope, ServerConfig,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

async fn send_ndjson(stream: &mut BufReader<TcpStream>, req: &RequestEnvelope) -> ResponseEnvelope {
    let mut line = serde_json::to_vec(req).unwrap();
    line.push(b'\n');
    stream.get_mut().write_all(&line).await.unwrap();
    stream.get_mut().flush().await.unwrap();

    let mut resp_line = String::new();
    stream.read_line(&mut resp_line).await.unwrap();
    serde_json::from_str(&resp_line).unwrap()
}

#[tokio::test]
async fn server_handles_concurrent_incr_malformed_json_oversized_frames_and_auth() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    let engine = KvEngine::open(tmp.path(), StorageConfig::default()).unwrap();

    let srv_cfg = ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        allow_remote: false,
        auth_token: Some("super-secret-token".into()),
        max_connections: 32,
        max_frame_bytes: 2048,
        idle_timeout_secs: 10,
        request_timeout_secs: 10,
    };

    let handle = start_server(engine, srv_cfg).await.unwrap();
    let addr: SocketAddr = handle.local_addr;

    // 1. Unauthenticated request is rejected with AUTH_REQUIRED
    {
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut reader = BufReader::new(stream);
        let r = send_ndjson(
            &mut reader,
            &RequestEnvelope {
                id: "1".into(),
                op: "PING".into(),
                args: serde_json::json!({}),
            },
        )
        .await;
        assert!(!r.ok);
        assert_eq!(r.error.unwrap().code, "AUTH_REQUIRED");

        // Wrong token returns AUTH_FAILED
        let r_bad = send_ndjson(
            &mut reader,
            &RequestEnvelope {
                id: "2".into(),
                op: "AUTH".into(),
                args: serde_json::json!({"token": "wrong"}),
            },
        )
        .await;
        assert!(!r_bad.ok);
        assert_eq!(r_bad.error.unwrap().code, "AUTH_FAILED");

        // Malformed JSON does not crash server
        reader
            .get_mut()
            .write_all(b"{not valid json\n")
            .await
            .unwrap();
        let mut bad_json_resp = String::new();
        reader.read_line(&mut bad_json_resp).await.unwrap();
        let parsed: ResponseEnvelope = serde_json::from_str(&bad_json_resp).unwrap();
        assert_eq!(parsed.error.unwrap().code, "INVALID_REQUEST");

        // Oversized frame returns INVALID_REQUEST without panicking
        let huge = "x".repeat(4096);
        let huge_line = format!("{huge}\n");
        reader
            .get_mut()
            .write_all(huge_line.as_bytes())
            .await
            .unwrap();
        let mut huge_resp = String::new();
        reader.read_line(&mut huge_resp).await.unwrap();
        let parsed_huge: ResponseEnvelope = serde_json::from_str(&huge_resp).unwrap();
        assert_eq!(parsed_huge.error.unwrap().code, "INVALID_REQUEST");
    }

    // 2. 10 concurrent clients authenticating and each incrementing `counter` 10 times -> exact 100!
    let mut tasks = Vec::new();
    for c in 0..10 {
        tasks.push(tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let mut reader = BufReader::new(stream);
            let auth = send_ndjson(
                &mut reader,
                &RequestEnvelope {
                    id: format!("auth-{c}"),
                    op: "AUTH".into(),
                    args: serde_json::json!({"token": "super-secret-token"}),
                },
            )
            .await;
            assert!(auth.ok);

            for step in 0..10 {
                let r = send_ndjson(
                    &mut reader,
                    &RequestEnvelope {
                        id: format!("inc-{c}-{step}"),
                        op: "INCR".into(),
                        args: serde_json::json!({"key": "counter"}),
                    },
                )
                .await;
                assert!(r.ok);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // Verify final counter == 100
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut reader = BufReader::new(stream);
    assert!(
        send_ndjson(
            &mut reader,
            &RequestEnvelope {
                id: "a".into(),
                op: "AUTH".into(),
                args: serde_json::json!({"token": "super-secret-token"}),
            },
        )
        .await
        .ok
    );
    let get_resp = send_ndjson(
        &mut reader,
        &RequestEnvelope {
            id: "g".into(),
            op: "GET".into(),
            args: serde_json::json!({"key": "counter"}),
        },
    )
    .await;
    assert_eq!(get_resp.result.unwrap()["value"], "100");

    handle.shutdown().await.unwrap();

    // Verify remote bind rules, constant-time auth check, FLUSH, invalid INCR delta, and QUIT
    let bad_remote = ServerConfig {
        bind_addr: "0.0.0.0:6380".parse().unwrap(),
        allow_remote: false,
        auth_token: None,
        ..Default::default()
    };
    assert!(bad_remote.validate().is_err());
    let bad_remote_no_auth = ServerConfig {
        bind_addr: "0.0.0.0:6380".parse().unwrap(),
        allow_remote: true,
        auth_token: Some("   ".into()),
        ..Default::default()
    };
    assert!(bad_remote_no_auth.validate().is_err());
    assert!(constant_time_eq(b"secret", b"secret"));
    assert!(!constant_time_eq(b"secret", b"secrex"));
    assert!(!constant_time_eq(b"short", b"longer"));
}

#[tokio::test]
async fn server_supports_flush_quit_and_rejects_bad_incr_delta() {
    let tmp = tempfile::tempdir().unwrap();
    KvEngine::init(tmp.path()).unwrap();
    let cfg = StorageConfig {
        durability: minikv_core::DurabilityMode::Batch,
        ..Default::default()
    };
    let engine = KvEngine::open(tmp.path(), cfg).unwrap();

    let srv_cfg = ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_connections: 4,
        ..Default::default()
    };
    let handle = start_server(engine, srv_cfg).await.unwrap();
    let addr = handle.local_addr;

    let stream = TcpStream::connect(addr).await.unwrap();
    let mut reader = BufReader::new(stream);

    // Invalid delta type must fail with INVALID_REQUEST instead of silently applying +1
    let bad_delta = send_ndjson(
        &mut reader,
        &RequestEnvelope {
            id: "bad-d".into(),
            op: "INCR".into(),
            args: serde_json::json!({"key": "k", "delta": "not-an-int"}),
        },
    )
    .await;
    assert!(!bad_delta.ok);
    assert_eq!(bad_delta.error.unwrap().code, "INVALID_REQUEST");

    let flush_resp = send_ndjson(
        &mut reader,
        &RequestEnvelope {
            id: "f1".into(),
            op: "FLUSH".into(),
            args: serde_json::json!({}),
        },
    )
    .await;
    assert!(flush_resp.ok);
    assert_eq!(flush_resp.result.unwrap()["flushed"], true);

    let quit_resp = send_ndjson(
        &mut reader,
        &RequestEnvelope {
            id: "q1".into(),
            op: "QUIT".into(),
            args: serde_json::json!({}),
        },
    )
    .await;
    assert!(quit_resp.ok);
    assert_eq!(quit_resp.result.unwrap()["bye"], true);

    // Server closes socket cleanly after QUIT
    let mut after_quit = String::new();
    let n = reader.read_line(&mut after_quit).await.unwrap();
    assert_eq!(n, 0);

    handle.shutdown().await.unwrap();
}
