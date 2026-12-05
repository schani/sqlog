//! Wave 17 Suite 26: Real TLS 1.3 S3Client over NetEm TCP slicing (NewSessionTicket, idle
//! KeyUpdate, close_notify, kill_all recovery, key leading-slash normalization & bucket
//! validation), concurrent SQL snapshots + VACUUM shrink/regrow + late-joining producer
//! takeover, oversized single-txn batch isolation under NetEm, sql::bench diverged-aware
//! multi-producer SQL & JS runs, multi-prefix S3Log S3Client/Objects interop with passive
//! `Replica::drive` + `wait_outcome`, and deterministic simulator sweep (seeds 400..406).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2};
use futures::TryStreamExt;
use serde_json::json;
use sqlog::s2::S2Log;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Config as S3LogConfig, Objects, Outcome, PutError, Replica, S3Log, StateMachine, Store, Submit};
use sqlog::sim::log::Bug;
use sqlog::sim::run as sim_run;
use sqlog::sql::bench::{SqlBenchConfig, run as run_sql_bench};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

// Test ECDSA P-256 CA + leaf cert (SAN=DNS:localhost,IP:127.0.0.1, valid until 2126) + PKCS#8 key.
const TEST_CA_DER: &[u8] = &[
    0x30, 0x82, 0x01, 0x77, 0x30, 0x82, 0x01, 0x1c, 0xa0, 0x03, 0x02, 0x01, 0x02, 0x02, 0x14, 0x75,
    0x22, 0x41, 0x45, 0xaf, 0x24, 0x22, 0x20, 0x7d, 0x34, 0x6e, 0x9d, 0x9f, 0xad, 0xc1, 0x87, 0x8b,
    0xa5, 0xe6, 0x40, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02, 0x30,
    0x18, 0x31, 0x16, 0x30, 0x14, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x0d, 0x73, 0x71, 0x6c, 0x6f,
    0x67, 0x2d, 0x74, 0x65, 0x73, 0x74, 0x2d, 0x63, 0x61, 0x30, 0x20, 0x17, 0x0d, 0x32, 0x36, 0x31,
    0x32, 0x30, 0x35, 0x32, 0x32, 0x32, 0x34, 0x32, 0x35, 0x5a, 0x18, 0x0f, 0x32, 0x31, 0x32, 0x36,
    0x31, 0x31, 0x31, 0x31, 0x32, 0x32, 0x32, 0x34, 0x32, 0x35, 0x5a, 0x30, 0x18, 0x31, 0x16, 0x30,
    0x14, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x0d, 0x73, 0x71, 0x6c, 0x6f, 0x67, 0x2d, 0x74, 0x65,
    0x73, 0x74, 0x2d, 0x63, 0x61, 0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d,
    0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04,
    0x19, 0x86, 0xaa, 0xdf, 0x8e, 0x11, 0x86, 0x24, 0x6a, 0x1d, 0xab, 0xcf, 0x76, 0x49, 0x10, 0x49,
    0x20, 0x82, 0x2e, 0xf2, 0x38, 0x91, 0x3b, 0x76, 0xca, 0xa4, 0x1a, 0xc6, 0xe9, 0x18, 0xf5, 0x2a,
    0x21, 0x70, 0x01, 0x84, 0xf2, 0xa4, 0xa6, 0xfa, 0x32, 0x34, 0x05, 0x77, 0xfc, 0x62, 0x7f, 0xc9,
    0x39, 0x67, 0x0f, 0x37, 0xa8, 0x93, 0x37, 0x34, 0xdd, 0x96, 0x8d, 0x55, 0x21, 0x75, 0x43, 0x31,
    0xa3, 0x42, 0x30, 0x40, 0x30, 0x1d, 0x06, 0x03, 0x55, 0x1d, 0x0e, 0x04, 0x16, 0x04, 0x14, 0xe8,
    0xb8, 0x64, 0xfa, 0xb4, 0xeb, 0x76, 0xc0, 0x1e, 0xaa, 0x75, 0x2e, 0x29, 0x6d, 0x3a, 0x6b, 0x21,
    0x22, 0xf8, 0xba, 0x30, 0x0f, 0x06, 0x03, 0x55, 0x1d, 0x13, 0x01, 0x01, 0xff, 0x04, 0x05, 0x30,
    0x03, 0x01, 0x01, 0xff, 0x30, 0x0e, 0x06, 0x03, 0x55, 0x1d, 0x0f, 0x01, 0x01, 0xff, 0x04, 0x04,
    0x03, 0x02, 0x01, 0x06, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02,
    0x03, 0x49, 0x00, 0x30, 0x46, 0x02, 0x21, 0x00, 0x9d, 0xad, 0x82, 0x5a, 0xbb, 0xc4, 0x66, 0x60,
    0x9f, 0x0f, 0xa5, 0x0c, 0x24, 0xda, 0xd6, 0x39, 0x51, 0x15, 0x31, 0x39, 0x78, 0xa5, 0xd9, 0xe2,
    0xbe, 0xff, 0xa1, 0xc2, 0x24, 0x20, 0xec, 0xeb, 0x02, 0x21, 0x00, 0x9e, 0xe0, 0xe1, 0x51, 0xe9,
    0x34, 0x3f, 0xab, 0x24, 0x4f, 0x40, 0x3e, 0x41, 0x71, 0xb3, 0x1b, 0x08, 0x2c, 0x4d, 0x98, 0xd6,
    0x0d, 0x35, 0x1d, 0x35, 0x9a, 0xf8, 0xd7, 0x6c, 0x10, 0xe1, 0x1f,
];
const TEST_CERT_DER: &[u8] = &[
    0x30, 0x82, 0x01, 0x82, 0x30, 0x82, 0x01, 0x27, 0xa0, 0x03, 0x02, 0x01, 0x02, 0x02, 0x14, 0x2b,
    0xc7, 0x02, 0x98, 0xa2, 0x66, 0xba, 0xa5, 0xcc, 0x6b, 0x21, 0x82, 0x5c, 0x0b, 0x54, 0xbc, 0xa6,
    0x63, 0x94, 0x69, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02, 0x30,
    0x18, 0x31, 0x16, 0x30, 0x14, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x0d, 0x73, 0x71, 0x6c, 0x6f,
    0x67, 0x2d, 0x74, 0x65, 0x73, 0x74, 0x2d, 0x63, 0x61, 0x30, 0x20, 0x17, 0x0d, 0x32, 0x36, 0x31,
    0x32, 0x30, 0x35, 0x32, 0x32, 0x32, 0x34, 0x32, 0x35, 0x5a, 0x18, 0x0f, 0x32, 0x31, 0x32, 0x36,
    0x31, 0x31, 0x31, 0x31, 0x32, 0x32, 0x32, 0x34, 0x32, 0x35, 0x5a, 0x30, 0x14, 0x31, 0x12, 0x30,
    0x10, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x09, 0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73,
    0x74, 0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08,
    0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04, 0x62, 0x4d, 0x17, 0x36,
    0x74, 0x7a, 0x2d, 0xdf, 0xba, 0x05, 0xbc, 0x8e, 0x8c, 0x5f, 0x96, 0x50, 0x3b, 0xf4, 0x8f, 0x3d,
    0x0b, 0x3f, 0x92, 0xeb, 0x14, 0xca, 0x46, 0xf7, 0x45, 0xfd, 0x20, 0x9d, 0xff, 0x58, 0x06, 0x2c,
    0xc0, 0x56, 0xb0, 0xee, 0x12, 0x4f, 0x28, 0x72, 0x77, 0xd2, 0x06, 0x89, 0xf6, 0x03, 0x15, 0x09,
    0x80, 0xb3, 0x4c, 0xff, 0xd1, 0xb9, 0x95, 0x8a, 0x13, 0x5c, 0x46, 0x4c, 0xa3, 0x51, 0x30, 0x4f,
    0x30, 0x0c, 0x06, 0x03, 0x55, 0x1d, 0x13, 0x01, 0x01, 0xff, 0x04, 0x02, 0x30, 0x00, 0x30, 0x0e,
    0x06, 0x03, 0x55, 0x1d, 0x0f, 0x01, 0x01, 0xff, 0x04, 0x04, 0x03, 0x02, 0x07, 0x80, 0x30, 0x13,
    0x06, 0x03, 0x55, 0x1d, 0x25, 0x04, 0x0c, 0x30, 0x0a, 0x06, 0x08, 0x2b, 0x06, 0x01, 0x05, 0x05,
    0x07, 0x03, 0x01, 0x30, 0x1a, 0x06, 0x03, 0x55, 0x1d, 0x11, 0x04, 0x13, 0x30, 0x11, 0x82, 0x09,
    0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73, 0x74, 0x87, 0x04, 0x7f, 0x00, 0x00, 0x01, 0x30,
    0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02, 0x03, 0x49, 0x00, 0x30, 0x46,
    0x02, 0x21, 0x00, 0xbb, 0x0d, 0x0f, 0x12, 0xcb, 0x17, 0x97, 0x3e, 0x6a, 0x47, 0x54, 0x7e, 0x3b,
    0x09, 0x47, 0xf0, 0xee, 0x60, 0xcc, 0x5c, 0x4f, 0x89, 0x35, 0x57, 0xb0, 0x99, 0xca, 0x33, 0x4b,
    0x21, 0xb6, 0xf4, 0x02, 0x21, 0x00, 0xdd, 0x14, 0x35, 0xbc, 0x96, 0x3b, 0x63, 0xc5, 0x87, 0x7c,
    0x80, 0xbb, 0x17, 0x75, 0x45, 0xdd, 0x05, 0xdf, 0xed, 0x13, 0x4a, 0xd5, 0x6d, 0x95, 0xf3, 0x5c,
    0x0f, 0xbd, 0x94, 0xcf, 0x2b, 0x9b,
];
const TEST_KEY_DER: &[u8] = &[
    0x30, 0x81, 0x87, 0x02, 0x01, 0x00, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02,
    0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x04, 0x6d, 0x30, 0x6b, 0x02,
    0x01, 0x01, 0x04, 0x20, 0xea, 0xc4, 0x0c, 0xfe, 0xad, 0x81, 0xc2, 0x49, 0xe3, 0x3f, 0x70, 0xab,
    0xd0, 0xf1, 0x26, 0x05, 0x22, 0x49, 0x4d, 0xae, 0xee, 0xea, 0xfb, 0x7e, 0xd9, 0x3b, 0xf3, 0x10,
    0x19, 0x5f, 0x2b, 0x53, 0xa1, 0x44, 0x03, 0x42, 0x00, 0x04, 0x62, 0x4d, 0x17, 0x36, 0x74, 0x7a,
    0x2d, 0xdf, 0xba, 0x05, 0xbc, 0x8e, 0x8c, 0x5f, 0x96, 0x50, 0x3b, 0xf4, 0x8f, 0x3d, 0x0b, 0x3f,
    0x92, 0xeb, 0x14, 0xca, 0x46, 0xf7, 0x45, 0xfd, 0x20, 0x9d, 0xff, 0x58, 0x06, 0x2c, 0xc0, 0x56,
    0xb0, 0xee, 0x12, 0x4f, 0x28, 0x72, 0x77, 0xd2, 0x06, 0x89, 0xf6, 0x03, 0x15, 0x09, 0x80, 0xb3,
    0x4c, 0xff, 0xd1, 0xb9, 0x95, 0x8a, 0x13, 0x5c, 0x46, 0x4c,
];

fn test_roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(TEST_CA_DER.to_vec())).unwrap();
    roots
}

fn sql_txn(stmts: &[(&str, serde_json::Value)]) -> SqlTxn {
    SqlTxn {
        stmts: stmts
            .iter()
            .map(|(sql, params)| Stmt {
                sql: (*sql).to_string(),
                params: params.as_array().cloned().unwrap_or_default(),
            })
            .collect(),
        ..Default::default()
    }
}

async fn make_s2_logs(base: &str, prefix: &str) -> Logs {
    let v1 = format!("{base}/v1");
    Logs {
        cmd: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-cmd"), "tok", false).await.unwrap()),
        fx: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-fx"), "tok", false).await.unwrap()),
        snap: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-snap"), "tok", false).await.unwrap()),
    }
}

#[derive(Clone, Default)]
struct AccumulatorMachine {
    sum: i64,
    ops: Vec<String>,
}

impl StateMachine for AccumulatorMachine {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = std::str::from_utf8(body).unwrap_or("");
        let delta: i64 = s.parse().unwrap_or(0);
        self.sum += delta;
        self.ops.push(s.to_string());
        format!("{}:{}", self.ops.len(), self.sum).into_bytes()
    }
}

// ============================================================================
// 1. TLS 1.3 S3Client over NetEm TCP slicing + KeyUpdate + key norm + S3Log
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3client_tls13_over_netem_slicing_key_norm_and_bucket_validation() {
    // Bucket and endpoint validation.
    assert!(S3Client::new("http://127.0.0.1:9000", "", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("http://127.0.0.1:9000", "a/b", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("http://127.0.0.1:9000", "/sqlog", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("http://127.0.0.1:9000/path", "sqlog", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("ftp://127.0.0.1:9000", "sqlog", "ak", "sk", "us-east-1").is_err());

    // Start s3mem backend.
    let s3_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let s3_task = tokio::spawn(sqlog::s3mem::serve(s3_listener));

    // Start TLS 1.3 acceptor fronting s3mem with post-handshake NewSessionTicket + KeyUpdate trigger.
    let mut server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(TEST_CERT_DER.to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(TEST_KEY_DER.to_vec())),
        )
        .unwrap();
    server_cfg.send_tls13_tickets = 2;
    let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

    let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let (ku_tx, _) = tokio::sync::broadcast::channel::<()>(4);
    let (close_tx, _) = tokio::sync::broadcast::channel::<()>(4);
    let accepts_bg = accepts.clone();
    let ku_bg = ku_tx.clone();
    let close_bg = close_tx.clone();
    let tls_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = tls_listener.accept().await {
            accepts_bg.fetch_add(1, Ordering::SeqCst);
            let acceptor = acceptor.clone();
            let mut ku_rx = ku_bg.subscribe();
            let mut close_rx = close_bg.subscribe();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else { return };
                let Ok(mut back) = TcpStream::connect(s3_addr).await else { return };
                loop {
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut tls, &mut back) => break,
                        Ok(()) = ku_rx.recv() => {
                            let _ = tls.get_mut().1.refresh_traffic_keys();
                            let _ = tls.flush().await;
                        }
                        Ok(()) = close_rx.recv() => {
                            let _ = tls.shutdown().await;
                            break;
                        }
                    }
                }
            });
        }
    });

    // Put NetEmProxy with aggressive TCP slicing (37B/41B chunks) + asymmetric latency in front of TLS.
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 3,
        c2s_slice: 37,
        s2c_slice: 41,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(tls_addr, ctrl.clone()).await;

    let tls_client = Arc::new(
        S3Client::new_with_roots(
            &format!("https://localhost:{}", proxy.addr.port()),
            "sqlog",
            "ak",
            "sk",
            "us-east-1",
            Some(test_roots()),
        )
        .unwrap(),
    );

    // Leading-slash normalization must match object_store::Objects semantics.
    let plain_objects = Objects(
        sqlog::s3log::s3_object_store(&format!("http://{s3_addr}"), "sqlog", "ak", "sk", "us-east-1").unwrap(),
    );
    let etag = tls_client.create("/norm/k1", Bytes::from_static(b"hello")).await.unwrap();
    // Send a TLS 1.3 KeyUpdate while idle over sliced TCP!
    let _ = ku_tx.send(());
    tokio::time::sleep(Duration::from_millis(40)).await;

    let (b1, e1) = tls_client.get("norm/k1").await.unwrap().unwrap();
    let (b2, e2) = tls_client.get("///norm/k1").await.unwrap().unwrap();
    let (b3, e3) = plain_objects.get("norm/k1").await.unwrap().unwrap();
    assert_eq!((b1, &e1), (Bytes::from_static(b"hello"), &etag));
    assert_eq!((b2, &e2), (Bytes::from_static(b"hello"), &etag));
    assert_eq!((b3, &e3), (Bytes::from_static(b"hello"), &etag));
    // Updating via unslashed key with matching etag succeeds; duplicate create with leading slash fails.
    let etag2 = tls_client.update("norm/k1", &etag, Bytes::from_static(b"world")).await.unwrap();
    assert!(matches!(tls_client.create("/norm/k1", Bytes::from_static(b"dup")).await, Err(PutError::Condition)));
    assert_eq!(plain_objects.get("/norm/k1").await.unwrap().unwrap(), (Bytes::from_static(b"world"), etag2.clone()));
    let listed: Vec<_> = tls_client.list("/norm/", "").try_collect().await.unwrap();
    assert_eq!(listed, vec!["norm/k1".to_string()]);
    assert_eq!(accepts.load(Ordering::SeqCst), 1, "single TLS 1.3 connection must be reused across sliced KeyUpdate + requests");

    // Trigger server-side TLS close_notify while the connection is idle in the pool.
    let _ = close_tx.send(());
    tokio::time::sleep(Duration::from_millis(40)).await;
    let (b_close, e_close) = tls_client.get("norm/k1").await.unwrap().unwrap();
    assert_eq!((b_close, e_close), (Bytes::from_static(b"world"), etag2.clone()));
    assert_eq!(accepts.load(Ordering::SeqCst), 2, "closed TLS connection must be evicted and replaced on close_notify");

    // Abruptly sever the pooled TLS connection via NetEm kill_all() and verify clean recovery.
    ctrl.kill_all();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (b_after, e_after) = tls_client.get("norm/k1").await.unwrap().unwrap();
    assert_eq!((b_after, e_after), (Bytes::from_static(b"world"), etag2));
    assert_eq!(accepts.load(Ordering::SeqCst), 3, "must re-dial exactly once after kill_all");

    // Relax slicing slightly and run a full 2-producer + 1-reader S3Log cluster over TLS 1.3 + NetEm!
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 1,
        s2c_delay_ms: 1,
        c2s_slice: 256,
        s2c_slice: 256,
        ..Default::default()
    });
    let cfg = S3LogConfig {
        lag: Duration::from_millis(120),
        poll: Duration::from_millis(20),
        max_batch: 16,
    };
    let mk_log = || S3Log::new(tls_client.clone(), "tls-s3log", cfg.clone());
    let (p1, h_p1) = Replica::start(mk_log(), AccumulatorMachine::default(), true);
    let (p2, h_p2) = Replica::start(mk_log(), AccumulatorMachine::default(), true);
    let (r1, h_r1) = Replica::start(mk_log(), AccumulatorMachine::default(), false);

    let mut handles = Vec::new();
    for i in 1..=20i64 {
        let log = mk_log();
        let reader = r1.clone();
        handles.push(tokio::spawn(async move {
            let name = match log.submit(i.to_string().into_bytes(), Duration::ZERO).await {
                Submit::Acked(n) | Submit::Unknown(n) => n,
            };
            let outcome = reader.wait_outcome(&name).await.unwrap();
            match outcome {
                Outcome::Ran(res) => (i, String::from_utf8(res).unwrap()),
                Outcome::Dead => panic!("submitted command {i} unexpectedly Dead"),
            }
        }));
    }
    let mut results = Vec::new();
    for h in handles {
        results.push(h.await.unwrap());
    }
    assert_eq!(results.len(), 20);

    // Wait for all replicas to converge on 20 commands.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let s1 = p1.state();
        let s2 = p2.state();
        let sr = r1.state();
        if s1.ops.len() == 20 && s2.ops.len() == 20 && sr.ops.len() == 20 {
            assert_eq!(s1.sum, 210);
            assert_eq!(s2.sum, 210);
            assert_eq!(sr.sum, 210);
            assert_eq!(s1.ops, s2.ops);
            assert_eq!(s1.ops, sr.ops);
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "TLS S3Log replicas did not converge");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    h_p1.abort();
    h_p2.abort();
    h_r1.abort();
    tls_task.abort();
    s3_task.abort();
}

// ============================================================================
// 2. Concurrent SQL snapshots + VACUUM shrink/regrow + late producer takeover
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_concurrent_snapshots_vacuum_shrink_regrow_and_late_producer_takeover_over_netem() {
    let (s2_addr, _s2_state, _s2_task) = start_mock_s2().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        c2s_slice: 512,
        s2c_slice: 512,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s2_addr, ctrl.clone()).await;
    let base = format!("http://{}", proxy.addr);

    let prod_cfg = SqlConfig {
        producer: true,
        snapshot_every: 4,
        max_batch_bytes: 512 * 1024,
        ..Default::default()
    };
    let read_cfg = SqlConfig {
        producer: false,
        snapshot_every: 0,
        ..Default::default()
    };

    let p1 = SqlNode::start(make_s2_logs(&base, "vac").await, prod_cfg.clone());
    let p2 = SqlNode::start(make_s2_logs(&base, "vac").await, prod_cfg.clone());
    let r1 = SqlNode::start(make_s2_logs(&base, "vac").await, read_cfg);

    // Create schema and insert multi-page blobs to inflate the DB to many pages.
    let res = p1
        .execute(sql_txn(&[(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB NOT NULL, tag TEXT NOT NULL)",
            json!([]),
        )]))
        .await
        .unwrap();
    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));

    for i in 0..16i64 {
        let node = if i % 2 == 0 { &p1 } else { &p2 };
        let r = node
            .execute(sql_txn(&[(
                "INSERT INTO docs VALUES (?1, zeroblob(16384), ?2)",
                json!([i, format!("gen1-{i}")]),
            )]))
            .await
            .unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
    }

    // Delete most rows and verify VACUUM cleanly aborts (SQLite forbids VACUUM inside a transaction)
    // without poisoning subsequent transactions on either producer.
    let r_del = p1
        .execute(sql_txn(&[("DELETE FROM docs WHERE id >= 3", json!([]))]))
        .await
        .unwrap();
    assert!(matches!(r_del.outcome, TxnOutcome::Committed { .. }));

    let r_vac = p2
        .execute(sql_txn(&[("VACUUM", json!([]))]))
        .await
        .unwrap();
    assert!(matches!(r_vac.outcome, TxnOutcome::Aborted { .. }), "expected VACUUM to abort inside txn, got: {:?}", r_vac.outcome);

    // Regrow with deterministic JS + SQL transactions to cross multiple snapshot intervals.
    for i in 100..112i64 {
        let node = if i % 2 == 0 { &p1 } else { &p2 };
        let r = node
            .execute(SqlTxn {
                js: Some(
                    r#"
                    const [id, tag] = args;
                    db.exec("INSERT INTO docs VALUES (?1, CAST(replace(hex(zeroblob(4096)), '00', printf('%02x', (?1 % 250) + 1)) AS BLOB), ?2)", [id, tag]);
                    const [{ c }] = db.query("SELECT count(*) AS c FROM docs");
                    return c;
                    "#
                    .to_string(),
                ),
                args: json!([i, format!("gen2-{i}")]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
    }

    // Wait for snapshots to settle and both producers + reader to converge.
    let wait_settled = |nodes: &[Arc<SqlNode>]| {
        let nodes = nodes.to_vec();
        async move {
            loop {
                while nodes.iter().any(|n| n.is_snapshotting()) {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
                let hi = nodes.iter().map(|n| n.progress().fx_next).max().unwrap_or(0);
                for n in &nodes {
                    n.wait_fx(hi).await;
                }
                if nodes.iter().all(|n| !n.is_snapshotting() && n.progress().fx_next == hi) {
                    return hi;
                }
            }
        }
    };

    let hi1 = wait_settled(&[p1.clone(), p2.clone(), r1.clone()]).await;
    let snaps_total = p1.stats.snapshots.load(Ordering::Relaxed) + p2.stats.snapshots.load(Ordering::Relaxed);
    assert!(snaps_total >= 1, "expected at least one snapshot, got {snaps_total}");
    assert_eq!(p1.digest(), p2.digest());
    assert_eq!(p1.digest(), r1.digest());
    assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);

    // Stop BOTH original producers; launch a late-joining PRODUCER from scratch!
    p1.stop();
    p2.stop();
    tokio::time::sleep(Duration::from_millis(40)).await;

    let p3 = SqlNode::start(make_s2_logs(&base, "vac").await, prod_cfg);
    p3.wait_fx(hi1).await;
    assert!(
        p3.stats.restores.load(Ordering::Relaxed) >= 1,
        "late-joining producer must restore from snapshot"
    );
    assert_eq!(p3.digest(), r1.digest(), "late-joining producer digest must match reader immediately after restore");

    // Late-joining producer must now take over and execute new writes cleanly.
    for i in 200..210i64 {
        let r = p3
            .execute(sql_txn(&[(
                "INSERT INTO docs VALUES (?1, zeroblob(4096), ?2)",
                json!([i, format!("takeover-{i}")]),
            )]))
            .await
            .unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "takeover txn {i} failed: {:?}", r.outcome);
    }

    let hi2 = wait_settled(&[p3.clone(), r1.clone()]).await;
    assert!(hi2 > hi1);
    assert_eq!(p3.digest(), r1.digest());
    assert_eq!(p3.stats.diverged.load(Ordering::Relaxed), 0);

    let check = r1.query("PRAGMA integrity_check", &[], 0).await.unwrap();
    assert_eq!(check.rows[0][0].as_str(), Some("ok"));
    let cnt = r1.query("SELECT count(*) FROM docs", &[], 0).await.unwrap();
    // 3 kept from gen1 (0,1,2) + 12 from gen2 (100..112) + 10 from takeover (200..210) = 25.
    assert_eq!(cnt.rows[0][0].as_i64(), Some(25));

    p3.stop();
    r1.stop();
}

// ============================================================================
// 3. Oversized single-txn mixed-batch isolation under NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_oversized_single_txn_mixed_batch_isolation_over_netem() {
    let (s2_addr, _s2_state, _s2_task) = start_mock_s2().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s2_addr, ctrl).await;
    let base = format!("http://{}", proxy.addr);

    let prod_cfg = SqlConfig {
        producer: true,
        effect_target_bytes: 32 * 1024,
        snapshot_every: 0,
        ..Default::default()
    };
    let p1 = SqlNode::start(make_s2_logs(&base, "big").await, prod_cfg.clone());
    let p2 = SqlNode::start(make_s2_logs(&base, "big").await, prod_cfg);
    let r1 = SqlNode::start(
        make_s2_logs(&base, "big").await,
        SqlConfig {
            producer: false,
            snapshot_every: 0,
            ..Default::default()
        },
    );

    let setup = p1
        .execute(sql_txn(&[
            ("CREATE TABLE ok_items(id INTEGER PRIMARY KEY, val INTEGER NOT NULL CHECK (val > 0))", json!([])),
            ("CREATE TABLE blobs(id INTEGER PRIMARY KEY, data BLOB)", json!([])),
            ("CREATE TABLE guarded(x INTEGER)", json!([])),
            (
                "CREATE TRIGGER trg_rb BEFORE INSERT ON guarded BEGIN SELECT RAISE(ROLLBACK, 'nope'); END",
                json!([]),
            ),
        ]))
        .await
        .unwrap();
    assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }));

    // Launch a concurrent wave mixing normal, constraint-abort, trigger-rollback, and oversized
    // single-txn (>1MB incompressible randomblob -> Ran::TooBig) txns in the same command batches.
    let mut tasks = Vec::new();
    for i in 1..=20i64 {
        let node = if i % 2 == 0 { p1.clone() } else { p2.clone() };
        tasks.push(tokio::spawn(async move {
            match i % 4 {
                0 => {
                    let res = node
                        .execute(sql_txn(&[("INSERT INTO ok_items VALUES (?1, ?2)", json!([i, i * 10]))]))
                        .await
                        .unwrap();
                    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "normal txn {i} failed: {:?}", res.outcome);
                }
                1 => {
                    // Multi-statement oversized txn: stmt 1 mutates ok_items, stmt 2 writes 1.2MB
                    // incompressible randomblob exceeding MAX_EFFECT_BYTES (1_000_000). Must abort
                    // cleanly and roll back stmt 1 without blocking neighbors in the same batch!
                    let res = node
                        .execute(sql_txn(&[
                            ("INSERT INTO ok_items VALUES (?1, 999999)", json!([1000 + i])),
                            ("INSERT INTO blobs VALUES (?1, randomblob(1200000))", json!([i])),
                        ]))
                        .await
                        .unwrap();
                    match res.outcome {
                        TxnOutcome::Aborted { error } => {
                            assert!(
                                error.contains("effect limit"),
                                "expected oversized abort error for txn {i}, got: {error}"
                            );
                        }
                        other => panic!("expected oversized txn {i} to abort, got {other:?}"),
                    }
                }
                2 => {
                    let res = node
                        .execute(sql_txn(&[("INSERT INTO ok_items VALUES (?1, -5)", json!([2000 + i]))]))
                        .await
                        .unwrap();
                    assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }));
                }
                _ => {
                    let res = node
                        .execute(sql_txn(&[
                            ("INSERT INTO ok_items VALUES (?1, 777)", json!([3000 + i])),
                            ("INSERT INTO guarded VALUES (1)", json!([])),
                        ]))
                        .await
                        .unwrap();
                    assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }));
                }
            }
        }));
    }

    for t in tasks {
        t.await.unwrap();
    }

    let hi = [p1.progress().fx_next, p2.progress().fx_next, r1.progress().fx_next]
        .into_iter()
        .max()
        .unwrap();
    p1.wait_fx(hi).await;
    p2.wait_fx(hi).await;
    r1.wait_fx(hi).await;

    assert_eq!(p1.digest(), p2.digest());
    assert_eq!(p1.digest(), r1.digest());
    assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);

    let check = r1.query("PRAGMA integrity_check", &[], 0).await.unwrap();
    assert_eq!(check.rows[0][0].as_str(), Some("ok"));
    // Exactly the 5 normal txns (i = 4, 8, 12, 16, 20) must have committed; zero leaked rows from aborted txns.
    let rows = r1.query("SELECT id FROM ok_items ORDER BY id", &[], 0).await.unwrap();
    let ids: Vec<i64> = rows.rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![4, 8, 12, 16, 20]);
    let blob_cnt = r1.query("SELECT count(*) FROM blobs", &[], 0).await.unwrap();
    assert_eq!(blob_cnt.rows[0][0].as_i64(), Some(0));

    p1.stop();
    p2.stop();
    r1.stop();
}

// ============================================================================
// 4. sql::bench::run multi-producer SQL & JS with snapshots under NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_bench_runner_multi_producer_js_and_sql_with_snapshots_over_netem() {
    let (s2_addr, _s2_state, _s2_task) = start_mock_s2().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 1,
        s2c_delay_ms: 1,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s2_addr, ctrl).await;
    let base = format!("http://{}", proxy.addr);

    for (tag, js, writers) in [("sql-mode", false, 1usize), ("js-mode", true, 0usize)] {
        let base_ref = base.clone();
        let prefix = format!("bench-{tag}");
        let ok = run_sql_bench(
            || {
                let base_ref = base_ref.clone();
                let prefix = prefix.clone();
                async move { Ok(make_s2_logs(&base_ref, &prefix).await) }
            },
            SqlBenchConfig {
                writers,
                producers: 2,
                readers: 1,
                clients: 4,
                accounts: 16,
                duration: Duration::from_secs(2),
                js,
                node: SqlConfig {
                    snapshot_every: 5,
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
        assert!(ok, "sql::bench::run failed for {tag}");
    }
}

// ============================================================================
// 5. Multi-prefix S3Log S3Client/Objects interop + passive Replica::drive + wait_outcome
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_multi_prefix_isolation_and_drive_wait_outcome_under_netem_slicing() {
    let s3_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let s3_task = tokio::spawn(sqlog::s3mem::serve(s3_listener));

    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile {
        c2s_delay_ms: 1,
        s2c_delay_ms: 1,
        c2s_slice: 128,
        s2c_slice: 128,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s3_addr, ctrl).await;
    let endpoint = format!("http://{}", proxy.addr);

    let lean: Arc<dyn Store> = Arc::new(S3Client::new(&endpoint, "multi", "ak", "sk", "us-east-1").unwrap());
    let objs: Arc<dyn Store> = Arc::new(Objects(
        sqlog::s3log::s3_object_store(&endpoint, "multi", "ak", "sk", "us-east-1").unwrap(),
    ));

    let cfg = S3LogConfig {
        lag: Duration::from_millis(80),
        poll: Duration::from_millis(15),
        max_batch: 8,
    };

    // Tenant A: NO background producer — driven purely by passive `Replica::drive` (via Objects)
    // while a reader (via S3Client) observes via `wait_outcome`!
    let a_driver = Replica::passive(S3Log::new(objs.clone(), "tenant-a", cfg.clone()), AccumulatorMachine::default());
    let (a_read, h_a_read) = Replica::start(S3Log::new(lean.clone(), "tenant-a", cfg.clone()), AccumulatorMachine::default(), false);
    // Tenant B: background producer via Objects, reader via S3Client.
    let (b_prod, h_b_prod) = Replica::start(S3Log::new(objs.clone(), "tenant-b", cfg.clone()), AccumulatorMachine::default(), true);
    let (b_read, h_b_read) = Replica::start(S3Log::new(lean.clone(), "tenant-b", cfg.clone()), AccumulatorMachine::default(), false);

    // Submit 10 commands to tenant-a (+10 each) and 15 to tenant-b (-3 each), mixing S3Client & Objects.
    let mut a_cmds = Vec::new();
    let mut b_cmds = Vec::new();
    for i in 0..10 {
        let store_a = if i % 2 == 0 { lean.clone() } else { objs.clone() };
        let name = match S3Log::new(store_a, "tenant-a", cfg.clone()).submit(b"10".to_vec(), Duration::ZERO).await {
            Submit::Acked(n) | Submit::Unknown(n) => n,
        };
        a_cmds.push(name);
    }
    for i in 0..15 {
        let store_b = if i % 2 == 0 { objs.clone() } else { lean.clone() };
        let name = match S3Log::new(store_b, "tenant-b", cfg.clone()).submit(b"-3".to_vec(), Duration::ZERO).await {
            Submit::Acked(n) | Submit::Unknown(n) => n,
        };
        b_cmds.push(name);
    }

    // Drive tenant-a with passive `Replica::drive` (must detect no producer and step in to produce!).
    for cmd in &a_cmds {
        let out = a_driver
            .drive(cmd, Duration::from_millis(20)..=Duration::from_millis(80))
            .await
            .unwrap();
        assert!(matches!(out, Outcome::Ran(_)), "drive failed to run {cmd}: {out:?}");
        // Calling wait_outcome on already-applied command returns the exact same Outcome via log.find().
        let cached = a_driver.wait_outcome(cmd).await.unwrap();
        assert_eq!(out, cached);
    }
    for cmd in &a_cmds {
        let out = a_read.wait_outcome(cmd).await.unwrap();
        assert!(matches!(out, Outcome::Ran(_)));
    }
    for cmd in &b_cmds {
        let out = b_read.wait_outcome(cmd).await.unwrap();
        assert!(matches!(out, Outcome::Ran(_)));
    }

    // Converge and verify strict prefix isolation.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if a_driver.state().ops.len() == 10
            && a_read.state().ops.len() == 10
            && b_prod.state().ops.len() == 15
            && b_read.state().ops.len() == 15
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "multi-prefix replicas did not converge");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    assert_eq!(a_driver.state().sum, 100);
    assert_eq!(a_read.state().sum, 100);
    assert_eq!(a_driver.state().ops, a_read.state().ops);

    assert_eq!(b_prod.state().sum, -45);
    assert_eq!(b_read.state().sum, -45);
    assert_eq!(b_prod.state().ops, b_read.state().ops);

    h_a_read.abort();
    h_b_prod.abort();
    h_b_read.abort();
    s3_task.abort();
}

// ============================================================================
// 6. Deterministic simulator Wave 17 multi-seed sweep + trace determinism
// ============================================================================

#[test]
fn sim_wave17_multiseed_and_trace_determinism() {
    let run_one = |seed: u64, hostile: bool| {
        let opts = sim_run::Options {
            secs: 20,
            bug: Bug::None,
            hostile,
        };
        std::thread::spawn(move || sim_run::run_seed(seed, &opts).0).join().unwrap()
    };

    let mut trace_401 = None;
    for seed in 400..406u64 {
        let hostile = seed % 2 == 1;
        let rep = run_one(seed, hostile);
        assert!(
            rep.failures.is_empty(),
            "sim seed {seed} (hostile={hostile}) failed: {:?}",
            rep.failures
        );
        assert!(rep.committed > 0, "seed {seed}: no committed txns");
        assert!(rep.queries > 0, "seed {seed}: no queries");
        assert!(rep.effects > 0, "seed {seed}: no effects");
        if seed == 401 {
            trace_401 = Some(rep.trace);
        }
    }

    // Re-running the same seed must produce a bit-for-bit identical trace hash.
    let rep_again = run_one(401, true);
    assert!(rep_again.failures.is_empty());
    assert_eq!(Some(rep_again.trace), trace_401, "simulator trace must be deterministic for seed 401");
}
