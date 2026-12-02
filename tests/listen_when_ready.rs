//! Blocknil patch (infra#139): the Electrum port stays closed until electrs can answer.
//!
//! Runs the real `electrs` binary against a fake bitcoind that never lets it finish starting, in
//! each of the four waits at startup, and checks a client's connect is REFUSED while it waits.
//! Upstream opens the port first, so the connect is accepted and the client then waits for an
//! answer that does not come until bitcoind is ready: a load balancer in front cannot
//! tell that from a working server and does not fail over.
//!
//! - `warming_up`: bitcoind's warm-up, as Bitcoin Core answers it: REST 503, JSON-RPC -28.
//!   electrs is in bindex's REST retry loop (`IndexedChain::open`).
//! - `catching_up`: REST answers, `getblockchaininfo` says blocks < headers. electrs is in
//!   `Daemon::connect`'s poll loop.
//! - `syncing`: bitcoind is ready (RPC answers, blocks = headers), but the first sync can't
//!   finish (REST `headers` answers 503). electrs is past `Rpc::new`, in the first
//!   `Rpc::sync`: binding straight after `Rpc::new` would open the port here.
//! - `loading_mempool`: bitcoind is ready and the index syncs (regtest's genesis block), but
//!   `getmempoolinfo` says `loaded: false` (bitcoind still reading mempool.dat). Opening the port
//!   here would serve wallets without their unconfirmed transactions.
//!
//! That the port does open once bitcoind is ready is checked against a real bitcoind by
//! `contrib/regtest_smoke.py`, which connects as soon as electrs serves.

use bindex::bitcoin::{blockdata::constants::genesis_block, consensus::serialize, Network};
use std::{
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
enum Mode {
    WarmingUp,
    CatchingUp,
    Syncing,
    LoadingMempool,
}

/// Requests the fake has answered in the state under test: REST calls while warming up,
/// `getblockchaininfo` calls while catching up, REST `headers` calls while syncing,
/// `getmempoolinfo` calls while loading the mempool. Two of them mean electrs is in its retry
/// loop.
type Polls = Arc<AtomicUsize>;

fn fake_bitcoind(mode: Mode) -> (SocketAddr, Polls) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let polls = Polls::default();
    let counter = polls.clone();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let counter = counter.clone();
            thread::spawn(move || answer(stream, mode, &counter));
        }
    });
    (addr, polls)
}

/// One HTTP request, one answer, then the connection is closed.
fn answer(stream: TcpStream, mode: Mode, polls: &AtomicUsize) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() {
        return;
    }
    let mut content_length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).unwrap();
    let path = request_line.split(' ').nth(1).unwrap_or("").to_owned();

    let (status, payload) = if request_line.starts_with("POST") {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let method = request["method"].as_str().unwrap_or("");
        let ok = |result| (200, result, serde_json::Value::Null);
        let (status, result, error) = match (mode, method) {
            (Mode::WarmingUp, _) => {
                let error = serde_json::json!({"code": -28, "message": "Loading block index…"});
                (500, serde_json::Value::Null, error)
            }
            (_, "getblockchaininfo") => {
                let headers = match mode {
                    Mode::CatchingUp => {
                        polls.fetch_add(1, Ordering::SeqCst);
                        5 // blocks < headers: Daemon::connect keeps waiting
                    }
                    _ => 0, // ready
                };
                ok(serde_json::json!({
                    "blocks": 0, "headers": headers, "initialblockdownload": false, "pruned": false,
                }))
            }
            (Mode::LoadingMempool, "getmempoolinfo") => {
                polls.fetch_add(1, Ordering::SeqCst);
                ok(serde_json::json!({"loaded": false, "size": 0}))
            }
            _ => {
                let error = serde_json::json!({"code": -32601, "message": "Method not found"});
                (500, serde_json::Value::Null, error)
            }
        };
        let response = serde_json::json!({"result": result, "error": error, "id": request["id"]});
        (status, serde_json::to_vec(&response).unwrap())
    } else {
        match mode {
            Mode::WarmingUp => {
                polls.fetch_add(1, Ordering::SeqCst);
                (
                    503,
                    b"Service temporarily unavailable: Loading block index\r\n".to_vec(),
                )
            }
            Mode::Syncing if path.starts_with("/rest/headers/") => {
                polls.fetch_add(1, Ordering::SeqCst);
                (503, b"Service temporarily unavailable\r\n".to_vec())
            }
            _ => (200, rest(&path)),
        }
    };
    let mut stream = stream;
    let head = format!(
        "HTTP/1.1 {} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        status,
        payload.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&payload);
}

/// A chain of regtest's genesis block alone: what `IndexedChain::open` checks, and what the sync
/// reads to index it.
fn rest(path: &str) -> Vec<u8> {
    let genesis = genesis_block(Network::Regtest);
    let block = serialize(&genesis);
    if path.starts_with("/rest/blockhashbyheight/0.bin") {
        serialize(&genesis.block_hash())
    } else if path.starts_with("/rest/headers/") {
        serialize(&genesis.header) // the tip is genesis: nothing after it
    } else if path.starts_with("/rest/block/") {
        block
    } else if path.starts_with("/rest/spenttxouts/") {
        vec![1, 0] // one transaction (the coinbase), spending nothing
    } else if path.starts_with("/rest/blockpart/") {
        block // asked for offset 0 and the whole block
    } else {
        panic!("unexpected REST path {}", path)
    }
}

/// A port nothing listens on now. It can't stay reserved, since electrs must bind it itself. If
/// another process took it in between, the connect would be accepted and the test would fail,
/// never pass: a false alarm, not a false pass.
fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// Kills electrs when the test ends, pass or fail.
struct Electrs(Child);

impl Drop for Electrs {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn refuses_while(mode: Mode) {
    let (daemon_addr, polls) = fake_bitcoind(mode);
    let electrum_addr = free_addr();
    let dir = tempfile::tempdir().unwrap();
    let cookie = dir.path().join(".cookie");
    std::fs::write(&cookie, "__cookie__:test").unwrap(); // the fake checks no login
    let log_path = dir.path().join("electrs.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let _electrs = Electrs(
        Command::new(env!("CARGO_BIN_EXE_electrs"))
            .args(["--skip-default-conf-files", "--network", "regtest"])
            .arg("--db-dir")
            .arg(dir.path().join("db"))
            .arg("--daemon-dir")
            .arg(dir.path())
            .arg("--cookie-file")
            .arg(&cookie)
            .args(["--log-filters", "INFO"])
            // the mempool is retried once per wait (default 10 s)
            .args(["--wait-duration-secs", "1"])
            .arg("--daemon-rpc-addr")
            .arg(daemon_addr.to_string())
            .arg("--electrum-rpc-addr")
            .arg(electrum_addr.to_string())
            .arg("--monitoring-addr")
            .arg(free_addr().to_string())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let log = || std::fs::read_to_string(&log_path).unwrap_or_default();

    // Wait until electrs is in the retry loop, past anything it does before (upstream binds
    // the port before it asks bitcoind anything).
    let start = Instant::now();
    while polls.load(Ordering::SeqCst) < 2 {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "electrs never polled the fake bitcoind; its log:\n{}",
            log()
        );
        thread::sleep(Duration::from_millis(100));
    }

    match TcpStream::connect_timeout(&electrum_addr, Duration::from_secs(2)) {
        Err(e) => assert_eq!(e.kind(), ErrorKind::ConnectionRefused, "{}", e),
        Ok(_) => panic!(
            "electrs accepted a connection on {} while bitcoind isn't ready: a client would \
             wait for an answer, and a load balancer would not fail over; its log:\n{}",
            electrum_addr,
            log()
        ),
    }
    // Still in the same wait: the refusal above was not electrs exiting.
    let polled = polls.load(Ordering::SeqCst);
    let start = Instant::now();
    while polls.load(Ordering::SeqCst) == polled {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "electrs stopped polling; its log:\n{}",
            log()
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn port_is_closed_while_bitcoind_warms_up() {
    refuses_while(Mode::WarmingUp);
}

#[test]
fn port_is_closed_while_bitcoind_catches_up() {
    refuses_while(Mode::CatchingUp);
}

#[test]
fn port_is_closed_until_the_first_sync_is_done() {
    refuses_while(Mode::Syncing);
}

#[test]
fn port_is_closed_while_bitcoind_loads_its_mempool() {
    refuses_while(Mode::LoadingMempool);
}
