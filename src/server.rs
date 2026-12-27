use anyhow::{Context, Result};
use crossbeam_channel::{never, select, unbounded, Sender};
use rayon::prelude::*;

use std::{
    collections::hash_map::HashMap,
    io::{BufRead, BufReader},
    iter::once,
    net::TcpListener,
    sync::Arc,
    time::Duration,
};

use crate::{
    config::Config,
    connection::Connection,
    daemon::Daemon,
    electrum::{Client, Rpc},
    metrics::{self, Metrics},
    reload::Reloader,
    signals::ExitError,
    thread::spawn,
    tracker::ChainSync,
};

struct Peer {
    id: usize,
    client: Client,
    connection: Arc<Connection>,
}

impl Peer {
    fn new(id: usize, connection: Arc<Connection>) -> Self {
        let client = Client::default();
        Self {
            id,
            client,
            connection,
        }
    }
}

/// Disconnects the client, once it has what is queued for it.
impl Drop for Peer {
    fn drop(&mut self) {
        self.connection.finish();
    }
}

pub fn run() -> Result<()> {
    let result = serve();
    if let Err(e) = &result {
        for cause in e.chain() {
            if cause.downcast_ref::<ExitError>().is_some() {
                info!("electrs stopped: {:?}", e);
                return Ok(());
            }
        }
    }
    result.context("electrs failed")
}

fn serve() -> Result<()> {
    let config = Config::from_args();
    let metrics = Metrics::new(config.monitoring_addr)?;

    let (server_tx, server_rx) = unbounded();
    // Blocknil patch (infra#139): the Electrum port is opened only once electrs can answer,
    // after `Rpc::new` has reached bitcoind, the first sync has caught up, and the mempool has
    // been loaded from bitcoind (unless `ignore_mempool`), see below.
    // Upstream binds it here, first thing: while bitcoind warms up (REST 503, RPC -28) or
    // catches up, `Rpc::new` waits for minutes, and the port accepts connections that get no
    // answer. A load balancer in front (nginx `stream` on the edge) fails over only on a
    // refused or timed-out connect, so wallets hung on this electrs instead of moving to the
    // other one. With the port closed until then, connects are refused and fail over at once.
    // electrs 0.8 did the same: it started the RPC server after the initial index update.
    // With the RPC server disabled, `server_tx` stays here unused, as upstream keeps it alive.
    let mut server_tx = Some(server_tx);

    let server_batch_size = metrics.histogram_vec(
        "server_batch_size",
        "# of server events handled in a single batch",
        "type",
        metrics::default_size_buckets(),
    );
    let duration = metrics.histogram_vec(
        "server_loop_duration",
        "server loop duration",
        "step",
        metrics::default_duration_buckets(),
    );
    let mut rpc = Rpc::new(&config, metrics)?;

    // Blocknil patch: the mempool is fetched from bitcoind on another thread, and only applied
    // here, so requests don't wait for it (PATCHES.md, section 4).
    let mut reloader = None;
    if !config.ignore_mempool {
        let exit_flag = rpc.signal().exit_flag().clone();
        let daemon = Daemon::connect(&config, &exit_flag)?;
        reloader = Some(Reloader::spawn(daemon, exit_flag, config.wait_duration));
    }
    let reload_done = reloader.as_ref().map_or_else(never, Reloader::done);
    let mut mempool_update = None; // fetched, not applied yet
    let mut reorg = false; // the mempool doesn't have the transactions a reorg returned to it yet

    let mut peers = HashMap::<usize, Peer>::new();
    loop {
        // initial sync and compaction may take a few hours
        while server_rx.is_empty() || reorg {
            let ChainSync { done, reorg: found } =
                duration.observe_duration("sync", || rpc.sync_chain().context("sync failed"))?; // sync a batch of blocks
            if let Some(reloader) = reloader.as_mut().filter(|_| found && rpc.mempool_ready()) {
                // Transactions of the stale blocks are unconfirmed again, but not in the mempool
                // here. Until they are, wallets would see them vanish. So this once, no request is
                // served before a reload, as upstream does for every reload. One fetched, or being
                // fetched, on the other thread may predate the reorg.
                reorg = true;
                mempool_update = None;
                reloader.discard_running();
            }
            if done {
                if reorg && mempool_update.is_none() {
                    mempool_update =
                        duration.observe_duration("mempool_reload", || rpc.fetch_mempool_update());
                    if mempool_update.is_some() {
                        continue; // a block may have come meanwhile: sync again, then apply
                    }
                    // Failed: serve one batch of requests, then try again, as upstream does. No
                    // answer at all would be worse while bitcoind's mempool can't be reached.
                }
                // Only now, with every block up to the tip indexed: a transaction that a block
                // took out of bitcoind's mempool before the fetch is already confirmed here, so
                // it can't be missing from both.
                if let Some(update) = mempool_update.take() {
                    rpc.apply_mempool_update(update);
                    reorg = false;
                }
            } else if let Some(reloader) = &mut reloader {
                reloader.request_now(); // a new block changes the mempool too
            }
            if done || !reorg {
                peers = duration.observe_duration("notify", || notify_peers(&rpc, peers));
                // peers are disconnected on error
            }
            if !done {
                continue; // more blocks to sync
            }
            if config.sync_once {
                return Ok(()); // exit after initial sync is done
            }
            break;
        }
        // Blocknil patch (infra#139): caught up with bitcoind, so open the port now (once). Not
        // while bitcoind is still loading its mempool (mempool.dat after a restart): a wallet
        // would miss its unconfirmed transactions. The reload retries every `wait_duration`.
        if let Some(server_tx) =
            server_tx.take_if(|_| !config.disable_electrum_rpc && rpc.mempool_ready())
        {
            let listener = TcpListener::bind(config.electrum_rpc_addr)?;
            info!("serving Electrum RPC on {}", listener.local_addr()?);
            spawn("accept_loop", || accept_loop(listener, server_tx)); // detach accepting thread
        }
        let mut timeout = config.wait_duration;
        // while `reorg` is set the reload is tried above, not on the other thread
        if let Some(reloader) = reloader.as_mut().filter(|_| !reorg) {
            if mempool_update.is_none() {
                reloader.start_if_due(|| rpc.mempool_txids())?;
            }
            timeout = reloader.timeout();
        }
        let mut reload = true; // every event but the end of a reload asks for a new one
        duration.observe_duration("select", || -> Result<()> {
            select! {
                // Handle signals for graceful shutdown
                recv(rpc.signal().receiver()) -> result => {
                    result.context("signal channel disconnected")?;
                    rpc.signal().exit_flag().poll().context("RPC server interrupted")?;
                },
                // Handle Electrum RPC requests
                recv(server_rx) -> event => {
                    let first = once(event.context("server disconnected")?);
                    let rest = server_rx.iter().take(server_rx.len());
                    let events: Vec<Event> = first.chain(rest).collect();
                    server_batch_size.observe("recv", events.len() as f64);
                    duration.observe_duration("handle", || handle_events(&rpc, &mut peers, events));
                    if rpc.apply_broadcasts() {
                        peers = notify_peers(&rpc, std::mem::take(&mut peers));
                    }
                },
                recv(reload_done) -> result => {
                    let reloader = reloader.as_mut().expect("no mempool reload was started");
                    let (update, took) = reloader.finished(result)?;
                    duration.observe("mempool_reload", took.as_secs_f64());
                    mempool_update = update; // applied after the next sync
                    reload = false;
                },
                default(timeout) => (), // sync and update
            };
            Ok(())
        })?;
        if let Some(reloader) = reloader.as_mut().filter(|_| reload) {
            reloader.request();
        }
    }
}

fn notify_peers(rpc: &Rpc, peers: HashMap<usize, Peer>) -> HashMap<usize, Peer> {
    peers
        .into_par_iter()
        .filter_map(|(_, mut peer)| match notify_peer(rpc, &mut peer) {
            Ok(()) => Some((peer.id, peer)),
            Err(e) => {
                error!("failed to notify peer {}: {}", peer.id, e);
                None
            }
        })
        .collect()
}

fn notify_peer(rpc: &Rpc, peer: &mut Peer) -> Result<()> {
    // Blocknil patch: a client that is behind is notified of what is new when it has caught up, so
    // notifications don't pile up here.
    if peer.connection.is_behind() {
        return Ok(());
    }
    let notifications = rpc
        .update_client(&mut peer.client)
        .context("failed to generate notifications")?;
    for notification in &notifications {
        debug!("{}: send {}", peer.id, notification);
    }
    peer.connection
        .send(notifications)
        .context("failed to send notifications")
}

struct Event {
    peer_id: usize,
    msg: Message,
}

enum Message {
    New(Arc<Connection>),
    Request(String),
    Done,
}

fn handle_events(rpc: &Rpc, peers: &mut HashMap<usize, Peer>, events: Vec<Event>) {
    let mut events_by_peer = HashMap::<usize, Vec<Message>>::new();
    events
        .into_iter()
        .for_each(|e| events_by_peer.entry(e.peer_id).or_default().push(e.msg));
    for (peer_id, messages) in events_by_peer {
        handle_peer_events(rpc, peers, peer_id, messages);
    }
}

fn handle_peer_events(
    rpc: &Rpc,
    peers: &mut HashMap<usize, Peer>,
    peer_id: usize,
    messages: Vec<Message>,
) {
    let mut lines = vec![];
    let mut done = false;
    for msg in messages {
        match msg {
            Message::New(connection) => {
                debug!("{}: connected", peer_id);
                peers.insert(peer_id, Peer::new(peer_id, connection));
            }
            Message::Request(line) => lines.push(line),
            Message::Done => {
                done = true;
                break;
            }
        }
    }
    let result = match peers.get_mut(&peer_id) {
        Some(peer) => {
            let responses = rpc.handle_requests(&mut peer.client, &lines);
            for response in &responses {
                debug!("{}: send {}", peer_id, response);
            }
            peer.connection.answer(responses)
        }
        None => return, // unknown peer
    };
    if let Err(e) = result {
        error!("{}: disconnecting due to {}", peer_id, e);
        peers.remove(&peer_id);
    } else if done {
        peers.remove(&peer_id); // already disconnected, just remove from peers' map
    }
}

fn accept_loop(listener: TcpListener, server_tx: Sender<Event>) -> Result<()> {
    for (peer_id, conn) in listener.incoming().enumerate() {
        // Blocknil patch: don't end the loop, which would close the port for good. The usual cause
        // is that the process has no file handle left, and that passes when clients leave.
        let stream = match conn {
            Ok(stream) => stream,
            Err(e) => {
                warn!("failed to accept: {}", e);
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
        };
        let connection = match Connection::new(stream) {
            Ok(connection) => Arc::new(connection),
            Err(e) => {
                debug!("{}: disconnected: {}", peer_id, e); // some systems fail this after a reset
                continue;
            }
        };
        let writer = connection.clone();
        spawn("send_loop", move || {
            let result = writer.send_loop();
            result.with_context(|| format!("{}: disconnected", peer_id))
        });
        let tx = server_tx.clone();
        spawn("recv_loop", move || {
            let result = recv_loop(peer_id, &connection, &tx);
            // Blocknil patch: also after an error (a reset, or TLS on this port), else the peer and
            // its threads would stay until something is sent to it, which may be never.
            let msg = Message::Done;
            tx.send(Event { peer_id, msg })?;
            result
        });
    }
    Ok(())
}

fn recv_loop(
    peer_id: usize,
    connection: &Arc<Connection>,
    server_tx: &Sender<Event>,
) -> Result<()> {
    let msg = Message::New(connection.clone());
    server_tx.send(Event { peer_id, msg })?;

    let mut first_line = true;
    for line in BufReader::new(connection.stream()).lines() {
        if let Err(e) = &line {
            if first_line && e.kind() == std::io::ErrorKind::InvalidData {
                warn!("InvalidData on first line may indicate client attempted to connect using SSL when server expects unencrypted communication.")
            }
        }
        let line = line.with_context(|| format!("{}: recv failed", peer_id))?;
        debug!("{}: recv {}", peer_id, line);
        if !connection.wait_for_room() {
            break;
        }
        let msg = Message::Request(line);
        server_tx.send(Event { peer_id, msg })?;
        first_line = false;
    }

    debug!("{}: disconnected", peer_id);
    Ok(())
}
