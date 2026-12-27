use crate::bitcoin::{
    consensus::{deserialize, encode::serialize_hex},
    hashes::hex::FromHex,
    hex::DisplayHex,
    BlockHash, Transaction, Txid,
};
use anyhow::{bail, Context, Result};
use bindex::ScriptHash;
use rayon::prelude::*;
use serde_derive::Deserialize;
use serde_json::{self, json, Value};

use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::fmt;
use std::iter::FromIterator;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Mutex;

use crate::{
    config::{Config, ELECTRS_VERSION},
    daemon::{extract_bitcoind_error, Daemon},
    mempool::{self, MempoolSyncUpdate},
    merkle::Proof,
    metrics::{self, Histogram, Metrics},
    signals::Signal,
    status::ScriptHashStatus,
    tracker::{ChainSync, Tracker},
};

const PROTOCOL_VERSION: &str = "1.4";
const UNKNOWN_FEE: isize = -1; // (allowed by Electrum protocol)

const UNSUBSCRIBED_QUERY_MESSAGE: &str = "your wallet uses less efficient method of querying electrs, consider contacting the developer of your wallet. Reason:";

/// Per-client Electrum protocol state
#[derive(Default)]
pub struct Client {
    tip: Option<BlockHash>,
    scripthashes: HashMap<ScriptHash, ScriptHashStatus>,
}

#[derive(Deserialize)]
struct Request {
    id: Value,
    method: String,

    #[serde(default)]
    params: Value,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Requests {
    Single(Request),
    Batch(Vec<Request>),
}

#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
enum VersionRequest {
    Single(String),
    MinMax(String, String),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxGetArgs {
    Txid((Txid,)),
    TxidVerbose(Txid, bool),
}

impl From<&TxGetArgs> for (Txid, bool) {
    fn from(args: &TxGetArgs) -> Self {
        match args {
            TxGetArgs::Txid((txid,)) => (*txid, false),
            TxGetArgs::TxidVerbose(txid, verbose) => (*txid, *verbose),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxFromPosArgs {
    HeightPos((usize, usize)),
    HeightPosMerkle((usize, usize, bool)),
}

impl From<&TxFromPosArgs> for (usize, usize, bool) {
    fn from(args: &TxFromPosArgs) -> Self {
        match args {
            TxFromPosArgs::HeightPos((height, tx_pos)) => (*height, *tx_pos, false),
            TxFromPosArgs::HeightPosMerkle(args) => *args,
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum BroadcastArgs {
    Package((Vec<String>,)),
    PackageVerbose((Vec<String>, bool)),
}

impl BroadcastArgs {
    fn txs(&self) -> &[String] {
        match self {
            BroadcastArgs::Package((txs,)) => txs,
            BroadcastArgs::PackageVerbose((txs, _)) => txs,
        }
    }

    fn verbose(&self) -> bool {
        match self {
            BroadcastArgs::Package(_) => false,
            BroadcastArgs::PackageVerbose((_, verbose)) => *verbose,
        }
    }
}

/// Arguments for `blockchain.scripthash.get_history_paged`.
///
/// Untagged, like the other methods here that take optional arguments, so a client may
/// send the scripthash alone and take the defaults. The cursor is nullable so that a first
/// page can carry a limit: `[scripthash, null, 5]` reads as "the newest 5". Newest-first
/// unless the last argument says otherwise, because that is the order a pager walks in.
#[derive(Deserialize)]
#[serde(untagged)]
enum PagedHistoryArgs {
    Scripthash((ScriptHash,)),
    ScripthashCursor((ScriptHash, Option<u32>)),
    ScripthashCursorLimit((ScriptHash, Option<u32>, usize)),
    ScripthashCursorLimitOrder((ScriptHash, Option<u32>, usize, bool)),
}

impl PagedHistoryArgs {
    /// `(scripthash, cursor, limit, newest_first)`
    fn parts(&self) -> (ScriptHash, Option<u32>, Option<usize>, Option<bool>) {
        match self {
            PagedHistoryArgs::Scripthash((scripthash,)) => (*scripthash, None, None, None),
            PagedHistoryArgs::ScripthashCursor((scripthash, cursor)) => {
                (*scripthash, *cursor, None, None)
            }
            PagedHistoryArgs::ScripthashCursorLimit((scripthash, cursor, limit)) => {
                (*scripthash, *cursor, Some(*limit), None)
            }
            PagedHistoryArgs::ScripthashCursorLimitOrder((scripthash, cursor, limit, order)) => {
                (*scripthash, *cursor, Some(*limit), Some(*order))
            }
        }
    }
}

enum StandardError {
    ParseError,
    InvalidRequest,
    MethodNotFound,
    InvalidParams,
}

enum RpcError {
    // JSON-RPC spec errors
    Standard(StandardError),
    // Electrum-specific errors
    BadRequest(anyhow::Error),
    DaemonError(jsonrpc::error::RpcError),
    UnavailableIndex,
}

impl RpcError {
    fn to_value(&self) -> Value {
        match self {
            RpcError::Standard(err) => match err {
                StandardError::ParseError => json!({"code": -32700, "message": "parse error"}),
                StandardError::InvalidRequest => {
                    json!({"code": -32600, "message": "invalid request"})
                }
                StandardError::MethodNotFound => {
                    json!({"code": -32601, "message": "method not found"})
                }
                StandardError::InvalidParams => {
                    json!({"code": -32602, "message": "invalid params"})
                }
            },
            RpcError::BadRequest(err) => json!({"code": 1, "message": err.to_string()}),
            RpcError::DaemonError(err) => json!({"code": 2, "message": err.message}),
            RpcError::UnavailableIndex => {
                // Internal JSON-RPC error (https://www.jsonrpc.org/specification#error_object)
                json!({"code": -32603, "message": "unavailable index"})
            }
        }
    }
}

/// Electrum RPC handler
pub struct Rpc {
    tracker: Tracker,
    rpc_duration: Histogram,
    daemon: Daemon,
    /// Blocknil patch: accepted by bitcoind, not in `tracker`'s mempool yet.
    broadcasts: Mutex<Vec<mempool::Entry>>,
    signal: Signal,
    banner: String,
    addr: SocketAddr,
}

impl Rpc {
    /// Perform initial index sync (may take a while on first run).
    pub fn new(config: &Config, metrics: Metrics) -> Result<Self> {
        let rpc_duration = metrics.histogram_vec(
            "rpc_duration",
            "RPC duration (in seconds)",
            "method",
            metrics::default_duration_buckets(),
        );

        let tracker = Tracker::new(config, metrics)?;
        let signal = Signal::new();
        let daemon = Daemon::connect(config, signal.exit_flag())?;
        Ok(Self {
            tracker,
            rpc_duration,
            daemon,
            broadcasts: Mutex::default(),
            signal,
            banner: config.server_banner.clone(),
            addr: config.electrum_rpc_addr,
        })
    }

    pub(crate) fn signal(&self) -> &Signal {
        &self.signal
    }

    pub(crate) fn sync_chain(&mut self) -> Result<ChainSync> {
        self.tracker.sync_chain(self.signal.exit_flag())
    }

    /// Blocknil patch: fetch a mempool update on this thread, as upstream always does. Only for a
    /// reorg (src/server.rs).
    pub(crate) fn fetch_mempool_update(&self) -> Option<MempoolSyncUpdate> {
        MempoolSyncUpdate::poll(&self.daemon, self.mempool_txids(), self.signal.exit_flag())
            .map_err(|e| warn!("mempool sync failed: {}", e))
            .ok()
    }

    pub(crate) fn mempool_txids(&self) -> HashSet<Txid> {
        self.tracker.mempool().txids()
    }

    pub(crate) fn apply_mempool_update(&mut self, update: MempoolSyncUpdate) {
        self.tracker.mempool_mut().apply_sync_update(update)
    }

    /// Blocknil patch: add what clients have just broadcast to the mempool. Returns whether there
    /// was anything. Call it before handling more requests: a wallet expects its next request to
    /// include its own transaction.
    pub(crate) fn apply_broadcasts(&mut self) -> bool {
        let broadcasts = std::mem::take(self.broadcasts.get_mut().unwrap());
        let any = !broadcasts.is_empty();
        for entry in broadcasts {
            self.tracker.mempool_mut().add_broadcast(entry);
        }
        any
    }

    /// Queue a transaction bitcoind has accepted for `apply_broadcasts`. If it has left bitcoind's
    /// mempool already (or bitcoind fails now), the next block or mempool reload settles it.
    fn queue_broadcast(&self, tx: Transaction) {
        if self.tracker.ignore_mempool() {
            return;
        }
        let txid = tx.compute_txid();
        match self.daemon.get_mempool_entry(&txid) {
            Ok(entry) => {
                let entry = mempool::Entry::new(txid, tx, entry);
                self.broadcasts.lock().unwrap().push(entry);
            }
            Err(_) => debug!("no mempool entry for a broadcast transaction"),
        }
    }

    /// Blocknil patch (infra#139): see `Tracker::mempool_ready`.
    pub fn mempool_ready(&self) -> bool {
        self.tracker.mempool_ready()
    }

    pub fn update_client(&self, client: &mut Client) -> Result<Vec<String>> {
        let headers = self.tracker.headers();
        let mut notifications = client
            .scripthashes
            .par_iter_mut()
            .filter_map(|(scripthash, status)| -> Option<Result<Value>> {
                match self.tracker.update_scripthash_status(status) {
                    Ok(true) => Some(Ok(notification(
                        "blockchain.scripthash.subscribe",
                        &[json!(scripthash), json!(status.statushash())],
                    ))),
                    Ok(false) => None, // statushash is the same
                    Err(e) => Some(Err(e)),
                }
            })
            .collect::<Result<Vec<Value>>>()
            .context("failed to update status")?;

        if let Some(old_tip) = client.tip {
            let new_tip = headers.tip().unwrap();
            if old_tip != new_tip.hash() {
                client.tip = Some(new_tip.hash());
                let height = headers.tip_height().unwrap();
                let header = new_tip.header();
                notifications.push(notification(
                    "blockchain.headers.subscribe",
                    &[json!({"hex": serialize_hex(&header), "height": height})],
                ));
            }
        }
        Ok(notifications.into_iter().map(|v| v.to_string()).collect())
    }

    fn headers_subscribe(&self, client: &mut Client) -> Result<Value> {
        let headers = self.tracker.headers();
        let height = headers.tip_height().unwrap();
        let header = headers.tip().unwrap();
        client.tip = Some(header.hash());
        Ok(json!({"hex": serialize_hex(header.header()), "height": height}))
    }

    fn block_header(&self, (height,): (usize,)) -> Result<Value> {
        let header = match self.tracker.headers().iter_headers().nth(height) {
            None => bail!("no header at {}", height),
            Some(header) => header,
        };
        Ok(json!(serialize_hex(header.header())))
    }

    fn block_headers(&self, (start_height, count): (usize, usize)) -> Result<Value> {
        let headers = self.tracker.headers();
        let max_count = 2016usize;
        // return only the available block headers
        let end_height = std::cmp::min(
            headers.tip_height().map_or(0, |h| h + 1),
            start_height + std::cmp::min(count, max_count),
        );
        let heights = start_height..end_height;
        let count = heights.len();
        let hex_headers = headers
            .iter_headers()
            .skip(start_height)
            .take(count)
            .map(|h| serialize_hex(h.header()));

        Ok(json!({"count": count, "hex": String::from_iter(hex_headers), "max": max_count}))
    }

    fn estimate_fee(&self, (nblocks,): (u16,)) -> Result<Value> {
        Ok(self
            .daemon
            .estimate_fee(nblocks)?
            .map(|fee_rate| json!(fee_rate.to_btc()))
            .unwrap_or_else(|| json!(UNKNOWN_FEE)))
    }

    fn relayfee(&self) -> Result<Value> {
        Ok(json!(self.daemon.get_relay_fee()?.to_btc())) // [BTC/kB]
    }

    fn scripthash_get_balance(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let balance = match client.scripthashes.get(scripthash) {
            Some(status) => self.tracker.get_balance(status),
            None => {
                info!(
                    "{} blockchain.scripthash.get_balance called for unsubscribed scripthash",
                    UNSUBSCRIBED_QUERY_MESSAGE
                );
                self.tracker.get_balance(&self.new_status(*scripthash)?)
            }
        };
        Ok(json!(balance))
    }

    fn scripthash_get_history(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let history_entries = match client.scripthashes.get(scripthash) {
            Some(status) => json!(status.get_history()),
            None => {
                info!(
                    "{} blockchain.scripthash.get_history called for unsubscribed scripthash",
                    UNSUBSCRIBED_QUERY_MESSAGE
                );
                json!(self.new_status(*scripthash)?.get_history())
            }
        };
        Ok(history_entries)
    }

    /// Default and maximum page size for `blockchain.scripthash.get_history_paged`.
    ///
    /// The cap is a safety property, not a preference: paging exists so that a request's
    /// cost is bounded by `limit` rather than by the size of the address's history, and
    /// that only holds if `limit` is itself bounded.
    const PAGED_HISTORY_DEFAULT_LIMIT: usize = 100;
    const PAGED_HISTORY_MAX_LIMIT: usize = 1_000;

    /// A page of a script hash's history — an EXTENSION to the Electrum protocol.
    ///
    /// `blockchain.scripthash.get_history` returns the whole history or nothing, so for an
    /// address with millions of transactions the only options are an enormous response or
    /// (with `index_lookup_limit`) a flat refusal. This returns at most `limit` entries
    /// from a cursor, newest first by default, plus the cursor to continue from. Cost is a
    /// seek plus `limit` reads, so it does not grow with the history.
    ///
    /// Wallets do not know this method and cannot be affected by it; the standard
    /// `blockchain.scripthash.get_history` keeps its behaviour exactly.
    fn scripthash_get_history_paged(&self, args: &PagedHistoryArgs) -> Result<Value> {
        let (scripthash, cursor, limit, newest_first) = args.parts();
        let limit = limit
            .unwrap_or(Self::PAGED_HISTORY_DEFAULT_LIMIT)
            .clamp(1, Self::PAGED_HISTORY_MAX_LIMIT);
        let page =
            self.tracker
                .history_page(&scripthash, cursor, limit, newest_first.unwrap_or(true))?;

        Ok(json!({
            "entries": page
                .entries
                .iter()
                .map(|entry| json!({ "tx_hash": entry.txid, "height": entry.height }))
                .collect::<Vec<_>>(),
            // Opaque: hand it back to continue. Present whenever a page was returned.
            "next_cursor": page.next_cursor,
            // Whether the index holds candidates beyond the last one examined, so a caller
            // can stop instead of asking for an empty page.
            "more": page.more,
        }))
    }

    fn scripthash_list_unspent(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let unspent_entries = match client.scripthashes.get(scripthash) {
            Some(status) => self.tracker.get_unspent(status),
            None => {
                info!(
                    "{} blockchain.scripthash.listunspent called for unsubscribed scripthash",
                    UNSUBSCRIBED_QUERY_MESSAGE
                );
                self.tracker.get_unspent(&self.new_status(*scripthash)?)
            }
        };
        Ok(json!(unspent_entries))
    }

    fn scripthash_subscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.scripthashes_subscribe(client, &[*scripthash])
            .next()
            .unwrap()
    }

    fn scripthash_unsubscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let removed = client.scripthashes.remove(scripthash).is_some();
        Ok(json!(removed))
    }

    fn scripthashes_subscribe<'a>(
        &self,
        client: &'a mut Client,
        scripthashes: &'a [ScriptHash],
    ) -> impl Iterator<Item = Result<Value>> + 'a {
        let new_scripthashes: Vec<ScriptHash> = scripthashes
            .iter()
            .copied()
            .filter(|scripthash| !client.scripthashes.contains_key(scripthash))
            .collect();

        let mut results: HashMap<ScriptHash, Result<ScriptHashStatus>> = new_scripthashes
            .into_par_iter()
            .map(|scripthash| (scripthash, self.new_status(scripthash)))
            .collect();

        scripthashes.iter().map(move |scripthash| {
            let statushash = match client.scripthashes.entry(*scripthash) {
                Entry::Occupied(e) => e.get().statushash(),
                Entry::Vacant(e) => {
                    // Blocknil patch (romanz/electrs#1324, open upstream): a batch can hold the
                    // same script hash twice. If its status failed (for us, an
                    // `index_lookup_limit` refusal), the first copy took the error out of
                    // `results` and inserted nothing, so the second finds no entry. Upstream
                    // panics here, which takes the server down; answer that item with an error.
                    let status = results
                        .remove(scripthash)
                        .ok_or_else(|| anyhow::anyhow!("missing scripthash status"))??; // return an error for failed subscriptions
                    e.insert(status).statushash()
                }
            };
            Ok(json!(statushash))
        })
    }

    fn new_status(&self, scripthash: ScriptHash) -> Result<ScriptHashStatus> {
        let mut status = ScriptHashStatus::new(scripthash);
        self.tracker.update_scripthash_status(&mut status)?;
        Ok(status)
    }

    fn transaction_broadcast(&self, (tx_hex,): &(String,)) -> Result<Value> {
        let tx = tx_from_hex(tx_hex)?;
        let txid = self.daemon.broadcast(&tx)?;
        self.queue_broadcast(tx);
        Ok(json!(txid))
    }

    fn transaction_broadcast_package(&self, args: &BroadcastArgs) -> Result<Value> {
        let txs: Vec<Transaction> = args
            .txs()
            .iter()
            .map(|s| tx_from_hex(s))
            .collect::<Result<_>>()?;
        let response = self.daemon.submitpackage(&txs)?;
        // some may have been rejected: those have no mempool entry
        txs.into_iter().for_each(|tx| self.queue_broadcast(tx));
        if args.verbose() {
            return Ok(response);
        }
        let build_result = || -> Option<Value> {
            let success = response.get("package_msg")? == &json!("success");

            let mut errors = vec![];
            for tx in response.get("tx-results")?.as_object()?.values() {
                let tx_obj = tx.as_object()?;
                if let Some(error) = tx_obj.get("error") {
                    let txid = tx_obj.get("txid");
                    errors.push(json!({"error": error, "txid": txid}));
                }
            }
            Some(if errors.is_empty() {
                json!({"success": success})
            } else {
                json!({"success": success, "errors": errors})
            })
        };
        build_result().ok_or(anyhow!("Unexpected `submitpackage` response"))
    }

    fn transaction_get(&self, args: &TxGetArgs) -> Result<Value> {
        let (txid, verbose) = args.into();
        if verbose {
            let blockhash = self
                .tracker
                .lookup_transaction(txid)?
                .map(|(blockhash, _tx)| blockhash);
            return self.daemon.get_transaction(&txid, blockhash, verbose);
        }
        // use internal index to load confirmed transaction
        if let Some(tx_hex) = self
            .tracker
            .lookup_transaction(txid)?
            .map(|(_blockhash, tx)| tx.to_lower_hex_string())
        {
            return Ok(json!(tx_hex));
        }
        // load unconfirmed transaction via RPC
        Ok(json!(self.daemon.get_transaction(&txid, None, verbose)?))
    }

    fn transaction_get_merkle(&self, (txid, height): &(Txid, usize)) -> Result<Value> {
        let blockhash = match self.tracker.headers().iter_headers().nth(*height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        match txids.iter().position(|current_txid| *current_txid == *txid) {
            None => bail!("missing txid in the block at {}", height), // logged: don't name it
            Some(position) => {
                let proof = Proof::create(&txids, position);
                Ok(json!({
                    "block_height": height,
                    "pos": proof.position(),
                    "merkle": proof.to_hex(),
                }))
            }
        }
    }

    fn transaction_from_pos(&self, args: &TxFromPosArgs) -> Result<Value> {
        let (height, tx_pos, merkle) = args.into();
        let blockhash = match self.tracker.headers().iter_headers().nth(height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        if tx_pos >= txids.len() {
            bail!("invalid tx_pos {} in block at height {}", tx_pos, height);
        }
        let txid: Txid = txids[tx_pos];
        if merkle {
            let proof = Proof::create(&txids, tx_pos);
            Ok(json!({"tx_hash": txid, "merkle": proof.to_hex()}))
        } else {
            // The protocol specifies a bare transaction hash when `merkle` is false.
            Ok(json!(txid))
        }
    }

    fn get_fee_histogram(&self) -> Result<Value> {
        Ok(json!(self.tracker.fees_histogram()))
    }

    fn server_id(&self) -> String {
        format!("electrs/{}", ELECTRS_VERSION)
    }

    fn version(&self, (client_id, client_version): &(String, VersionRequest)) -> Result<Value> {
        match client_version {
            VersionRequest::Single(exact) => check_between(PROTOCOL_VERSION, exact, exact),
            VersionRequest::MinMax(min, max) => check_between(PROTOCOL_VERSION, min, max),
        }
        .with_context(|| format!("unsupported request {:?} by {}", client_version, client_id))?;
        Ok(json!([self.server_id(), PROTOCOL_VERSION]))
    }

    fn features(&self) -> Result<Value> {
        Ok(json!({
            "genesis_hash": self.tracker.headers().genesis().unwrap().hash(),
            "hosts": {
                self.addr.ip().to_string(): {
                    "tcp_port": self.addr.port()
                }
            },
            "protocol_max": PROTOCOL_VERSION,
            "protocol_min": PROTOCOL_VERSION,
            "pruning": null,
            "server_version": self.server_id(),
            "hash_function": "sha256"
        }))
    }

    pub fn handle_requests(&self, client: &mut Client, lines: &[String]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                parse_requests(line)
                    .map(Calls::parse)
                    .map_err(error_msg_no_id)
            })
            .map(|calls| self.handle_calls(client, calls).to_string())
            .collect()
    }

    fn handle_calls(&self, client: &mut Client, calls: Result<Calls, Value>) -> Value {
        let calls: Calls = match calls {
            Ok(calls) => calls,
            Err(response) => return response, // JSON parsing failed - the response does not contain request id
        };

        match calls {
            Calls::Batch(batch) => {
                if let Some(result) = self.try_multi_call(client, &batch) {
                    return json!(result);
                }
                json!(batch
                    .into_iter()
                    .map(|result| self.single_call(client, result))
                    .collect::<Vec<Value>>())
            }
            Calls::Single(result) => self.single_call(client, result),
        }
    }

    fn try_multi_call(
        &self,
        client: &mut Client,
        calls: &[Result<Call, Value>],
    ) -> Option<Vec<Value>> {
        // exit if any call failed to parse
        let valid_calls = calls
            .iter()
            .map(|result| result.as_ref().ok())
            .collect::<Option<Vec<&Call>>>()?;

        // only "blockchain.scripthashes.subscribe" are supported
        let scripthashes: Vec<ScriptHash> = valid_calls
            .iter()
            .map(|call| match &call.params {
                Params::ScriptHashSubscribe((scripthash,)) => Some(*scripthash),
                _ => None, // exit if any of the calls is not supported
            })
            .collect::<Option<Vec<ScriptHash>>>()?;

        Some(
            self.rpc_duration
                .observe_duration("blockchain.scripthash.subscribe:multi", || {
                    self.scripthashes_subscribe(client, &scripthashes)
                        .zip(valid_calls)
                        .map(|(result, call)| call.response(result))
                        .collect::<Vec<Value>>()
                }),
        )
    }

    fn single_call(&self, client: &mut Client, call: Result<Call, Value>) -> Value {
        let call = match call {
            Ok(call) => call,
            Err(response) => return response, // params parsing may fail - the response contains request id
        };
        self.rpc_duration.observe_duration(&call.method, || {
            if self.tracker.status().is_err() {
                // Allow only a few RPC (for sync status notification) not requiring index DB being compacted.
                match &call.params {
                    Params::BlockHeader(_)
                    | Params::BlockHeaders(_)
                    | Params::HeadersSubscribe
                    | Params::Version(_) => (),
                    _ => return error_msg(&call.id, RpcError::UnavailableIndex),
                };
            }
            let result = match &call.params {
                Params::Banner => Ok(json!(self.banner)),
                Params::BlockHeader(args) => self.block_header(*args),
                Params::BlockHeaders(args) => self.block_headers(*args),
                Params::Donation => Ok(Value::Null),
                Params::EstimateFee(args) => self.estimate_fee(*args),
                Params::Features => self.features(),
                Params::HeadersSubscribe => self.headers_subscribe(client),
                Params::MempoolFeeHistogram => self.get_fee_histogram(),
                Params::PeersSubscribe => Ok(json!([])),
                Params::Ping => Ok(Value::Null),
                Params::RelayFee => self.relayfee(),
                Params::ScriptHashGetBalance(args) => self.scripthash_get_balance(client, args),
                Params::ScriptHashGetHistory(args) => self.scripthash_get_history(client, args),
                Params::ScriptHashGetHistoryPaged(args) => self.scripthash_get_history_paged(args),
                Params::ScriptHashListUnspent(args) => self.scripthash_list_unspent(client, args),
                Params::ScriptHashSubscribe(args) => self.scripthash_subscribe(client, args),
                Params::ScriptHashUnsubscribe(args) => self.scripthash_unsubscribe(client, args),
                Params::TransactionBroadcast(args) => self.transaction_broadcast(args),
                Params::TransactionBroadcastPackage(args) => {
                    self.transaction_broadcast_package(args)
                }
                Params::TransactionGet(args) => self.transaction_get(args),
                Params::TransactionGetMerkle(args) => self.transaction_get_merkle(args),
                Params::TransactionFromPosition(args) => self.transaction_from_pos(args),
                Params::Version(args) => self.version(args),
            };
            call.response(result)
        })
    }
}

#[derive(Deserialize)]
enum Params {
    Banner,
    BlockHeader((usize,)),
    BlockHeaders((usize, usize)),
    TransactionBroadcast((String,)),
    TransactionBroadcastPackage(BroadcastArgs),
    Donation,
    EstimateFee((u16,)),
    Features,
    HeadersSubscribe,
    MempoolFeeHistogram,
    PeersSubscribe,
    Ping,
    RelayFee,
    ScriptHashGetBalance((ScriptHash,)),
    ScriptHashGetHistory((ScriptHash,)),
    ScriptHashGetHistoryPaged(PagedHistoryArgs),
    ScriptHashListUnspent((ScriptHash,)),
    ScriptHashSubscribe((ScriptHash,)),
    ScriptHashUnsubscribe((ScriptHash,)),
    TransactionGet(TxGetArgs),
    TransactionGetMerkle((Txid, usize)),
    TransactionFromPosition(TxFromPosArgs),
    Version((String, VersionRequest)),
}

impl Params {
    fn parse(method: &str, params: Value) -> std::result::Result<Params, StandardError> {
        Ok(match method {
            "blockchain.block.header" => Params::BlockHeader(convert(params)?),
            "blockchain.block.headers" => Params::BlockHeaders(convert(params)?),
            "blockchain.estimatefee" => Params::EstimateFee(convert(params)?),
            "blockchain.headers.subscribe" => Params::HeadersSubscribe,
            "blockchain.relayfee" => Params::RelayFee,
            "blockchain.scripthash.get_balance" => Params::ScriptHashGetBalance(convert(params)?),
            "blockchain.scripthash.get_history" => Params::ScriptHashGetHistory(convert(params)?),
            "blockchain.scripthash.get_history_paged" => {
                Params::ScriptHashGetHistoryPaged(convert(params)?)
            }
            "blockchain.scripthash.listunspent" => Params::ScriptHashListUnspent(convert(params)?),
            "blockchain.scripthash.subscribe" => Params::ScriptHashSubscribe(convert(params)?),
            "blockchain.scripthash.unsubscribe" => Params::ScriptHashUnsubscribe(convert(params)?),
            "blockchain.transaction.broadcast" => Params::TransactionBroadcast(convert(params)?),
            "blockchain.transaction.broadcast_package" => {
                Params::TransactionBroadcastPackage(convert(params)?)
            }
            "blockchain.transaction.get" => Params::TransactionGet(convert(params)?),
            "blockchain.transaction.get_merkle" => Params::TransactionGetMerkle(convert(params)?),
            "blockchain.transaction.id_from_pos" => {
                Params::TransactionFromPosition(convert(params)?)
            }
            "mempool.get_fee_histogram" => Params::MempoolFeeHistogram,
            "server.banner" => Params::Banner,
            "server.donation_address" => Params::Donation,
            "server.features" => Params::Features,
            "server.peers.subscribe" => Params::PeersSubscribe,
            "server.ping" => Params::Ping,
            "server.version" => Params::Version(convert(params)?),
            _ => {
                warn!("unknown method {}", method);
                return Err(StandardError::MethodNotFound);
            }
        })
    }
}

struct Call {
    id: Value,
    method: String,
    params: Params,
}

impl Call {
    fn parse(request: Request) -> Result<Call, Value> {
        match Params::parse(&request.method, request.params) {
            Ok(params) => Ok(Call {
                id: request.id,
                method: request.method,
                params,
            }),
            Err(e) => Err(error_msg(&request.id, RpcError::Standard(e))),
        }
    }

    fn response(&self, result: Result<Value>) -> Value {
        match result {
            Ok(value) => result_msg(&self.id, value),
            Err(err) => {
                match err
                    .downcast_ref::<jsonrpc::Error>()
                    .and_then(extract_bitcoind_error)
                {
                    Some(e) => {
                        // not its message, which can name a transaction (a replaced one)
                        warn!("RPC {} failed: bitcoind error {}", self.method, e.code);
                        error_msg(&self.id, RpcError::DaemonError(e.clone()))
                    }
                    None => {
                        warn!("RPC {} failed: {:#}", self.method, err);
                        error_msg(&self.id, RpcError::BadRequest(err))
                    }
                }
            }
        }
    }
}

enum Calls {
    Batch(Vec<Result<Call, Value>>),
    Single(Result<Call, Value>),
}

impl Calls {
    fn parse(requests: Requests) -> Calls {
        match requests {
            Requests::Single(request) => Calls::Single(Call::parse(request)),
            Requests::Batch(batch) => {
                Calls::Batch(batch.into_iter().map(Call::parse).collect::<Vec<_>>())
            }
        }
    }
}

fn convert<T>(params: Value) -> std::result::Result<T, StandardError>
where
    T: serde::de::DeserializeOwned,
{
    let size = params.to_string().len();
    serde_json::from_value(params).map_err(|_| {
        // Blocknil patch: neither the params nor the error, which quotes them
        warn!("invalid params ({} bytes)", size);
        StandardError::InvalidParams
    })
}

fn notification(method: &str, params: &[Value]) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

fn result_msg(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_msg(id: &Value, error: RpcError) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": error.to_value()})
}

fn error_msg_no_id(err: StandardError) -> Value {
    error_msg(&Value::Null, RpcError::Standard(err))
}

fn parse_requests(line: &str) -> Result<Requests, StandardError> {
    match serde_json::from_str(line) {
        // parse JSON from str
        Ok(value) => match serde_json::from_value(value) {
            // parse RPC from JSON
            Ok(requests) => Ok(requests),
            Err(err) => {
                warn!("invalid RPC request ({} bytes): {}", line.len(), err);
                Err(StandardError::InvalidRequest)
            }
        },
        Err(err) => {
            warn!("invalid JSON ({} bytes): {}", line.len(), err);
            Err(StandardError::ParseError)
        }
    }
}

fn parse_version(version: &str) -> Result<Version> {
    let result = version
        .split('.')
        .map(|part| usize::from_str(part).with_context(|| format!("invalid version {}", version)))
        .collect::<Result<Vec<usize>>>()?;
    Ok(Version(result))
}

#[derive(PartialOrd, PartialEq, Debug)]
struct Version(Vec<usize>);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{}", v)?;
        }
        Ok(())
    }
}

fn check_between(version_str: &str, min_str: &str, max_str: &str) -> Result<()> {
    let version = parse_version(version_str)?;
    let min = parse_version(min_str)?;
    if version < min {
        bail!("version {} < {}", version, min);
    }
    let max = parse_version(max_str)?;
    if version > max {
        bail!("version {} > {}", version, max);
    }
    Ok(())
}

fn tx_from_hex(tx_hex: &str) -> Result<Transaction> {
    let tx_bytes = Vec::from_hex(tx_hex).context("non-hex transaction")?;
    let tx = deserialize(&tx_bytes).context("invalid transaction")?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        assert_eq!(parse_version("1").unwrap(), Version(vec![1]));
        assert_eq!(parse_version("1.2").unwrap(), Version(vec![1, 2]));
        assert_eq!(parse_version("1.2.345").unwrap(), Version(vec![1, 2, 345]));

        assert!(parse_version("1.2").unwrap() < parse_version("1.100").unwrap());
    }

    #[test]
    fn test_between() {
        assert!(check_between("1.4", "1.4", "1.4").is_ok());
        assert!(check_between("1.4", "1.4", "1.5").is_ok());
        assert!(check_between("1.4", "1.3", "1.4").is_ok());
        assert!(check_between("1.4", "1.3", "1.5").is_ok());

        assert!(check_between("1.4", "1.5", "1.5").is_err());
        assert!(check_between("1.4", "1.3", "1.3").is_err());
        assert!(check_between("1.4", "1.4.1", "1.5").is_err());
        assert!(check_between("1.4", "1", "1").is_err());
    }

    #[test]
    fn test_tx_from_pos_args() {
        // `merkle` is optional per the protocol, defaulting to false.
        let args: TxFromPosArgs = serde_json::from_str("[630000,68]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,false]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,true]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, true));

        // Malformed params are still rejected.
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,1]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,true,1]").is_err());
    }

    #[test]
    fn test_params_id_from_pos() {
        // Both arities are accepted by the method dispatcher.
        for params in ["[630000,68]", "[630000,68,true]"] {
            let parsed = Params::parse(
                "blockchain.transaction.id_from_pos",
                serde_json::from_str(params).unwrap(),
            );
            assert!(
                matches!(parsed, Ok(Params::TransactionFromPosition(_))),
                "failed to parse {params}"
            );
        }
    }

    #[test]
    fn test_requests() {
        assert!(matches!(
            parse_requests("foo"),
            Err(StandardError::ParseError)
        ));
        assert!(matches!(
            parse_requests(r"{}"),
            Err(StandardError::InvalidRequest)
        ));
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[]}"#).is_ok());
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[],"unrelated":42}"#).is_ok());
        assert!(parse_requests(r#" { "id" : 1 , "method" : "name" , "params" : [ ] } "#).is_ok());
    }
}
