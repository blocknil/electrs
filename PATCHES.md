# What this fork changes, and why

Base: **electrs 0.12.1** exactly as published on crates.io (`cargo install electrs
--version 0.12.1`), upstream commit `d0aa1c30b6f5285f01d89ff6c85e8a6046b226ee`.
`vendor/bindex` is **bindex 0.1.3**, also exactly as published, plus the changes described
below. Both are vendored so that a checkout of this repository builds the same code the
deployed binary runs, rather than depending on a patch someone applied by hand.

The 0.12.0 line carried the same code changes with `vendor/bindex` at 0.1.2: 0.12.1
changed only dependency versions and documentation, so the patches are the same and only
the vendored bindex version differs.

Two problems motivated the fork. Both are about the same address history path. A third
change (section 3) is about startup: when the Electrum port opens. A fourth (section 4) moves
the mempool reload off the loop that answers requests.

## 1. `index_lookup_limit` was dead code

`Config::index_lookup_limit` is parsed from the config file and then read **nowhere**: the
name appears only in `config.rs`. Its own help text claims it caps "the number of
transactions to lookup before server to get stuck", so setting it looks like protection
that is not there.

Without it, `blockchain.scripthash.get_history` on a large address walks the entire
history. Measured in production on a large address:

    index reads    859 MB
    RSS           1.05 GB
    threads       47, process alive and idle-looking
    effect        server.ping, headers.subscribe and estimatefee ALL time out;
                  every other client is starved until electrs is restarted

The process never crashes — it stops answering, which is why this presents as "some
addresses fail" rather than as a server that died.

**Change** (`src/tracker.rs`, `src/status.rs`): the value is threaded into the history
walk, and the walk decides on the index's *candidates* before it reads a single
transaction. It asks the index for at most `limit + 1` of them in one seek (`bindex`'s
`script_hash_page`, oldest first) and refuses if it gets more than `limit` back, so a
refused address costs about one page of index reads and no block reads at all. The
refusal is a normal JSON-RPC error, so a client can tell it apart from a timeout.

| | before | after |
|---|---|---|
| over-limit address | never returns; everyone starved | refused in ~1 ms on regtest, flat in `limit` |
| other clients during it | starved for minutes | no measurable wait |

The first version of this patch (0.12.0 line) counted entries *while walking them*: it
refused on the first entry past the limit, but only after reading and decoding `limit`
transaction bodies, so a refusal still cost 1.5-3.8 s in production and held up other
requests. The walk now stops at the limit instead. On regtest, with one address holding
5,000 confirmed entries and both binaries built from this tree on the same machine
(Bitcoin Core 32.1, local REST, `release`):

| `index_lookup_limit` | before (0.12.0 walk) | after |
|---|---|---|
| 200 | 13.9 ms (12.8-23.3 ms, n=5) | 0.9 ms |
| 2000 | 120 ms (117-122 ms, n=5) | 1.0 ms |
| `server.ping` during a refusal | up to 32.8 ms (limit 2000) | at most 1.5 ms (limit 200) |

The after column is flat in `limit`, which is the point: the cost is one page of index
reads, not one transaction body per entry. Five unit tests in `src/status.rs` pin the
budget (refusal at `limit + 1` with zero transactions read, a history of exactly the
limit, a limit of zero, paging without a limit, resuming from a txnum), and
`contrib/regtest_smoke.py` checks the same behaviour end to end against bitcoind
(`index_lookup_limit=5 refuses get_history`, `server answers after refusal`,
`index_lookup_limit=5 serves a small address`).

## 2. History had no pagination

Electrum has no paging: `get_history` returns the whole history or nothing. That leaves a
large address with only two bad options — an enormous response, or (with change 1) a flat
refusal. For a 2.9M-transaction address the first option is not survivable and the second
means the address cannot be browsed at all.

**Change**: a new method, additive and deliberately non-standard.

    blockchain.scripthash.get_history_paged

    params   [scripthash]
             [scripthash, cursor]
             [scripthash, cursor, limit]
             [scripthash, cursor, limit, newest_first]
             cursor        opaque u32; the `next_cursor` of the previous page
             limit         1..1000, default 100
             newest_first  default true
    result   {"entries": [{"tx_hash": "...", "height": 123}, ...],
              "next_cursor": 456,
              "more": true}

Why it is cheap: the script-hash index is keyed `(prefix ‖ txnum)` with `txnum`
big-endian, so lexicographic order is chronological order. A page is therefore a *seek*
plus `limit` body reads — cost independent of the size of the history — while
`locations_by_scripthash` collects every matching entry before the caller can use any of
them.

Two details that are not obvious:

- **Candidates must be post-filtered.** The index keys a script hash by its first **8
  bytes** only (`Prefix::LEN`), and bindex documents that lookups "require
  post-filtering". A page therefore re-checks each candidate: an output must pay the
  script, or an input must spend an output that does. The input side needs the prevout
  script, which a transaction does not carry, so it resolves the prevout through the
  index — and only when the output side did not already match, so a funding transaction
  costs no extra lookups.
- **The cursor advances over candidates, not over the entries kept.** A page whose
  candidates were all filtered out still moves the caller forward, so a prefix shared with
  another script cannot be paged forever.

`blockchain.scripthash.get_history` is untouched, so wallets are unaffected: they do not
know this method and cannot be broken by it.

## 3. The Electrum port opened before electrs could answer (infra#139)

Upstream binds `electrum_rpc_addr` first thing in `serve()`, before `Rpc::new`. `Rpc::new`
then waits for bitcoind: bindex's REST client retries 503 and refused connects for about
100 s while it opens the index, and `Daemon::connect` polls until bitcoind is out of
warm-up (RPC -28) and has every block it has headers for. After that the first sync
catches the index up. For all of that, one to three minutes at every bitcoind start,
electrs **accepts connections and answers nothing**: the requests queue until the main
loop runs.

Our Electrum gateway (nginx `stream` on the edge) puts two electrs behind one name, the
second as a backup. Like any passive TCP balancer, it fails over only on a refused or
timed-out connect. An accepted connection looks healthy, so during the wait wallets hung
on this electrs instead of moving to the other one.

**Change** (`src/server.rs`): the listener is bound once, in the main loop, after the first
sync has caught up *and* the mempool has been loaded from bitcoind, instead of before
`Rpc::new`. Until then a connect is refused, and the balancer moves the client to the other
electrs straight away. electrs 0.8 did the same: it
started its RPC server after the first index update (`RPC::start` in `run_server`). Upstream
has no issue or PR on it (searched 2026-12-02).

**The mempool** (Esra, 2026-12-02, from the review): after a restart bitcoind loads
`mempool.dat` for a while, and until it's done `getmempoolinfo` says `loaded: false` and
electrs's mempool sync skips (now in `MempoolSyncUpdate::poll`). Opening the port then would serve
wallets with no unconfirmed transactions. So `Mempool` now remembers whether a sync has loaded
bitcoind's mempool (`is_synced`: set after a successful sync, never cleared), and the port
also waits for that (`Tracker::mempool_ready`), unless `ignore_mempool` is set. While it
waits, the mempool is tried once per `wait_duration` (10 s by default), as before. A failing
`getmempoolinfo` or mempool poll keeps the port closed too, until a sync succeeds. So an
electrs whose mempool RPC fails for good stays out of the gateway (it fails closed, and wallets
use the other electrs) instead of serving an empty mempool.

Side effects, accepted by Esra on 2026-12-02:
- An address already in use is now reported after the first sync, not at start.
- With `sync_once` the port is never opened. The option's own help already says it doesn't
  start the Electrum server.
- With `disable_electrum_rpc`, nothing changes.

**Test:** `tests/listen_when_ready.rs` runs the binary against a fake bitcoind held in each
wait: in warm-up (REST 503, RPC -28); behind (`blocks` < `headers`); ready, but with the
first sync unable to finish (REST `headers` 503); and ready and synced (a chain of regtest's
genesis block), but with the mempool not loaded (`getmempoolinfo` `loaded: false`). In each, a
connect must be refused while electrs is waiting, and electrs must still be waiting
afterwards. All four fail on the unpatched code ("electrs accepted a connection"). The third
also fails if the port is bound straight after `Rpc::new`, and the fourth if the bind doesn't
wait for the mempool. Two more hold it with `getmempoolinfo` failing and with the mempool
poll failing: the port must stay closed. Two check the gate opens: once bitcoind is ready the
port opens and answers `server.version`, and with `--ignore-mempool` it does so while bitcoind's
mempool isn't loaded.
`contrib/regtest_smoke.py` covers the other half against a real bitcoind: it connects as
soon as electrs serves.

Not covered: a bitcoind that restarts while electrs keeps running. The port is already
open, so connects are accepted, and every request hangs while the sync blocks on bitcoind.
After about 100 s of retries (bindex's REST client) electrs exits with an error. Its unit
restarts it (`Restart=`), and from then on the fix applies: the port stays closed until
bitcoind is ready. So a bitcoind restart under a running electrs means up to about 100 s of
hanging clients (measured in the infra#139 review). Where electrs is restarted with bitcoind,
that case doesn't arise: chain's unit has `PartOf=bitcoind.service` (infra#133), and home's
gets it as a drop-in (infra#139, `home/electrs-bitcoind.conf` in blocknil/infra). One gap
remains on both boxes: after a bitcoind crash, the restart `PartOf=` passes on comes only when
bitcoind's own `Restart=` fires (`RestartSec=10`), so clients can hang for about 10 s first.

## 4. Every request waited for a mempool reload

Upstream's main loop syncs whenever its request queue is empty, so after practically every batch
of requests, and the next request waits for that. Half of a sync is the mempool: `getrawmempool`,
then the entries and bodies of new transactions. On a production-size mempool of 168,000
transactions the list alone is 11.8 MB and takes bitcoind 2.0-2.4 s. So every request took about
2 s, a `server.ping` (microseconds of work) like any other, and a wallet that makes 14 calls one
after the other waited half a minute.

**Change**: a thread fetches the update (`src/reload.rs`), and the main loop only applies it. The
split is that of upstream PR https://github.com/romanz/electrs/pull/970 (open since 2023), and so is
adding a broadcast transaction at once. What differs from it is marked (+) below.

- **Block sync stays on the main loop**, before every apply as well. With no new block it usually
  takes under a millisecond, since bitcoind answers it from the chain. It can still be held up by a
  reload, see "Not covered".
- **A connection of its own (+).** `Daemon` answers one call at a time. On a shared one,
  `estimatefee`, `get_merkle` or a broadcast would still wait for the whole reload.
- **When.** The triggers are upstream's: a batch of requests, a signal, or `wait_duration` without
  either. One reload runs at a time, and requests during it add up to one more. After a reload comes
  a pause (+) as long as the reload took, at most `wait_duration`. So bitcoind spends at most about
  half its time on reloads; before, one busy client kept it at them all the time. Only a new block
  skips the pause.
- **A reload and a block (+).** The list can be older or newer than the block. Newer: it lacks the
  block's transactions, and electrs may not have the block yet. So an update is applied only after
  a sync that found no more blocks, and no transaction is missing from both. (Upstream has that
  gap: the transaction disappeared until the next sync, up to `wait_duration`.) Older: it still has
  them. So a script hash's mempool entries skip what its confirmed ones have (`src/status.rs`), and
  no transaction is listed twice or goes back to unconfirmed.
- **A reload and a reorg (+).** A reorg makes the stale blocks' transactions unconfirmed again. They
  have left the mempool here, so until the next reload they would be in neither place, and a wallet
  would see them vanish. So on a reorg, and only then, the main loop reloads the mempool itself, as
  upstream does every time, and answers no request and sends no notification until that is applied.
  A reload running on the thread is not waited for, and its result is thrown away: its list may
  predate the reorg. This is the one case with two at a time. If the main loop's reload fails, one
  batch of requests is served before the next try, as upstream does, so for that time answers can
  lack those transactions, as upstream's do. Holding all answers back until it works would turn a
  bitcoind problem into a dead server. A reorg is noticed when the previous tip is gone from the
  chain, whatever the length of the new one. The main loop finishes this reload before it exits.
- **A client's own broadcast** (also `broadcast_package`) is added to the mempool as soon as
  bitcoind has accepted it, with its fee and size from `getmempoolentry`, before any further
  request is handled. What it replaces is removed with all descendants (+), as bitcoind did:
  otherwise a fee bump would show both versions and count both change outputs. A reload that was
  running meanwhile can't undo that: `apply_sync_update` skips what is there already and what
  conflicts with a broadcast (+).
- **Errors** in a reload are logged ("mempool sync failed", as before) and tried again at the next
  trigger. If the thread itself is gone (a panic), electrs exits, as it did when the main loop
  panicked, instead of serving a mempool that never changes.
- **Shutdown** doesn't wait for a running reload.

`server_loop_duration` has a new step, `mempool_reload`, and `sync` is now the blocks alone. The
new log and debug lines name no client, address or transaction.

Measured on regtest, both binaries built from this tree on the same machine, with a proxy that
makes `getrawmempool` take 2 s:

| median (max) | before | after |
|---|---|---|
| `server.ping` | 1.98 s (2.01 s, n=25) | 0.2 ms (1.8 ms, n=500) |
| 20 pings in one JSON batch | 1.97 s (1.99 s, n=10) | 0.3 ms (2.1 ms, n=100) |
| connect and 3 calls | 5.98 s (6.01 s, n=7) | 1.6 ms (5.9 ms, n=200) |
| wallet start: 14 round trips, 40 addresses | 28.1 s (28.1 s, n=2) | 11 ms (16 ms, n=100) |
| own broadcast, until the next `get_history` shows it | 4.05 s (4.14 s, n=10) | 84 ms (158 ms, n=10; nearly all of it `sendrawtransaction`) |
| foreign transaction, until its notification, another client pinging | 3.0 s (4.1 s, n=36) | 4.4 s (6.1 s, n=36) |
| the same on an idle server | 6.6 s (13.6 s, n=56) | 7.8 s (13.8 s, n=56) |
| reorg, one client: until its transaction is unconfirmed again | 2.0 s (2.1 s, n=5) | 2.0 s (2.2 s, n=5) |

On the idle server the two should be alike, 2-14 s, since the cycle is the same (a 2 s reload every
12 s). The difference is about 1.5 standard errors.

Wrong answers around a block, with one client asking for the history all the time and four others
pinging, 5 rounds each. "First version" is this patch without the reload for a reorg:

| | before | first version | after |
|---|---|---|---|
| reorg: the transaction is in neither place | 1 answer in 1 round, else none | for 2.0-2.9 s in all 5 | none |
| replaced by a transaction first seen in a block: both listed | 1 answer in 2 rounds, else none | for 2.0-3.2 s in all 5 | for 2.0-3.6 s in all 5 |

The main loop's own share of a reload was measured apart, on 168,000 synthetic transactions: 3 ms to
copy the txids at its start, 3 ms to apply 1,000 new and 1,000 removed ones at its end.

What clients can notice:
- Someone else's transaction appears later on a busy server, by the pause: at worst after three
  reload times instead of two. On an idle server nothing changes.
- **A replacement that electrs first sees in a block.** Until a reload that started after the block
  is applied, the replaced version stays listed as unconfirmed beside the confirmed one, and an
  address that both pay has both amounts in its balance (one confirmed, one unconfirmed). That
  lasts one to two reload times: 2-4 s with a 2 s reload. Before, a polling client got at most a
  single such answer, because the next one waited for the reload. It doesn't happen when electrs
  had the replacement in its mempool before the block.
- After a reorg every request waits for one reload, as every request did before.
- In a rare case an own transaction can drop out for one reload: bitcoind had evicted it, and the
  client broadcasts it again while a reload is running whose list was made before.
- With `sync_once`, electrs exits without loading the mempool first.

Not covered: requests can still stall for a moment while bitcoind builds the list, all of them, not
only those that need its mempool. Measured with a real mempool of 168,000 transactions in regtest,
where the list took 193 ms (median), and 10 new transactions a second: `server.ping` took 0.2 ms at
the median, 80 ms at p99 and 102 ms at most (n=1753; without new transactions at most 15 ms,
n=2005; before, 280 ms at the median). Another run, with a list of 244 ms, had a maximum of 133 ms.
Asked directly, bitcoind's REST headers took up to 155 ms under both loads together, and at most
4 ms under either alone. The likely cause, not proven: a transaction coming in holds bitcoind's
`cs_main` while it waits for the mempool lock, which the list holds, and the block sync after each
batch needs `cs_main`. Requests that use the mempool themselves (`transaction.broadcast`,
`transaction.get` of an unconfirmed transaction, `estimatefee`) wait for its lock directly, and all
clients with them, since the main loop makes these calls: a broadcast and the next `get_history`
took up to 190 ms there. Where the list takes seconds, expect stalls to grow with it. The proxy
shows none of this: it delays `getrawmempool` alone.

**Test:** `contrib/regtest_smoke.py` ends with electrs behind that proxy: latency (`server.ping`, and
calls that go to bitcoind), the pause, one reload at a time, an own broadcast, a fee bump and a
package during a reload, a foreign transaction's notification, a block during a reload (list older
and newer), a new block skipping the pause, failing reloads and the recovery, shutdown during a
reload, the port gate of section 3, `ignore_mempool` and `sync_once`. Reorgs run with other clients
busy (new chain longer, as long, shorter, 1 and 3 blocks deep, during a reload, with a failing
reload): the transaction must be in every answer. With requests always waiting in the queue, an own
broadcast must be in the next answer for a subscribed address, and a transaction being mined in
every answer. On the unpatched code the latency checks, the pause, the newer list, requests during
failing reloads and the quick shutdown fail, and most reorg checks, because it also notifies
subscribers of a history without the transaction. Unit tests cover the
schedule (`src/reload.rs`) and what a broadcast does to the mempool and to a running reload
(`src/mempool.rs`).

## Changes in `vendor/bindex`

    src/index/mod.rs   TxNum::{MAX, from_u32, to_u32}         (build a seek position)
    src/db.rs          DB::scan_by_script_hash_page           (limited, directional scan)
    src/chain.rs       IndexedChain::script_hash_page         (page of (txnum, height))
                       IndexedChain::location_by_txnum        (body lookup by position)
                       ScriptHashPageEntry                    (the entry type)

`scan_by_script_hash_page` is the same seek as the existing
`scan_by_script_hash`, with a direction and a `limit` that stops the RocksDB iterator
early. Change 1's walk uses it, so a refusal stops after `limit + 1` candidates instead
of collecting millions of `TxNum`s first.

## Building

    ./build.sh

or the same thing by hand:

    CXXFLAGS="-include cstdint" cargo build --locked --release

The flag is needed because the bundled RocksDB 9.10.0 does not `#include <cstdint>`
itself: libstdc++ up to GCC 14 pulled it in transitively, GCC 15 and newer do not, and
every translation unit fails with `'uint64_t' has not been declared`. Upstream documents
the same workaround in `doc/install.md` as of 0.12.1. `CXXFLAGS` must be exported rather
than passed inline, because cc-rs reads it per spawned compiler.

`Cargo.lock` is committed and kept in sync with the `[patch.crates-io]` entry, so
`--locked` builds work.

## Testing

    python3 contrib/regtest_smoke.py target/release/electrs

starts a throwaway Bitcoin Core 32.1 regtest node and that binary, and calls every Electrum
method our clients use, `blockchain.scripthash.get_history_paged` in every shape, and the
`index_lookup_limit` refusal, and the checks of section 4. Its expectations come from bitcoind (`getblock ... 3`), not from
electrs, so the two cannot agree on something wrong. Pass `--bitcoind-dir` if Core 32.1 is not
at `~/core-releases/32.1`.

    cargo test --locked

runs the unit tests and `tests/listen_when_ready.rs` (section 3), which needs no bitcoind.
