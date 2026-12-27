#!/usr/bin/env python3
"""Regtest smoke test: does this binary answer every Electrum method our clients call?

Starts a throwaway bitcoind 32.1 (regtest) and the electrs binary under test on a scratch
database, builds a history for one address (18 payments over 6 blocks, 6 spends, then one
unconfirmed payment), and calls every method the Blocknil wallet core, the push relay and
the Clearblock backend use -- plus ``blockchain.scripthash.get_history_paged`` in every
shape it accepts. It then restarts electrs with ``--index-lookup-limit`` at the boundary (a
history of exactly ``limit`` entries is SERVED) and one below it (the same history is
``limit + 1`` candidates and REFUSED), then at 5, and checks that each refusal is a plain
JSON-RPC error with code 1 and one exact message -- clients may match on it -- that the
server still answers ``server.ping`` afterwards, that a small address is still served,
that the paged method is not affected by the limit, and that one batch subscribing twice to
a refused address answers every item and leaves electrs running (romanz/electrs#1324).

Last, it runs electrs through a small local proxy that makes ``getrawmempool`` take 2 s, as on a
node with a large mempool, and checks that requests don't wait for it, and that what wallets see
stays right meanwhile (PATCHES.md, section 4). Then it lets clients stop reading, read slowly, or
send without reading, and checks that the others notice nothing (section 5).

Expectations are cross-checked against bitcoind itself (every block's transactions with
prevouts, ``getblock ... 3``), not against electrs' own other methods, so a change that
breaks both the paged and the unpaged history still fails here.

Nothing talks to a real server: a temporary datadir, a temporary electrs db, and ports that
are only used here (override with the SMOKE_* environment variables if they are taken).

Requires Bitcoin Core 32.1.0 and nothing else -- the REST endpoints electrs 0.12.1 uses for
block indexing got their final shape in 32.x, and a 32.1.x or 32.10 build is a different
release: the version is compared as a whole token, not as a prefix. Pass its ``bin``
directory with ``--bitcoind-dir``, or have the tarball unpacked at ``~/core-releases/32.1``
(the ops layout).

Usage:
    python3 contrib/regtest_smoke.py [--bitcoind-dir DIR] [--workdir DIR] [--keep] [BINARY]

``BINARY`` defaults to ``target/release/electrs`` next to this checkout. Exit status is 0
only if every check passed.
"""
import argparse
import glob
import hashlib
import http.client
import http.server
import json
import os
import re
import resource
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

results = []

# The exact Core release this binary's REST block reads were verified on. Whole token, so
# v32.1.7 and v32.10.0 (both of which contain "v32.1") are refused.
BITCOIND_VERSION = "v32.1.0"


def check(name, ok, detail=None):
    results.append((name, ok, detail))
    note = "" if detail is None else " :: " + str(detail)[:300]
    print(("PASS " if ok else "FAIL ") + name + note, flush=True)


def alive(proc, what):
    """Something this script started must still be running at this point.

    A refusal that kills the server, or a node that died mid-run, would otherwise leave the
    later checks passing against a different process (or failing for the wrong reason), and a
    "refused" check would pass even if the process died while refusing.
    """
    rc = proc.poll()
    check(f"{what} still running", rc is None, None if rc is None else f"exited rc={rc}")
    return rc is None


def refusal_message(limit):
    """The refusal src/status.rs raises, as the client sees it (electrum.rs: RpcError::BadRequest
    -> {"code": 1, "message": <error>}). Clients may match on it, so the checks below compare the
    whole string rather than looking for "error"."""
    return f"index_lookup_limit: script hash history has more than {limit} transactions; refusing to build it"


def refused(r, limit):
    """True only for that exact refusal: JSON-RPC error code 1 and the message above."""
    err = r.get("error") or {}
    return err.get("code") == 1 and err.get("message") == refusal_message(limit)


def env_port(name, default):
    return int(os.environ.get(name) or default)


class Node:
    """bitcoind + bitcoin-cli in one scratch datadir."""

    def __init__(self, bindir, datadir, rpc_port, p2p_port):
        self.bindir = bindir
        self.datadir = datadir
        self.rpc_port = rpc_port
        self.p2p_port = p2p_port

    def cli(self, *args, wallet=None):
        cmd = [os.path.join(self.bindir, "bitcoin-cli"), "-regtest",
               f"-datadir={self.datadir}", f"-rpcport={self.rpc_port}"]
        if wallet:
            cmd.append(f"-rpcwallet={wallet}")
        out = subprocess.run(cmd + [str(a) for a in args], capture_output=True, text=True)
        if out.returncode:
            raise RuntimeError(f"bitcoin-cli {args}: {out.stderr}")
        return out.stdout.strip()

    def start(self):
        self.proc = subprocess.Popen(
            [os.path.join(self.bindir, "bitcoind"), "-regtest", f"-datadir={self.datadir}",
             f"-rpcport={self.rpc_port}", f"-port={self.p2p_port}", "-server=1", "-rest=1",
             "-txindex=0", "-listen=0", "-fallbackfee=0.0002", "-printtoconsole=0"])
        for _ in range(60):
            try:
                self.cli("getblockchaininfo")
                return
            except Exception:
                time.sleep(0.5)
        raise RuntimeError("bitcoind did not come up")

    def stop(self):
        try:
            self.cli("stop")
            self.proc.wait(60)
        except Exception:
            self.proc.kill()


class Electrum:
    """One JSON-RPC connection. Subscription notifications are kept in ``notes``."""

    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=30)
        self.f = self.s.makefile("rb")
        self.id = 0
        self.notes = []

    def send(self, payload):
        self.s.sendall((json.dumps(payload) + "\n").encode())
        while True:
            msg = json.loads(self.f.readline())
            if isinstance(msg, dict) and "method" in msg and "id" not in msg:
                self.notes.append(msg)
                continue
            return msg

    def buffered(self):
        self.s.setblocking(False)
        try:
            return bool(self.f.peek(1))
        finally:
            self.s.settimeout(30)

    def listen(self, seconds, until=lambda msg: False):
        """Read notifications, sending nothing, until one is wanted or the time is up."""
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            # select doesn't see lines the file object has read already (two notifications can
            # arrive together), so look there first
            if self.buffered() or select.select([self.s], [], [], left)[0]:
                self.notes.append(json.loads(self.f.readline()))
                if until(self.notes[-1]):
                    return True
        return False

    def call(self, method, params=()):
        self.id += 1
        return self.send({"jsonrpc": "2.0", "id": self.id, "method": method,
                          "params": list(params)})

    def ok(self, method, params=()):
        r = self.call(method, params)
        if "error" in r and r["error"]:
            raise RuntimeError(f"{method}{list(params)}: {r['error']}")
        return r["result"]

    def close(self):
        self.s.close()


class SlowProxy:
    """Between electrs and bitcoind: makes getrawmempool take ``delay`` seconds, passes the rest on.

    ``snapshot`` says when bitcoind is asked for the list: "first" (then the answer is held back, so
    it's old by the time electrs has it) or "last". With ``fail`` the connection is dropped instead of
    an answer. Idle JSON-RPC connections are closed after a second, as bitcoind does after 30.

    ``hold_rest`` (an event) makes electrs's questions about blocks wait while it's cleared, so several
    changes of the chain look like one. ``rest_delay`` holds those answers back, so requests queue up
    in electrs meanwhile. ``before_list`` is called right before bitcoind is asked for the list.
    """

    def __init__(self, target_port, delay=2.0):
        self.delay, self.snapshot, self.fail = delay, "first", False
        self.lock = threading.Lock()
        self.running = self.most_running = self.started = self.finished = 0
        self.busy = 0.0  # seconds with a getrawmempool running
        self.hold_rest, self.rest_delay, self.before_list = threading.Event(), 0, None
        self.hold_rest.set()
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def setup(self):
                super().setup()
                # one connection to bitcoind per connection from electrs, so a test that polls
                # fast doesn't use up the local ports
                self.up = http.client.HTTPConnection("127.0.0.1", target_port, timeout=60)

            def finish(self):
                self.up.close()
                super().finish()

            def do_GET(self):
                proxy.hold_rest.wait(30)
                self.forward()

            def do_POST(self):
                self.connection.settimeout(1)
                body = self.rfile.read(int(self.headers["Content-Length"]))
                request = json.loads(body)
                if isinstance(request, dict) and request["method"] == "getrawmempool":
                    proxy.slow(lambda: self.forward(body))
                else:
                    self.forward(body)

            def forward(self, body=None):
                """Ask bitcoind and pass its answer on (getrawmempool: when the caller says so)."""
                headers = {k: self.headers[k] for k in ("Authorization", "Content-Type")
                           if self.headers[k]}
                try:
                    self.up.request(self.command, self.path, body, headers)
                    resp = self.up.getresponse()
                except (http.client.HTTPException, OSError):  # bitcoind closed it, idle for 30 s
                    self.up.close()
                    self.up.request(self.command, self.path, body, headers)
                    resp = self.up.getresponse()
                data = resp.read()
                answer = (f"HTTP/1.1 {resp.status} X\r\nContent-Length: {len(data)}\r\n\r\n"
                          .encode() + data)

                def send():
                    if proxy.fail and body is not None:
                        self.close_connection = True
                    else:
                        self.wfile.write(answer)
                if body is None:
                    time.sleep(proxy.rest_delay)
                if body is None or b'"getrawmempool"' not in body:
                    self.wfile.write(answer)
                return send

            def log_message(self, *args):
                pass

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, request, client_address):
                pass  # electrs was stopped mid-call

        self.server = Server(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def slow(self, ask):
        begin = time.monotonic()
        with self.lock:
            self.running += 1
            self.started += 1
            self.most_running = max(self.most_running, self.running)
        try:
            if self.snapshot == "first":
                send = ask()
                time.sleep(self.delay)
            else:
                time.sleep(self.delay)
                if self.before_list:
                    self.before_list()
                send = ask()
        finally:
            with self.lock:
                self.running -= 1
                self.finished += 1
                self.busy += time.monotonic() - begin
        send()

    def wait_started(self, timeout=30):
        """Until a getrawmempool that starts after this call is running, 0.2 s in."""
        return self._wait("started", timeout) and time.sleep(0.2) is None

    def wait_finished(self, timeout=30):
        return self._wait("finished", timeout)

    def _wait(self, counter, timeout):
        before, end = getattr(self, counter), time.monotonic() + timeout
        while getattr(self, counter) == before:
            if time.monotonic() > end:
                return False
            time.sleep(0.01)
        return True

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def timed(func):
    begin = time.monotonic()
    result = func()
    return time.monotonic() - begin, result


def background_reload_checks(node, start_electrs, e_port, electrs_log, mine):
    """getrawmempool takes 2 s: requests must not wait for it, and wallets must not see the seams.

    ``FAST`` is far below the 2 s that every request took before, and far above what the requests
    take (a few ms), so a loaded machine doesn't fail it.
    """
    FAST = 0.5
    WAIT = 3  # --wait-duration-secs
    cli = node.cli
    proxy = SlowProxy(node.rpc_port)
    options = ("--wait-duration-secs", str(WAIT))
    log_start = os.path.getsize(electrs_log)
    private = []  # must not show up in the log

    def new_address(wallet="miner"):
        addr = cli("getnewaddress", "", "bech32", wallet=wallet)
        sh = scripthash(json.loads(cli("getaddressinfo", addr, wallet=wallet))["scriptPubKey"])
        private.append(sh)
        return addr, sh

    def signed_payment(addr, amount, fee_rate=5, inputs=()):
        """A signed transaction that bitcoind hasn't seen."""
        raw = cli("createrawtransaction", json.dumps(list(inputs)), json.dumps({addr: amount}),
                  wallet="miner")
        funded = json.loads(cli("fundrawtransaction", raw,
                                json.dumps({"fee_rate": fee_rate, "replaceable": True}),
                                wallet="miner"))["hex"]
        return json.loads(cli("signrawtransactionwithwallet", funded, wallet="miner"))["hex"]

    def heights(c, sh, txid):
        """The heights ``txid`` is listed with (one, unless something is wrong)."""
        return [h["height"] for h in c.ok("blockchain.scripthash.get_history", [sh])
                if h["tx_hash"] == txid]

    def watch(c, sh, txid, seconds):
        """Poll the history. Returns each different answer once, in order."""
        seen, end = [], time.monotonic() + seconds
        while time.monotonic() < end:
            now = heights(c, sh, txid)
            if not seen or seen[-1] != now:
                seen.append(now)
            time.sleep(0.02)
        return seen

    def eventually(func, seconds):
        begin = time.monotonic()
        while time.monotonic() - begin < seconds:
            if func():
                return time.monotonic() - begin
            time.sleep(0.02)
        return None

    electrs = None
    try:
        # the port gate (section 3): closed until the first load is done, not just started
        gate = []

        def probe():
            if proxy.wait_started():
                try:
                    socket.create_connection(("127.0.0.1", e_port), timeout=2).close()
                    gate.append("accepted")
                except ConnectionRefusedError:
                    gate.append("refused")
        prober = threading.Thread(target=probe)
        prober.start()
        time.sleep(0.1)
        electrs, c = start_electrs(*options, daemon_port=proxy.port)
        prober.join()
        check("slow mempool: port closed during the first load", gate == ["refused"], gate)

        # --- latency ---
        pings, during, end = [], 0, time.monotonic() + 10
        started, busy = proxy.started, proxy.busy
        while time.monotonic() < end:
            running = proxy.running
            pings.append(timed(lambda: c.ok("server.ping"))[0])
            during += running and proxy.running
            time.sleep(0.02)
        check("slow mempool: every server.ping is fast", max(pings) < FAST and during > 0,
              f"n={len(pings)} during a reload={during} max={max(pings) * 1000:.1f} ms")
        check("slow mempool: bitcoind isn't kept busy, and the mempool is still reloaded",
              2 <= proxy.started - started and proxy.busy - busy < 7,
              f"{proxy.started - started} reloads, {proxy.busy - busy:.1f} s of 10")

        # these ask bitcoind themselves, so they also need a connection of their own
        height = int(cli("getblockcount"))
        coinbase = json.loads(cli("getblock", cli("getblockhash", height)))["tx"][0]
        for method, params in (("blockchain.estimatefee", [6]), ("blockchain.relayfee", []),
                               ("blockchain.transaction.get_merkle", [coinbase, height])):
            c.ok("server.ping")
            proxy.wait_started()
            took, _ = timed(lambda: c.ok(method, params))
            check(f"slow mempool: {method} during a reload is fast", took < FAST,
                  f"{took * 1000:.1f} ms")

        # --- a wallet's own transaction ---
        addr, sh = new_address()
        c.ok("blockchain.scripthash.subscribe", [sh])
        c.ok("server.ping")
        proxy.wait_started()  # its list will not have the transaction
        tx = signed_payment(addr, 0.01)
        c.notes.clear()
        took, txid = timed(lambda: c.ok("blockchain.transaction.broadcast", [tx]))
        private.append(txid)
        took2, listed = timed(lambda: heights(c, sh, txid))
        check("slow mempool: the next request shows the own broadcast",
              listed == [0] and took + took2 < FAST, f"{listed} {(took + took2) * 1000:.1f} ms")
        seen = watch(c, sh, txid, 7)
        check("slow mempool: the own broadcast stays, listed once", seen == [[0]], seen)
        check("slow mempool: one notification for the own broadcast",
              [n["params"][0] for n in c.notes].count(sh) == 1, len(c.notes))
        fee = c.ok("blockchain.scripthash.get_history", [sh])[0].get("fee")
        want = json.loads(cli("getmempoolentry", txid))["fees"]["base"]
        check("slow mempool: the own broadcast has its fee", fee == round(want * 1e8), fee)

        # broadcast again: accepted, and still listed once
        c.ok("blockchain.transaction.broadcast", [tx])
        check("slow mempool: broadcast twice, listed once", heights(c, sh, txid) == [0])

        # its fee bump: the replaced version must not be counted beside it
        spent = [{"txid": i["txid"], "vout": i["vout"]}
                 for i in json.loads(cli("decoderawtransaction", tx))["vin"]]
        bump = signed_payment(addr, 0.01, fee_rate=50, inputs=spent)
        c.ok("server.ping")
        proxy.wait_started()
        bumped = c.ok("blockchain.transaction.broadcast", [bump])
        private.append(bumped)
        seen, end = [], time.monotonic() + 7
        while time.monotonic() < end:
            now = ([h["tx_hash"] for h in c.ok("blockchain.scripthash.get_history", [sh])],
                   c.ok("blockchain.scripthash.get_balance", [sh])["unconfirmed"])
            if now not in seen:
                seen.append(now)
            time.sleep(0.02)
        check("slow mempool: a fee bump replaces the first version at once",
              seen == [([bumped], 1_000_000)], seen)

        # broadcast during a reload whose list does have it: it's here already when that arrives
        proxy.snapshot = "last"
        proxy.wait_finished()
        c.ok("server.ping")
        proxy.wait_started()
        addr3, sh3 = new_address()
        txid = c.ok("blockchain.transaction.broadcast", [signed_payment(addr3, 0.01)])
        private.append(txid)
        seen = watch(c, sh3, txid, 4)
        check("slow mempool: a reload that brings the own broadcast too", seen == [[0]], seen)
        alive(electrs, "electrs after it")
        proxy.snapshot = "first"
        proxy.wait_finished()

        # a package: parent and child, both unknown to bitcoind
        addr2, sh2 = new_address()
        parent = signed_payment(addr2, 0.02)
        decoded = json.loads(cli("decoderawtransaction", parent))
        spk = json.loads(cli("getaddressinfo", addr2, wallet="miner"))["scriptPubKey"]
        vout = next(o["n"] for o in decoded["vout"] if o["scriptPubKey"]["hex"] == spk)
        child = cli("createrawtransaction", json.dumps([{"txid": decoded["txid"], "vout": vout}]),
                    json.dumps({addr2: 0.019}), wallet="miner")
        child = json.loads(cli("signrawtransactionwithwallet", child, json.dumps(
            [{"txid": decoded["txid"], "vout": vout, "scriptPubKey": spk, "amount": 0.02}]),
            wallet="miner"))["hex"]
        child_txid = json.loads(cli("decoderawtransaction", child))["txid"]
        private.extend([decoded["txid"], child_txid])
        c.ok("server.ping")
        proxy.wait_started()
        r = c.ok("blockchain.transaction.broadcast_package", [[parent, child]])
        listed = {h["tx_hash"]: h["height"]
                  for h in c.ok("blockchain.scripthash.get_history", [sh2])}
        check("slow mempool: the next request shows a broadcast package",
              r == {"success": True} and listed == {decoded["txid"]: 0, child_txid: -1},
              f"{r} {listed}")

        # --- someone else's transaction, with no request from the client ---
        addr, sh = new_address()
        c.ok("blockchain.scripthash.subscribe", [sh])
        time.sleep(0.5)
        c.notes.clear()
        txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
        private.append(txid)
        took, noted = timed(lambda: c.listen(20, lambda n: n["params"][0] == sh))
        check("slow mempool: notified of a foreign transaction without asking", noted,
              f"{took:.1f} s")
        check("slow mempool: and it's listed", heights(c, sh, txid) == [0])

        # --- a block arrives during a reload ---
        # The list is older than the block, so it still has the transaction.
        c.ok("server.ping")
        proxy.wait_started()
        cli("generatetoaddress", 1, mine)
        height = int(cli("getblockcount"))
        seen = watch(c, sh, txid, 7)
        check("slow mempool: a block during a reload: unconfirmed, then confirmed, listed once",
              seen in ([[0], [height]], [[height]]), seen)

        # The list is newer than the block, which electrs hasn't seen: the transaction is in
        # neither. The client only listens, since a request would make electrs look for blocks.
        addr, sh = new_address()
        c.ok("blockchain.scripthash.subscribe", [sh])
        txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
        private.append(txid)
        c.listen(20, lambda n: n["params"][0] == sh)
        proxy.snapshot = "last"
        proxy.wait_finished()  # the running one, if any
        proxy.wait_started()
        c.notes.clear()
        cli("generatetoaddress", 1, mine)
        height = int(cli("getblockcount"))
        c.listen(7)
        statuses = [n["params"][1] for n in c.notes if n["params"][0] == sh]
        confirmed = hashlib.sha256(f"{txid}:{height}:".encode()).hexdigest()
        check("slow mempool: a transaction isn't missing between mempool and block",
              statuses == [confirmed], statuses)
        proxy.snapshot = "first"

        check("slow mempool: never two reloads at a time", proxy.most_running == 1)

        # --- reorgs: the block's transactions are unconfirmed again ---
        # Other clients keep electrs busy. The transaction must be in every answer, exactly once.
        def reorg(depth, new_blocks, during_reload=False):
            addr, sh = new_address()
            sub = Electrum(e_port)
            sub.ok("blockchain.scripthash.subscribe", [sh])
            txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
            private.append(txid)
            eventually(lambda: heights(c, sh, txid) == [0], 15)
            if during_reload:
                # A reload that knows the transaction, with a list from after its block: it would
                # remove it. The block makes one start at once.
                proxy.wait_finished()
            old = int(cli("getblockcount"))
            cli("generatetoaddress", depth, mine)
            if during_reload:
                proxy.wait_started()
            eventually(lambda: heights(c, sh, txid) == [old + 1], 15)
            if not during_reload:
                time.sleep(4.5)  # the mempool here has forgotten it
            sub.ok("server.ping")
            sub.notes.clear()

            def change():
                proxy.hold_rest.clear()
                cli("invalidateblock", cli("getblockhash", old + 1))
                for _ in range(new_blocks):
                    cli("generateblock", mine, "[]")
                proxy.hold_rest.set()
            changer = threading.Thread(target=change)
            changer.start()
            seen = watch(c, sh, txid, 8)
            changer.join()
            sub.listen(0.5)
            statuses = [n["params"][1] for n in sub.notes if n["params"][0] == sh]
            sub.close()
            cli("generatetoaddress", 1, mine)
            unconfirmed = hashlib.sha256(f"{txid}:0:".encode()).hexdigest()
            # the first answer can be from after the reorg already
            ok = seen in ([[old + 1], [0]], [[0]]) and statuses == [unconfirmed]
            return ok, (seen, statuses)

        busy_stop = threading.Event()

        def busy():
            x = Electrum(e_port)
            while not busy_stop.is_set():
                x.ok("server.ping")
                time.sleep(0.03)
            x.close()
        others = [threading.Thread(target=busy) for _ in range(4)]
        for t in others:
            t.start()
        for name, args in (("longer", (1, 2)), ("as long", (1, 1)), ("shorter", (1, 0)),
                           ("longer, 3 blocks deep", (3, 4)), ("shorter, 3 blocks deep", (3, 1)),
                           ("longer, during a reload", (1, 2, True))):
            ok, detail = reorg(*args)
            check(f"slow mempool: reorg, new chain {name}: the transaction is in every answer", ok,
                  detail)

        # The reload after a reorg fails: requests are answered between the tries (as slowly as
        # upstream answered every one), and it's right as soon as a try works.
        proxy.delay = 0.3
        addr, sh = new_address()
        txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
        private.append(txid)
        cli("generatetoaddress", 1, mine)
        height = int(cli("getblockcount"))
        eventually(lambda: heights(c, sh, txid) == [height], 15)
        time.sleep(1)
        proxy.fail = True
        cli("invalidateblock", cli("getblockhash", height))
        cli("generateblock", mine, "[]")
        slowest, end = 0, time.monotonic() + 1
        while time.monotonic() < end:
            slowest = max(slowest, timed(lambda: c.ok("server.ping"))[0])
        proxy.most_running, end = 0, time.monotonic() + 3  # the one from before the reorg is done
        while time.monotonic() < end:
            slowest = max(slowest, timed(lambda: c.ok("server.ping"))[0])
        check("slow mempool: and only the main loop tries", proxy.most_running == 1)
        tries = proxy.started
        c.ok("server.ping")
        c.ok("server.ping")
        check("slow mempool: requests are answered while the reload after a reorg fails",
              slowest < 2 and proxy.started > tries, f"max={slowest * 1000:.0f} ms")
        proxy.fail = False
        c.ok("server.ping")  # may have been let in before the first try that works
        check("slow mempool: the next answer after it works is right", heights(c, sh, txid) == [0])
        seen = watch(c, sh, txid, 2)
        check("slow mempool: and stays right", seen == [[0]], seen)
        pings = [timed(lambda: c.ok("server.ping"))[0] for _ in range(20)]
        check("slow mempool: requests are fast again after the reorgs", max(pings) < 0.2,
              f"max={max(pings) * 1000:.1f} ms")
        busy_stop.set()
        for t in others:
            t.join()
        proxy.delay = 2.0
        # A reorg doesn't wait for a reload that is running on the other thread: two at a time, here
        # only. Below it's strict again.
        check("slow mempool: a reorg's own reload is the only second one", proxy.most_running <= 2)
        proxy.wait_finished()
        time.sleep(0.1)
        proxy.most_running = 0

        # --- a new block doesn't wait for the pause ---
        proxy.wait_finished()
        cli("generatetoaddress", 1, mine)
        os.kill(electrs.pid, signal.SIGUSR1)  # look for blocks now
        took, _ = timed(proxy.wait_started)
        check("slow mempool: a new block starts a reload at once", took < 1, f"{took - 0.2:.2f} s")

        # --- the queue is never empty: what happens between two requests must not show ---
        # Each connection has 20 requests waiting, and each look for blocks takes 0.2 s.
        def flood():
            with socket.create_connection(("127.0.0.1", e_port)) as s:
                f = s.makefile("rb")
                line = b'{"jsonrpc":"2.0","id":1,"method":"server.ping","params":[]}\n'
                s.sendall(line * 20)
                while not flood_stop.is_set():
                    f.readline()
                    s.sendall(line)
        flood_stop = threading.Event()
        proxy.delay, proxy.snapshot = 0.3, "last"
        others = [threading.Thread(target=flood) for _ in range(6)]
        for t in others:
            t.start()
        missed = 0
        for _ in range(10):
            addr, sh = new_address()
            c.ok("blockchain.scripthash.subscribe", [sh])
            c.ok("blockchain.transaction.broadcast", [signed_payment(addr, 0.01)])
            missed += c.ok("blockchain.scripthash.get_history", [sh]) == []
        check("busy server: a subscribed address shows the own broadcast in the next request",
              missed == 0, f"missing {missed} of 10 times")

        # A block right before the list: the list lacks its transaction, and the look for blocks that
        # is under way doesn't find it. (Not subscribed, so each answer is made from scratch.)
        def mine_once():
            proxy.before_list = None
            cli("generatetoaddress", 1, mine)
            mined.set()
        proxy.rest_delay = 0.2
        missed = 0
        for _ in range(10):
            addr, sh = new_address()
            txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
            private.append(txid)
            eventually(lambda: heights(c, sh, txid) == [0], 15)
            mined = threading.Event()
            proxy.before_list = mine_once
            mined.wait(15)
            missed += [] in watch(c, sh, txid, 1)
        check("busy server: a transaction isn't missing between mempool and block", missed == 0,
              f"missing in {missed} of 10 rounds")

        # The same for the reload after a reorg: a new block confirms the transaction again, right
        # before the list.
        missed = 0
        for _ in range(5):
            addr, sh = new_address()
            txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
            private.append(txid)
            cli("generatetoaddress", 1, mine)
            height = int(cli("getblockcount"))
            eventually(lambda: heights(c, sh, txid) == [height], 15)
            time.sleep(2)  # the mempool here has forgotten it
            proxy.hold_rest.clear()
            time.sleep(1)  # a reload on the other thread is done, and none starts
            cli("invalidateblock", cli("getblockhash", height))
            mined = threading.Event()
            proxy.before_list = mine_once
            proxy.hold_rest.set()
            seen = watch(c, sh, txid, 3)
            missed += not mined.is_set() or [] in seen or seen[-1] != [height]
        check("busy server: nor when a block comes during the reload after a reorg", missed == 0,
              f"missing in {missed} of 5 rounds")
        flood_stop.set()
        for t in others:
            t.join()
        proxy.delay, proxy.snapshot, proxy.rest_delay = 2.0, "first", 0

        # --- bitcoind fails during a reload, then recovers ---
        c.ok("server.ping")
        proxy.wait_started()
        proxy.fail = True
        proxy.wait_finished()
        addr, sh = new_address()
        c.ok("blockchain.scripthash.subscribe", [sh])
        txid = cli("sendtoaddress", addr, "0.1", wallet="miner")
        private.append(txid)
        pings, end = [], time.monotonic() + 6
        while time.monotonic() < end:
            pings.append(timed(lambda: c.ok("server.ping"))[0])
            time.sleep(0.02)
        check("slow mempool: requests are fast while reloads fail", max(pings) < FAST,
              f"max={max(pings) * 1000:.1f} ms")
        alive(electrs, "electrs with failing reloads")
        with open(electrs_log) as f:
            f.seek(log_start)
            check("slow mempool: a failed reload is logged", "mempool sync failed" in f.read())
        proxy.fail = False
        took = eventually(lambda: heights(c, sh, txid) == [0], 15)
        check("slow mempool: and the mempool is right again after it", took is not None,
              took and f"{took:.1f} s")

        check("slow mempool: never two reloads at a time", proxy.most_running == 1)

        # --- shutdown during a reload ---
        c.ok("server.ping")
        proxy.wait_started()
        electrs.terminate()
        took, rc = timed(lambda: electrs.wait(30))
        check("slow mempool: a clean exit during a reload, without waiting for it",
              rc == 0 and took < 1, f"rc={rc} {took:.2f} s")
        c.close()

        with open(electrs_log) as f:
            f.seek(log_start)
            text = f.read()
        check("slow mempool: no address or txid of a client in the log",
              not any(p in text for p in private))

        # --- ignore_mempool: nothing is loaded, and an own broadcast isn't shown either ---
        started = proxy.started
        electrs, c = start_electrs(*options, "--ignore-mempool", daemon_port=proxy.port)
        addr, sh = new_address()
        c.ok("blockchain.scripthash.subscribe", [sh])
        c.ok("blockchain.transaction.broadcast", [signed_payment(addr, 0.01)])
        time.sleep(WAIT + 1)
        check("ignore_mempool: no reload, only confirmed transactions",
              proxy.started == started
              and c.ok("blockchain.scripthash.get_history", [sh]) == [])
        c.close()
        electrs.terminate()
        electrs.wait(30)
    finally:
        proxy.close()
        if electrs and electrs.poll() is None:
            electrs.kill()
            electrs.wait(30)


class RawClient:
    """A connection that is read only when told to, with a small receive buffer."""

    def __init__(self, port):
        self.s = socket.socket()
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
        self.s.connect(("127.0.0.1", port))

    def request(self, *payloads):
        self.s.sendall(b"".join(json.dumps(p).encode() + b"\n" for p in payloads))

    def read(self, size):
        return self.s.recv(size)

    def reset(self):
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.s.close()


def large_request(n=100_000):
    """One line whose answer is about 63 bytes times n: far more than the socket buffers hold."""
    return [{"jsonrpc": "2.0", "id": i, "method": "server.version", "params": ["t", "1.4"]}
            for i in range(n)]


def slow_client_checks(node, start_electrs, e_port, electrs_log, mine):
    """A client that doesn't read its answers must cost the others nothing (PATCHES.md, section 5)."""
    cli = node.cli
    log_start = os.path.getsize(electrs_log)
    electrs, c = start_electrs("--wait-duration-secs", "2")
    c.close()

    def rss():
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(electrs.pid)], capture_output=True)
        return int(out.stdout) // 1024  # MB

    def others(name):
        """Another client gets fast answers, a new block, and a notification of a transaction."""
        detail, x = "", None
        try:
            x = Electrum(e_port)
            x.s.settimeout(5)
            height = x.ok("blockchain.headers.subscribe")["height"]
            addr = cli("getnewaddress", "", "bech32", wallet="miner")
            sh = scripthash(json.loads(cli("getaddressinfo", addr,
                                           wallet="miner"))["scriptPubKey"])
            x.ok("blockchain.scripthash.subscribe", [sh])
            pings = []
            for _ in range(100):
                pings.append(timed(lambda: x.ok("server.ping"))[0])
                time.sleep(0.01)
            cli("generatetoaddress", 1, mine)
            block = x.listen(6, lambda n: n["method"] == "blockchain.headers.subscribe"
                             and n["params"][0]["height"] == height + 1)
            cli("sendtoaddress", addr, "0.01", wallet="miner")
            tx = x.listen(8, lambda n: n["params"][0] == sh)
            ok = max(pings) < 0.2 and block and tx
            detail = f"ping max={max(pings) * 1000:.1f} ms, block {block}, transaction {tx}"
        except (OSError, ValueError) as e:
            ok, detail = False, f"no answer: {e!r}"
        finally:
            if x:
                x.close()
        check(f"slow clients: {name}: others are served", ok, detail)
        return ok

    def exactly(data, n):
        """The answer to large_request(n), whole and in order."""
        return [a["id"] for a in json.loads(data)] == list(range(n))

    try:
        others("none")
        base = rss()

        # one that stops reading, with the connection open
        stuck = [RawClient(e_port)]
        stuck[0].request(large_request())
        time.sleep(1)
        good = others("one stopped reading")
        if not good:
            stuck.pop().reset()  # so the rest can run

        # one that reads a few bytes at a time
        drip_stop = threading.Event()
        dripper = RawClient(e_port)
        dripper.request(large_request())

        def drip():
            while not drip_stop.is_set():
                dripper.read(10)
                time.sleep(0.05)
        thread = threading.Thread(target=drip)
        thread.start()
        time.sleep(1)
        others("one reads 200 bytes a second")
        drip_stop.set()
        thread.join()
        dripper.reset()

        # twenty that stop reading
        many = [RawClient(e_port) for _ in range(20)]
        for x in many:
            x.request(large_request())
        time.sleep(3)
        others("twenty stopped reading")
        most = 0
        for _ in range(5):
            for x in many:
                x.s.settimeout(30)
                x.read(1)  # it has been answered
            most = max(most, rss())
            for x in many:
                x.reset()
            many = [RawClient(e_port) for _ in range(20)]
            for x in many:
                x.request(large_request())
        for x in many:
            x.reset()
        # Mostly what 20 at once leave behind in the allocator. Answers that were kept would add
        # 130 MB with each round.
        check("slow clients: memory doesn't grow with 100 clients that don't read, 20 at a time",
              most < 1000, f"{base} MB before, at most {most} MB")

        # slow but honest: the whole answer, in order. Half-closed, as a one-shot client does.
        slow = RawClient(e_port)
        slow.request(large_request())
        slow.s.shutdown(socket.SHUT_WR)
        data, begin_slow = b"", time.monotonic()
        while chunk := slow.read(1 << 16):
            data += chunk
            time.sleep(len(chunk) / 1_000_000)  # 1 MB/s
        took = time.monotonic() - begin_slow
        slow.s.close()
        check("slow clients: a slow reader gets its whole answer", exactly(data, 100_000),
              f"{len(data)} bytes in {took:.1f} s")

        # behind while a block and a transaction come: told once it has caught up
        behind = Electrum(e_port)
        addr = cli("getnewaddress", "", "bech32", wallet="miner")
        sh = scripthash(json.loads(cli("getaddressinfo", addr, wallet="miner"))["scriptPubKey"])
        behind.ok("blockchain.scripthash.subscribe", [sh])
        behind.ok("blockchain.headers.subscribe")
        behind.s.sendall(json.dumps(large_request()).encode() + b"\n")
        time.sleep(1)
        cli("sendtoaddress", addr, "0.01", wallet="miner")
        time.sleep(4)  # it's seen before the block, but not told
        cli("generatetoaddress", 1, mine)
        height = int(cli("getblockcount"))
        time.sleep(4)
        answer = behind.f.readline()
        heights, statuses = [], []

        def told(n):
            if n["method"] == "blockchain.headers.subscribe":
                heights.append(n["params"][0]["height"])
            else:
                statuses.append(n["params"][1])
            return heights[-1:] == [height] and statuses
        ok = behind.listen(8, told)
        now = [h["height"] for h in behind.ok("blockchain.scripthash.get_history", [sh])]
        behind.close()
        check("slow clients: one that was behind gets its answer, then what it missed",
              exactly(answer, 100_000) and ok and now == [height] and len(statuses) == 1,
              f"{heights} {len(statuses)}")

        # many requests at once, answers of very different sizes: in the order of the requests
        pipe = Electrum(e_port)
        n = 5000
        for i in range(n):
            method, params = [("server.ping", []), ("blockchain.block.headers", [0, 2016]),
                              ("server.features", [])][i % 3]
            line = json.dumps({"jsonrpc": "2.0", "id": i, "method": method, "params": params})
            pipe.s.sendall(line.encode() + b"\n")
        time.sleep(3)  # reads nothing meanwhile: the answers are about 40 MB
        ids = [json.loads(pipe.f.readline())["id"] for _ in range(n)]
        pipe.close()
        check(f"slow clients: {n} requests at once are answered in order", ids == list(range(n)))

        # requests without end, reading nothing: its own socket stops it
        endless = RawClient(e_port)
        endless.s.settimeout(1)
        before, sent = rss(), 0
        line = json.dumps({"id": 1, "method": "blockchain.block.headers",
                           "params": [0, 2016]}).encode() + b"\n"
        try:
            while sent < 50_000_000:
                sent += endless.s.send(line * 100)
        except TimeoutError:
            pass
        grown = rss() - before
        check("slow clients: requests without end are not read without end",
              sent < 10_000_000 and grown < 100, f"{sent} bytes sent, {grown} MB more")
        others("one sends without end")
        endless.reset()

        # bytes that aren't text (TLS on this port): closed, not kept until something is sent
        tls = RawClient(e_port)
        tls.s.sendall(b"\x16\x03\x01\xff\xfe\n")
        tls.s.settimeout(3)
        try:
            closed = tls.read(1) == b""
        except OSError as e:
            closed = isinstance(e, ConnectionError)
        check("slow clients: a connection that isn't Electrum is closed", closed)
        tls.s.close()

        # what a client asked for and got isn't in the log, also when it's dropped or asks wrongly
        addr = cli("getnewaddress", "", "bech32", wallet="miner")
        sh = scripthash(json.loads(cli("getaddressinfo", addr, wallet="miner"))["scriptPubKey"])
        txid = cli("sendtoaddress", addr, "0.01", wallet="miner")
        x = Electrum(e_port)
        for _ in range(100):
            if x.ok("blockchain.scripthash.get_history", [sh]):
                break
            time.sleep(0.1)
        dropped = RawClient(e_port)
        dropped.request([{"jsonrpc": "2.0", "id": i, "method": "blockchain.scripthash.get_history",
                          "params": [sh]} for i in range(50_000)])
        time.sleep(1)
        dropped.reset()
        height = x.ok("blockchain.headers.subscribe")["height"]
        errors = [x.call("blockchain.scripthash.get_history", [sh, 1, 2]),
                  x.call("blockchain.transaction.get_merkle", [txid, height]),
                  x.send({"wrong": [sh, txid]})]
        x.s.sendall(f'{{"broken {sh} {txid}\n'.encode())
        errors.append(json.loads(x.f.readline()))
        x.close()
        time.sleep(1)
        with open(electrs_log) as f:
            f.seek(log_start)
            text = f.read()
        check("slow clients: no script hash or txid in the log after errors and a dropped client",
              all(e.get("error") for e in errors) and "disconnected" in text
              and sh not in text and txid not in text and max(map(len, text.split("\n"))) < 2000,
              f"longest line: {max(map(len, text.split(chr(10))))}")

        # as many clients as it has file handles for, and more: it serves again when they leave
        for x in stuck:
            x.reset()
        stuck = []
        electrs.terminate()
        electrs.wait(10)
        limits = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (120, limits[1]))  # electrs inherits it
        try:
            electrs, c = start_electrs("--wait-duration-secs", "2")
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, limits)
        c.close()
        crowd = []
        try:
            for _ in range(150):
                crowd.append(socket.create_connection(("127.0.0.1", e_port), timeout=5))
        except OSError:
            pass
        time.sleep(1)
        for x in crowd:
            x.close()
        time.sleep(2)
        others("150 were connected, more than there are file handles")

        # shutdown with stuck clients
        stuck = [RawClient(e_port) for _ in range(3)]
        for x in stuck:
            x.request(large_request())
        time.sleep(1)
        electrs.terminate()
        try:
            took, rc = timed(lambda: electrs.wait(10))
        except subprocess.TimeoutExpired:
            took, rc = 10, None
        check("slow clients: a clean exit with clients stuck", rc == 0 and took < 2,
              f"rc={rc} {took:.2f} s")
        for x in stuck:
            x.reset()
    finally:
        if electrs.poll() is None:
            electrs.kill()
            electrs.wait(30)


def scripthash(spk_hex):
    return hashlib.sha256(bytes.fromhex(spk_hex)).digest()[::-1].hex()


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("binary", nargs="?", default=None,
                    help="electrs binary to test (default: target/release/electrs)")
    ap.add_argument("--bitcoind-dir", default=None,
                    help="directory holding bitcoind and bitcoin-cli (default: "
                         "$BITCOIND_DIR, then ~/core-releases/32.1)")
    ap.add_argument("--workdir", default=None,
                    help="where to put the datadir and the electrs db (default: a temp dir)")
    ap.add_argument("--keep", action="store_true",
                    help="keep the work dir (and print it) for debugging")
    args = ap.parse_args()

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    binary = os.path.abspath(args.binary or os.path.join(repo, "target", "release", "electrs"))
    if not os.access(binary, os.X_OK):
        sys.exit(f"regtest_smoke: {binary} is not executable (build it, or pass a path)")

    bindir = find_bitcoind(args.bitcoind_dir)
    version_line = subprocess.run([os.path.join(bindir, "bitcoind"), "--version"],
                                  capture_output=True, text=True).stdout.splitlines()[0]
    found = re.search(r"[Vv]ersion (v[0-9][0-9.]*)", version_line)
    version = found.group(1) if found else ""
    if version != BITCOIND_VERSION:
        sys.exit(f"regtest_smoke: {bindir}/bitcoind is '{version_line}' (version "
                 f"'{version or 'none'}'), not exactly Core {BITCOIND_VERSION} "
                 f"(electrs 0.12.1's REST block reads were verified on that release and a "
                 f"32.1.x is a different one; pass --bitcoind-dir with the 32.1 bin directory)")
    print(f"electrs:  {binary}")
    print(f"bitcoind: {bindir} ({version_line})")

    work = os.path.abspath(args.workdir or tempfile.mkdtemp(prefix="electrs-regtest-smoke-"))
    data = os.path.join(work, "data")
    shutil.rmtree(data, ignore_errors=True)
    shutil.rmtree(os.path.join(work, "edb"), ignore_errors=True)
    os.makedirs(data)
    print(f"workdir:  {work}")

    rpc_port = env_port("SMOKE_BTC_RPC_PORT", 38443)
    p2p_port = env_port("SMOKE_BTC_P2P_PORT", 38444)
    e_port = env_port("SMOKE_ELECTRUM_PORT", 60411)
    mon_port = env_port("SMOKE_MONITORING_PORT", 34224)

    node = Node(bindir, data, rpc_port, p2p_port)
    log = open(os.path.join(work, "electrs.log"), "a")

    def spawn_electrs(*extra, daemon_port=rpc_port):
        return subprocess.Popen([binary, "--network", "regtest", "--daemon-dir", data,
                                 "--daemon-rpc-addr", f"127.0.0.1:{daemon_port}",
                                 "--db-dir", os.path.join(work, "edb"),
                                 "--electrum-rpc-addr", f"127.0.0.1:{e_port}",
                                 "--monitoring-addr", f"127.0.0.1:{mon_port}",
                                 "--log-filters", "INFO", *extra],
                                stdout=log, stderr=log)

    def start_electrs(*extra, daemon_port=rpc_port):
        p = spawn_electrs(*extra, daemon_port=daemon_port)
        for _ in range(120):
            try:
                c = Electrum(e_port)
                c.ok("server.ping")
                return p, c
            except Exception:
                time.sleep(0.5)
        p.kill()
        raise RuntimeError(f"electrs did not come up; see {work}/electrs.log")

    def wait_synced(c, height):
        for _ in range(120):
            if c.ok("blockchain.headers.subscribe")["height"] >= height:
                return
            time.sleep(0.5)
        raise RuntimeError("electrs did not reach height")

    electrs = None
    try:
        node.start()
        cli = node.cli
        cli("createwallet", "miner")
        cli("createwallet", "a")
        mine = cli("getnewaddress", wallet="miner")
        cli("generatetoaddress", 110, mine)
        A = cli("getnewaddress", "", "bech32", wallet="a")
        other = cli("getnewaddress", wallet="miner")
        # 18 funding txs to A over 6 blocks, then 6 spends from A back to the miner.
        for i in range(18):
            cli("sendtoaddress", A, "0.5", wallet="miner")
            if i % 3 == 2:
                cli("generatetoaddress", 1, mine)
        for i in range(6):
            cli("sendtoaddress", other, "0.3", wallet="a")
            cli("generatetoaddress", 1, mine)
        # A confirmed coinbase-free state; one unconfirmed payment to A stays in the mempool.
        mem_txid = cli("sendtoaddress", A, "0.1", wallet="miner")
        height = int(cli("getblockcount"))
        spk = json.loads(cli("getaddressinfo", A, wallet="a"))["scriptPubKey"]
        sh = scripthash(spk)

        electrs, c = start_electrs()
        wait_synced(c, height)
        time.sleep(2)

        # --- server.* ---
        check("server.version", isinstance(c.ok("server.version", ["blocknil-smoke", "1.4"]), list))
        check("server.ping", c.ok("server.ping") is None)
        feats = c.ok("server.features")
        check("server.features", isinstance(feats, dict), feats.get("server_version"))
        check("server.banner", isinstance(c.ok("server.banner"), str))

        # --- headers ---
        tip = c.ok("blockchain.headers.subscribe")
        check("blockchain.headers.subscribe", tip["height"] == height, tip["height"])
        hdr = c.ok("blockchain.block.header", [height])
        check("blockchain.block.header", hdr == tip["hex"])
        hs = c.ok("blockchain.block.headers", [height - 4, 5])
        check("blockchain.block.headers", hs["count"] == 5 and hs["hex"].endswith(tip["hex"]))

        # --- fees ---
        check("blockchain.estimatefee", isinstance(c.ok("blockchain.estimatefee", [6]), (int, float)))
        check("blockchain.relayfee", isinstance(c.ok("blockchain.relayfee"), (int, float)))
        check("mempool.get_fee_histogram", isinstance(c.ok("mempool.get_fee_histogram"), list))

        # --- scripthash ---
        status = c.ok("blockchain.scripthash.subscribe", [sh])
        check("blockchain.scripthash.subscribe", isinstance(status, str) and len(status) == 64)
        # Ground truth independent of electrs: every block's txs, with prevouts, from bitcoind.
        truth = set()
        for hgt in range(1, height + 1):
            blk = json.loads(cli("getblock", cli("getblockhash", hgt), 3))
            for tx in blk["tx"]:
                outs = any(o["scriptPubKey"]["hex"] == spk for o in tx["vout"])
                ins = any(i.get("prevout", {}).get("scriptPubKey", {}).get("hex") == spk
                          for i in tx["vin"])
                if outs or ins:
                    truth.add((tx["txid"], hgt))
        N = len(truth)
        print("ground truth confirmed entries:", N)
        hist = c.ok("blockchain.scripthash.get_history", [sh])
        conf = [h for h in hist if h["height"] > 0]
        unconf = [h for h in hist if h["height"] <= 0]
        check("blockchain.scripthash.get_history",
              set((h["tx_hash"], h["height"]) for h in conf) == truth
              and [u["tx_hash"] for u in unconf] == [mem_txid],
              f"confirmed={len(conf)} unconfirmed={len(unconf)}")
        bal = c.ok("blockchain.scripthash.get_balance", [sh])
        check("blockchain.scripthash.get_balance", bal["unconfirmed"] == 10_000_000, bal)
        lu = c.ok("blockchain.scripthash.listunspent", [sh])
        check("blockchain.scripthash.listunspent", len(lu) >= 1, len(lu))
        check("blockchain.scripthash.unsubscribe",
              c.ok("blockchain.scripthash.unsubscribe", [sh]) is True)
        gm = c.call("blockchain.scripthash.get_mempool", [sh])
        check("get_mempool still absent (as in 0.12.0 prod)", "error" in gm and gm["error"],
              gm.get("error"))

        # --- transactions ---
        t = conf[-1]
        raw = c.ok("blockchain.transaction.get", [t["tx_hash"], False])
        check("blockchain.transaction.get (raw)", isinstance(raw, str) and len(raw) > 100)
        raw_m = c.ok("blockchain.transaction.get", [mem_txid])
        check("blockchain.transaction.get (mempool tx)", isinstance(raw_m, str))
        vb = c.call("blockchain.transaction.get", [t["tx_hash"], True])
        check("blockchain.transaction.get verbose (informational)", True,
              "error" if vb.get("error") else "ok")
        merkle = c.ok("blockchain.transaction.get_merkle", [t["tx_hash"], t["height"]])
        check("blockchain.transaction.get_merkle", merkle["block_height"] == t["height"],
              merkle["pos"])
        idp = c.ok("blockchain.transaction.id_from_pos", [t["height"], merkle["pos"]])
        check("blockchain.transaction.id_from_pos", idp == t["tx_hash"])
        newtx = cli("createrawtransaction", "[]", json.dumps({other: 0.01}), wallet="miner")
        funded = json.loads(cli("fundrawtransaction", newtx, wallet="miner"))["hex"]
        signed = json.loads(cli("signrawtransactionwithwallet", funded, wallet="miner"))["hex"]
        bt = c.ok("blockchain.transaction.broadcast", [signed])
        check("blockchain.transaction.broadcast", len(bt) == 64, bt)

        # --- batch (BDK and ldk-node send JSON arrays) ---
        batch = c.send([{"jsonrpc": "2.0", "id": 900 + i,
                         "method": "blockchain.scripthash.get_history", "params": [sh]}
                        for i in range(3)]
                       + [{"jsonrpc": "2.0", "id": 990, "method": "blockchain.estimatefee",
                           "params": [2]},
                          {"jsonrpc": "2.0", "id": 991, "method": "mempool.get_fee_histogram",
                           "params": []}])
        check("batch request", isinstance(batch, list) and len(batch) == 5
              and all("result" in b for b in batch))

        # --- get_history_paged ---
        want = sorted(truth)

        def walk(limit, newest):
            seen, cursor, pages, cursors = [], None, 0, []
            while True:
                p = c.ok("blockchain.scripthash.get_history_paged", [sh, cursor, limit, newest])
                pages += 1
                seen += [(e["tx_hash"], e["height"]) for e in p["entries"]]
                if p["next_cursor"] is not None:
                    cursors.append(p["next_cursor"])
                if not p["more"]:
                    return seen, pages, cursors
                cursor = p["next_cursor"]
                if pages > 200:
                    raise RuntimeError("pager does not terminate")

        for limit in (1, 2, 5, 7, N - 1, N, N + 1, 100):
            for newest in (True, False):
                seen, pages, cursors = walk(limit, newest)
                heights = [h for _, h in seen]
                ordered = heights == sorted(heights, reverse=newest)
                monotonic = (cursors == sorted(cursors, reverse=newest)
                             and len(set(cursors)) == len(cursors))
                check(f"paged limit={limit} newest_first={newest}",
                      sorted(seen) == want and len(seen) == len(set(seen)) and ordered
                      and monotonic,
                      f"entries={len(seen)} pages={pages}")
        d = c.ok("blockchain.scripthash.get_history_paged", [sh])
        check("paged [sh] default (100, newest)", len(d["entries"]) == N and d["more"] is False)
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, None])
        check("paged [sh, null]", len(d["entries"]) == N)
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, None, 0])
        check("paged limit=0 clamps to 1", len(d["entries"]) == 1 and d["more"] is True)
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, None, 5000])
        check("paged limit=5000 clamps (<=1000)", len(d["entries"]) == N)
        d = c.ok("blockchain.scripthash.get_history_paged", ["00" * 32, None, 10, True])
        check("paged unused scripthash",
              d == {"entries": [], "next_cursor": None, "more": False}, d)
        d = c.call("blockchain.scripthash.get_history_paged", [sh, "x", 5])
        check("paged bad cursor -> error", bool(d.get("error")), d.get("error"))
        d = c.call("blockchain.scripthash.get_history_paged", [sh, -1, 5])
        check("paged negative cursor -> error", bool(d.get("error")), d.get("error"))
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, 0, 5, True])
        check("paged cursor=0 newest_first (edge)", True, d)
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, 4294967295, 5, False])
        check("paged cursor=u32::MAX oldest_first (edge)", True, d)
        mem_in_paged = any(e["tx_hash"] == mem_txid
                           for e in c.ok("blockchain.scripthash.get_history_paged",
                                         [sh, None, 1000])["entries"])
        check("paged excludes mempool (documented: confirmed only)", not mem_in_paged)
        alive(electrs, "electrs after the paged sweep")
        c.close()
        electrs.terminate()
        electrs.wait(30)

        # --- index_lookup_limit: same db, at the boundary and below it ---
        #
        # A history of exactly N entries under --index-lookup-limit N is SERVED: the walk asks the
        # index for N + 1 candidates, gets N back, and stops. One below, the same history is
        # N = limit + 1 candidates and must be REFUSED -- with code 1 and this exact message,
        # because a client matches on it and a bare "some error" would let a regression through.
        electrs, c = start_electrs("--index-lookup-limit", str(N))
        wait_synced(c, height)
        r = c.call("blockchain.scripthash.get_history", [sh])
        served = r.get("result") or []
        conf_served = set((e["tx_hash"], e["height"]) for e in served if e["height"] > 0)
        check(f"index_lookup_limit={N} serves a history of exactly {N} entries (boundary)",
              r.get("error") is None and conf_served == truth,
              r.get("error") or f"confirmed={len(conf_served)} unconfirmed={len(served) - len(conf_served)}")
        alive(electrs, "electrs after serving the boundary")
        c.close()
        electrs.terminate()
        electrs.wait(30)

        electrs, c = start_electrs("--index-lookup-limit", str(N - 1))
        wait_synced(c, height)
        r = c.call("blockchain.scripthash.get_history", [sh])
        check(f"index_lookup_limit={N - 1} refuses {N} entries (limit + 1): code 1, exact message",
              refused(r, N - 1), r.get("error"))
        alive(electrs, "electrs after the boundary refusal")
        c.close()
        electrs.terminate()
        electrs.wait(30)

        # --- limit 5: far below the history, plus what has to keep working underneath it ---
        electrs, c = start_electrs("--index-lookup-limit", "5")
        wait_synced(c, height)
        r = c.call("blockchain.scripthash.get_history", [sh])
        check(f"index_lookup_limit=5 refuses get_history ({N} entries): code 1, exact message",
              refused(r, 5), r.get("error"))
        c = Electrum(e_port)
        r = c.call("blockchain.scripthash.subscribe", [sh])
        check("index_lookup_limit=5 refuses subscribe: code 1, exact message", refused(r, 5),
              r.get("error"))
        c = Electrum(e_port)
        check("server answers after refusal", c.ok("server.ping") is None)
        alive(electrs, "electrs after the refusal")
        d = c.ok("blockchain.scripthash.get_history_paged", [sh, None, 100])
        check("paged ignores index_lookup_limit", len(d["entries"]) == N)
        alive(node.proc, "bitcoind")
        small = cli("getnewaddress", wallet="miner")
        cli("sendtoaddress", small, "0.2", wallet="miner")
        cli("generatetoaddress", 1, mine)
        wait_synced(c, height + 1)
        ssh_ = scripthash(json.loads(cli("getaddressinfo", small, wallet="miner"))["scriptPubKey"])
        r = c.ok("blockchain.scripthash.get_history", [ssh_])
        check("index_lookup_limit=5 serves a small address", len(r) == 1, r)

        # --- one batch subscribing twice to the refused address (romanz/electrs#1324) ---
        # The first copy takes the refusal; upstream 0.12.1 then panics on the second, which
        # takes electrs down. The third item, a small address, must still get its status.
        c = Electrum(e_port)
        try:
            batch = c.send([{"jsonrpc": "2.0", "id": 1001 + i,
                             "method": "blockchain.scripthash.subscribe", "params": [h]}
                            for i, h in enumerate((sh, sh, ssh_))])
        except Exception as e:  # the connection dropped: no answer at all
            batch = repr(e)
        by_id = {b.get("id"): b for b in batch} if isinstance(batch, list) else {}
        check("duplicate subscribe batch is answered (3 items)", len(by_id) == 3, batch)
        if len(by_id) == 3:
            check("duplicate subscribe: the first copy is refused: code 1, exact message",
                  refused(by_id[1001], 5), by_id[1001])
            e2 = by_id[1002].get("error") or {}
            check("duplicate subscribe: the second copy is an error, not a crash",
                  e2.get("code") == 1 and e2.get("message") == "missing scripthash status",
                  by_id[1002])
            check("duplicate subscribe: the small address still gets its status",
                  isinstance(by_id[1003].get("result"), str), by_id[1003])
        time.sleep(1)  # a panicking server needs a moment to exit
        try:
            pong = Electrum(e_port).ok("server.ping") is None
        except Exception as e:
            pong = False
        check("server answers after the duplicate subscribe batch", pong)
        alive(electrs, "electrs after the duplicate subscribe batch")
        c.close()
        electrs.terminate()
        electrs.wait(30)

        # --- sync_once: exits by itself once the index has caught up ---
        electrs = spawn_electrs("--sync-once")
        check("sync_once exits after the sync", electrs.wait(60) == 0)
        electrs = None

        background_reload_checks(node, start_electrs, e_port, log.name, mine)
        slow_client_checks(node, start_electrs, e_port, log.name, mine)
    finally:
        if electrs:
            electrs.terminate()
            try:
                electrs.wait(30)
            except Exception:
                electrs.kill()
        try:
            node.stop()
        except Exception:
            pass
        log.close()
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)

    fails = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(fails)}/{len(results)} passed")
    if fails:
        print("failed: " + ", ".join(name for name, _, _ in fails))
    if args.keep:
        print(f"work dir kept: {work}")
    sys.exit(1 if fails else 0)


def find_bitcoind(explicit):
    candidates = []
    if explicit:
        candidates.append(explicit)
    else:
        roots = [os.environ.get("BITCOIND_DIR"),
                 os.path.expanduser("~/core-releases/32.1")]
        for root in roots:
            if not root:
                continue
            # ops layout: <root>/bitcoin-32.1/bin; tarball layout: <root>/<triple>/bitcoin-32.1/bin
            candidates.append(os.path.join(root, "bitcoin-32.1", "bin"))
            candidates.append(os.path.join(root, "bin"))
            candidates += sorted(glob.glob(os.path.join(root, "*", "bitcoin-32.1", "bin")))
    for cand in candidates:
        if (os.access(os.path.join(cand, "bitcoind"), os.X_OK)
                and os.access(os.path.join(cand, "bitcoin-cli"), os.X_OK)):
            return cand
    sys.exit("regtest_smoke: no bitcoind + bitcoin-cli pair found "
             f"({'searched ' + ', '.join(candidates)}); unpack Bitcoin Core 32.1 and pass "
             "--bitcoind-dir, or set BITCOIND_DIR")


if __name__ == "__main__":
    main()
