//! Blocknil patch: reloads the mempool in the background (PATCHES.md, section 4).
//!
//! Upstream reloads it on the main loop, after practically every batch of client requests, and
//! `getrawmempool` takes seconds on a large mempool: every request waited for it. Here a thread
//! with its own bitcoind connection fetches the update, and the main loop only applies it. The
//! split follows <https://github.com/romanz/electrs/pull/970>.

use anyhow::{Context, Result};
use crossbeam_channel::{bounded, Receiver, RecvError, Sender};

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use crate::{
    bitcoin::Txid, daemon::Daemon, mempool::MempoolSyncUpdate, signals::ExitFlag, thread::spawn,
};

pub(crate) type ReloadResult = Result<MempoolSyncUpdate>;

/// Decides when the next reload starts: at most one at a time, and only when something asked for
/// it since the last one started (the same triggers as upstream: a batch of requests, a signal, or
/// `wait_duration` without either).
///
/// After a reload comes a pause as long as the reload took (at most `wait_duration`), so bitcoind
/// spends at most about half of its time on them, however busy the clients are. Only a new block
/// skips the pause: until the reload after it, transactions it replaced are still listed, and
/// after a reorg the ones it returned to the mempool are missing.
struct Schedule {
    wait_duration: Duration,
    requested: bool,
    skip_pause: bool,
    started: Option<Instant>, // the running reload's start
    pause_until: Instant,
}

impl Schedule {
    fn new(wait_duration: Duration, now: Instant) -> Self {
        Self {
            wait_duration,
            requested: true, // the first load
            skip_pause: false,
            started: None,
            pause_until: now,
        }
    }

    fn request(&mut self) {
        self.requested = true;
    }

    fn request_now(&mut self) {
        self.requested = true;
        self.skip_pause = true;
    }

    /// Whether to start a reload now. If so, it counts as running until `finished`.
    fn start(&mut self, now: Instant) -> bool {
        let paused = now < self.pause_until && !self.skip_pause;
        if !self.requested || self.started.is_some() || paused {
            return false;
        }
        self.requested = false;
        self.skip_pause = false;
        self.started = Some(now);
        true
    }

    /// Returns how long the reload took.
    fn finished(&mut self, now: Instant) -> Duration {
        let started = self.started.take().expect("no mempool reload is running");
        let took = now - started;
        self.pause_until = now + took.min(self.wait_duration);
        took
    }

    /// How long the main loop may wait for events: until the pause ends if a reload is waiting for
    /// that, else `wait_duration`. (A running reload wakes the loop itself when it's done.)
    fn timeout(&self, now: Instant) -> Duration {
        if self.requested && self.started.is_none() {
            self.wait_duration
                .min(self.pause_until.saturating_duration_since(now))
        } else {
            self.wait_duration
        }
    }
}

/// The reload thread, as the main loop sees it.
pub(crate) struct Reloader {
    schedule: Schedule,
    start_tx: Sender<HashSet<Txid>>,
    done_rx: Receiver<ReloadResult>,
    discard: bool, // the running reload's result
}

impl Reloader {
    /// `daemon` must be a connection of its own: a `Daemon` answers one call at a time, so on a
    /// shared one a client's request to bitcoind would wait for the whole reload.
    pub(crate) fn spawn(daemon: Daemon, exit_flag: ExitFlag, wait_duration: Duration) -> Self {
        let (start_tx, start_rx) = bounded::<HashSet<Txid>>(1);
        let (done_tx, done_rx) = bounded(1);
        // Detached: at exit the main loop doesn't wait for it, and it holds nothing to close.
        spawn("mempool_reload", move || {
            for old_txids in start_rx {
                let result = MempoolSyncUpdate::poll(&daemon, old_txids, &exit_flag);
                if done_tx.send(result).is_err() {
                    break; // the main loop is gone
                }
            }
            Ok(())
        });
        Self {
            schedule: Schedule::new(wait_duration, Instant::now()),
            start_tx,
            done_rx,
            discard: false,
        }
    }

    /// Where a finished reload arrives. Pass it to `finished`.
    pub(crate) fn done(&self) -> Receiver<ReloadResult> {
        self.done_rx.clone()
    }

    /// Ask for a reload that starts after this call.
    pub(crate) fn request(&mut self) {
        self.schedule.request();
    }

    /// The same, without the pause: the chain has changed.
    pub(crate) fn request_now(&mut self) {
        self.schedule.request_now();
    }

    /// Don't use the running reload's result, if there is one: its list may predate a reorg.
    pub(crate) fn discard_running(&mut self) {
        self.discard = self.schedule.started.is_some();
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.schedule.timeout(Instant::now())
    }

    pub(crate) fn start_if_due(&mut self, old_txids: impl FnOnce() -> HashSet<Txid>) -> Result<()> {
        if self.schedule.start(Instant::now()) {
            self.start_tx
                .send(old_txids())
                .context("mempool reload thread stopped")?;
        }
        Ok(())
    }

    /// The update to apply, if the reload worked, and how long it took. A failed one is logged and
    /// tried again at the next request for a reload, as upstream does. It's an error only if the
    /// thread is gone (it panicked): better to exit than to serve a mempool that never changes.
    pub(crate) fn finished(
        &mut self,
        result: Result<ReloadResult, RecvError>,
    ) -> Result<(Option<MempoolSyncUpdate>, Duration)> {
        let result = result.context("mempool reload thread stopped")?;
        let took = self.schedule.finished(Instant::now());
        let mut update = result.map_err(|e| warn!("mempool sync failed: {}", e)).ok();
        if std::mem::take(&mut self.discard) {
            update = None;
        }
        Ok((update, took))
    }
}

#[cfg(test)]
mod tests {
    use super::Schedule;
    use std::time::{Duration, Instant};

    const WAIT: Duration = Duration::from_secs(10);

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn test_one_reload_at_a_time() {
        let t = Instant::now();
        let mut s = Schedule::new(WAIT, t);
        assert!(s.start(t)); // the first load needs no request
        s.request();
        s.request();
        s.request_now(); // not even a block starts a second one
        assert!(!s.start(t + secs(5)));
        assert_eq!(s.timeout(t + secs(5)), WAIT); // its end wakes the loop, not a timer
        s.finished(t + secs(6));
        assert!(s.start(t + secs(6))); // all the requests together make one more
        s.finished(t + secs(7));
        assert!(!s.start(t + secs(60)));
    }

    #[test]
    fn test_pause_is_as_long_as_the_reload() {
        let t = Instant::now();
        let mut s = Schedule::new(WAIT, t);
        assert!(s.start(t));
        s.request();
        assert_eq!(s.finished(t + secs(2)), secs(2));
        assert!(!s.start(t + secs(3)));
        assert_eq!(s.timeout(t + secs(3)), secs(1)); // wakes up when the pause ends
        assert!(s.start(t + secs(4)));
    }

    #[test]
    fn test_pause_is_at_most_wait_duration() {
        let t = Instant::now();
        let mut s = Schedule::new(WAIT, t);
        assert!(s.start(t));
        s.request();
        s.finished(t + secs(60));
        assert!(!s.start(t + secs(69)));
        assert!(s.start(t + secs(70)));
    }

    #[test]
    fn test_no_reload_without_a_request() {
        let t = Instant::now();
        let mut s = Schedule::new(WAIT, t);
        assert!(s.start(t));
        s.finished(t + secs(1));
        assert!(!s.start(t + secs(5)));
        assert_eq!(s.timeout(t + secs(5)), WAIT); // an idle server polls once per wait_duration
        s.request();
        assert!(s.start(t + secs(15)));
    }

    #[test]
    fn test_a_new_block_skips_the_pause_once() {
        let t = Instant::now();
        let mut s = Schedule::new(WAIT, t);
        assert!(s.start(t));
        s.finished(t + secs(2));
        s.request_now();
        assert!(s.start(t + secs(2)));
        s.finished(t + secs(4));
        s.request();
        assert!(!s.start(t + secs(5)));
    }
}
