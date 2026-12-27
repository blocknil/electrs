//! Blocknil patch: a client's connection, written to on a thread of its own (PATCHES.md, section 5).
//!
//! Upstream writes answers and notifications on the main loop, without a time limit, so a client
//! that stops reading stops it, and with it every other client, the indexing and the shutdown. See
//! <https://github.com/romanz/electrs/issues/1326>, whose third suggestion this follows. Here the
//! main loop only queues them.

use anyhow::{Context, Result};

use std::{
    collections::VecDeque,
    io::{ErrorKind, Write},
    net::{Shutdown, TcpStream},
    sync::{Condvar, Mutex, MutexGuard},
    time::Duration,
};

/// Disconnect a client that takes no data at all for this long, or up to three times as long: when the
/// system takes a part of a write, the time starts again. It is generous, as a stuck client costs only
/// the memory of its queue. And a slow line needs it: the system wakes a writer only once a good part
/// of its send buffer is free, every 54 s for a client that reads 10 kB/s (measured on Linux).
const STALL_TIMEOUT: Duration = Duration::from_secs(120);

/// With more than this unsent, a client is behind: its next requests aren't read, and it isn't
/// notified, until it has caught up. Not a limit on an answer, which can be larger.
const MAX_UNSENT: usize = 1 << 20; // bytes

/// Requests (lines) of a client that may wait for the main loop. More aren't read.
const MAX_UNANSWERED: usize = 100;

/// How much to write at once, so `unsent` follows what the client takes.
const WRITE_SIZE: usize = 64 << 10;

pub(crate) struct Connection {
    stream: TcpStream,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    queue: VecDeque<String>, // in the order the client gets them
    unsent: usize,           // bytes
    unanswered: usize,       // requests
    finished: bool,          // nothing will be queued any more
    closed: bool,            // nothing can be sent any more
}

impl Connection {
    pub(crate) fn new(stream: TcpStream) -> Result<Self> {
        Self::with_timeout(stream, STALL_TIMEOUT)
    }

    fn with_timeout(stream: TcpStream, stall_timeout: Duration) -> Result<Self> {
        stream.set_write_timeout(Some(stall_timeout))?;
        Ok(Self {
            stream,
            state: Default::default(),
            changed: Condvar::new(),
        })
    }

    /// For the reading thread. Don't write to it.
    pub(crate) fn stream(&self) -> &TcpStream {
        &self.stream
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Called by the reading thread before it passes a request on: waits until the client has taken
    /// enough of its answers. So one that sends without reading is stopped by its own socket, instead
    /// of filling the memory here. Returns false if the connection is closed.
    pub(crate) fn wait_for_room(&self) -> bool {
        let full =
            |s: &mut State| !s.closed && (s.unsent > MAX_UNSENT || s.unanswered >= MAX_UNANSWERED);
        let mut state = self.changed.wait_while(self.state(), full).unwrap();
        state.unanswered += 1;
        !state.closed
    }

    /// The client isn't taking its data as fast as it comes.
    pub(crate) fn is_behind(&self) -> bool {
        self.state().unsent > MAX_UNSENT
    }

    /// Queue the answers to as many requests. Never waits for the client.
    pub(crate) fn answer(&self, lines: Vec<String>) -> Result<()> {
        self.state().unanswered -= lines.len();
        self.send(lines)
    }

    /// Queue lines to send. Never waits for the client.
    pub(crate) fn send(&self, lines: Vec<String>) -> Result<()> {
        let mut state = self.state();
        ensure!(!state.closed, "connection is closed");
        if lines.is_empty() {
            return Ok(()); // most calls: don't wake every client's writing thread for nothing
        }
        for mut line in lines {
            line += "\n";
            state.unsent += line.len();
            state.queue.push_back(line);
        }
        self.changed.notify_all();
        Ok(())
    }

    /// Send what is queued, then close the connection.
    pub(crate) fn finish(&self) {
        self.state().finished = true;
        self.changed.notify_all();
    }

    /// The writing thread. Returns when the connection is done or failed, and is closed then, which
    /// ends the reading thread too.
    pub(crate) fn send_loop(&self) -> Result<()> {
        let result = self.send_queued();
        let mut state = self.state();
        state.closed = true;
        state.queue.clear();
        self.changed.notify_all();
        drop(state);
        let _ = self.stream.shutdown(Shutdown::Both); // fails if the client closed it first
        result
    }

    fn send_queued(&self) -> Result<()> {
        loop {
            let idle = |s: &mut State| s.queue.is_empty() && !s.finished;
            let next = self
                .changed
                .wait_while(self.state(), idle)
                .unwrap()
                .queue
                .pop_front();
            let Some(line) = next else {
                return Ok(()); // finished
            };
            let mut rest = line.as_bytes();
            while !rest.is_empty() {
                // Returns what the system took within the timeout, and fails if that is nothing.
                let sent = match (&self.stream).write(&rest[..rest.len().min(WRITE_SIZE)]) {
                    Ok(sent) => sent,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                        bail!(
                            "client stopped reading, {} bytes unsent",
                            self.state().unsent
                        )
                    }
                    Err(e) => return Err(e).context("failed to send"),
                };
                rest = &rest[sent..];
                self.state().unsent -= sent;
                self.changed.notify_all();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        net::TcpListener,
        sync::{mpsc, Arc},
        thread::{sleep, spawn, JoinHandle},
        time::Instant,
    };

    const STALL: Duration = Duration::from_millis(500);

    /// More than the socket buffers hold.
    fn large() -> String {
        "0123456789abcdef".repeat(4 << 20 >> 4) + &"x".repeat(12 << 20)
    }

    fn connect() -> (Arc<Connection>, TcpStream, JoinHandle<Result<()>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let connection = Arc::new(Connection::with_timeout(server, STALL).unwrap());
        let writer = connection.clone();
        (connection, client, spawn(move || writer.send_loop()))
    }

    #[test]
    fn test_client_that_stops_reading_is_closed() {
        let (connection, mut client, writer) = connect();
        let start = Instant::now();
        connection.send(vec![large()]).unwrap();
        assert!(start.elapsed() < STALL / 2); // didn't wait for the client
        assert!(connection.is_behind());
        let err = writer.join().unwrap().unwrap_err();
        assert!(err.to_string().starts_with("client stopped reading, "));
        assert!(connection.send(vec!["more".into()]).is_err());
        assert!(!connection.wait_for_room());
        let received = client.read_to_end(&mut vec![]).unwrap(); // what was sent, then the end
        assert!(received < large().len());
    }

    #[test]
    fn test_slow_client_gets_everything_in_order() {
        let (connection, mut client, writer) = connect();
        connection.send(vec![large(), "second".into()]).unwrap();
        connection.send(vec!["third".into()]).unwrap();
        connection.finish(); // what is queued still goes out
        let start = Instant::now();
        let (mut received, mut buf) = (vec![], vec![0; 1 << 20]);
        loop {
            sleep(STALL / 4);
            match client.read(&mut buf).unwrap() {
                0 => break,
                n => received.extend_from_slice(&buf[..n]),
            }
        }
        assert!(start.elapsed() > STALL * 2); // longer than a client that takes nothing may
        assert!(received == format!("{}\nsecond\nthird\n", large()).into_bytes());
        writer.join().unwrap().unwrap();
    }

    /// Calls `wait_for_room` until told to stop, and reports each return.
    fn reader(connection: &Arc<Connection>) -> mpsc::Receiver<bool> {
        let (tx, rx) = mpsc::channel();
        let connection = connection.clone();
        spawn(move || while tx.send(connection.wait_for_room()).is_ok() {});
        rx
    }

    #[test]
    fn test_requests_wait_for_the_main_loop() {
        let (connection, _client, _writer) = connect();
        let room = reader(&connection);
        for _ in 0..MAX_UNANSWERED {
            assert!(room.recv_timeout(STALL).unwrap());
        }
        assert!(room.recv_timeout(STALL / 2).is_err());
        connection.answer(vec!["a".into(), "b".into()]).unwrap();
        assert!(room.recv_timeout(STALL).unwrap());
        assert!(room.recv_timeout(STALL).unwrap());
        assert!(room.recv_timeout(STALL / 2).is_err());
    }

    #[test]
    fn test_requests_wait_for_the_client_to_read() {
        let (connection, mut client, _writer) = connect();
        connection.send(vec![large()]).unwrap();
        let room = reader(&connection);
        assert!(room.recv_timeout(STALL / 2).is_err());
        client.read_exact(&mut vec![0; large().len()]).unwrap();
        assert!(room.recv_timeout(STALL).unwrap());
        assert!(!connection.is_behind());
    }
}
