//! Public API for the broker: the wire relay (`relay_one`) and the broker
//! contract model — bounded live subscription queues with slot and byte
//! credit, admission vs processing acknowledgments, replay from a durable
//! log, and at-least-once duplicate delivery.
//!
//! The model below is the promoted form of `tests/model.rs` with
//! byte-identical logic and std-only dependencies. The normative rules live
//! in README.md and docs/IMPLEMENTATION.md; this crate is their executable
//! surface.

use atto_wire::{Frame, Kind};
use std::io::{self, ErrorKind, Read, Write};
/// Both streams must be authenticated and authorized before calling.
/// Discard both on error. Ambiguous writes must not be silently redelivered.
pub fn relay_one(
    down: &mut (impl Read + Write),
    up: &mut (impl Read + Write),
    actor: u64,
    sender: u64,
) -> io::Result<()> {
    let mut request = Frame::read(&mut *down)?;
    if request.kind != Kind::Send || request.actor != actor || request.sender != sender {
        return Err(ErrorKind::PermissionDenied.into());
    }
    request.write(&mut *up)?;
    let response = Frame::read(&mut *up)?;
    request.payload.clear();
    request.kind = response.kind;
    if response.kind == Kind::Send || response != request {
        return Err(ErrorKind::InvalidData.into());
    }
    response.write(down)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Duplex(std::io::Cursor<Vec<u8>>, Vec<u8>);
    impl Read for Duplex {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.read(b)
        }
    }
    impl Write for Duplex {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.1.write(b)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn relay_or_fail_closed() {
        for (sender, corr) in [(2, 3), (2, 4), (9, 3)] {
            let mut down = Duplex::default();
            let mut up = Duplex::default();
            let mut f = Frame {
                kind: Kind::Send,
                schema: 1,
                sender,
                actor: 1,
                correlation: 3,
                incarnation: 1,
                epoch: 1,
                payload: vec![42],
            };
            f.write(down.0.get_mut()).unwrap();
            f.kind = Kind::Full;
            f.correlation = corr;
            f.payload.clear();
            f.write(up.0.get_mut()).unwrap();
            let ok = relay_one(&mut down, &mut up, 1, 2).is_ok();
            assert_eq!(ok, sender == 2 && corr == 3);
            assert_eq!(up.1.is_empty(), sender != 2);
            if ok {
                assert_eq!(Frame::read(&down.1[..]).unwrap(), f)
            } else {
                assert!(down.1.is_empty())
            }
        }
    }
}

use std::collections::VecDeque;

/// Why an admission was refused. There is exactly one reason: the queue is
/// full, and a full queue applies backpressure instead of growing silently.
#[derive(Debug, PartialEq, Eq)]
pub enum AdmitError {
    /// The queue rejected the message: either its slot bound or its byte
    /// bound is already met.
    Full,
}

/// One bounded live subscription queue: slot count and byte credit.
///
/// Invariants, checked by the test suite:
///
/// - `depth() <= cap_slots` always holds.
/// - `held_bytes() <= cap_bytes` always holds.
/// - Ids handed out by [`admit`](Queue::admit) are distinct and strictly
///   increasing from 1.
#[derive(Debug)]
pub struct Queue {
    cap_slots: usize,
    cap_bytes: usize,
    items: VecDeque<(u64, usize)>, // (message id, bytes)
    next_id: u64,
}

impl Queue {
    /// A fresh queue that accepts up to `cap_slots` live messages totalling
    /// at most `cap_bytes` bytes.
    pub fn new(cap_slots: usize, cap_bytes: usize) -> Self {
        Self { cap_slots, cap_bytes, items: VecDeque::new(), next_id: 1 }
    }
    /// Admission ack: the queue accepted the message. Bounded: full queues
    /// apply backpressure instead of growing silently.
    ///
    /// Returns the assigned message id, or [`AdmitError::Full`] when either
    /// the slot bound (`items.len() == cap_slots`) or the byte bound
    /// (`bytes > cap_bytes.saturating_sub(held)`) is already met.
    pub fn admit(&mut self, bytes: usize) -> Result<u64, AdmitError> {
        if self.items.len() == self.cap_slots {
            return Err(AdmitError::Full);
        }
        let held: usize = self.items.iter().map(|(_, b)| *b).sum();
        if bytes > self.cap_bytes.saturating_sub(held) {
            return Err(AdmitError::Full);
        }
        let id = self.next_id;
        self.next_id += 1;
        self.items.push_back((id, bytes));
        Ok(id)
    }
    /// Processing ack: the consumer completed the message. Exactly once.
    ///
    /// Returns `true` when the id was live and has been removed, `false` for
    /// an unknown or already-acked id. A successful ack frees exactly one
    /// slot and its bytes.
    pub fn ack(&mut self, id: u64) -> bool {
        if let Some(pos) = self.items.iter().position(|(i, _)| *i == id) {
            self.items.remove(pos);
            true
        } else {
            false
        }
    }
    /// Total bytes currently held by live messages.
    pub fn held_bytes(&self) -> usize { self.items.iter().map(|(_, b)| *b).sum() }
    /// Number of live (unacked) messages in the queue.
    pub fn depth(&self) -> usize { self.items.len() }
}

/// Durable log used for replay after a restart. Replay redelivers everything
/// not yet processing-acked; duplicates are possible and expected.
#[derive(Debug)]
pub struct Broker {
    live: Vec<Queue>,
    log: Vec<(u64, usize, bool)>, // (id, bytes, processing-acked)
}

impl Broker {
    /// A broker with a single live queue bounded by `cap_slots` slots and
    /// `cap_bytes` bytes, and an empty durable log.
    pub fn new(cap_slots: usize, cap_bytes: usize) -> Self {
        Self { live: vec![Queue::new(cap_slots, cap_bytes)], log: Vec::new() }
    }
    /// Publish a message of `bytes` size: admit into the live queue and
    /// append to the durable log. Both happen together or not at all.
    pub fn publish(&mut self, bytes: usize) -> Result<u64, AdmitError> {
        let id = self.live[0].admit(bytes)?;
        self.log.push((id, bytes, false));
        Ok(id)
    }
    /// Processing ack: removes from the live queue and marks the log entry,
    /// so a restart does not redeliver it.
    pub fn ack(&mut self, id: u64) -> bool {
        let ok = self.live[0].ack(id);
        if ok {
            if let Some(entry) = self.log.iter_mut().find(|(i, _, _)| *i == id) {
                entry.2 = true;
            }
        }
        ok
    }
    /// Restart: the live queue is rebuilt from the log. Messages admitted but
    /// never processing-acked are redelivered (at least once).
    ///
    /// Messages that no longer fit the new bounds are dropped from the
    /// rebuilt queue (they remain in the log). Redelivery is idempotent:
    /// restarting twice replays the same set.
    pub fn restart(&mut self, cap_slots: usize, cap_bytes: usize) {
        let mut fresh = Queue::new(cap_slots, cap_bytes);
        let mut replayed = 0;
        for (_, bytes, acked) in &self.log {
            if !acked && fresh.admit(*bytes).is_ok() {
                replayed += 1;
            }
        }
        self.live = vec![fresh];
        assert!(replayed <= self.log.len());
    }
    /// The durable log: `(id, bytes, processing-acked)` for every admitted
    /// message, in admission order.
    pub fn log(&self) -> &[(u64, usize, bool)] { &self.log }
    /// The single live queue.
    pub fn queue(&self) -> &Queue { &self.live[0] }
}

/// Deterministic LCG so every scenario replays exactly.
///
/// `next()` is a Knuth-style LCG: `state = state.wrapping_mul(6364136223846793005)
/// .wrapping_add(1442695040888963407)`, returning `state >> 33`.
#[derive(Debug, Clone, Copy)]
pub struct Lcg(u64);

impl Lcg {
    /// Seed the generator. Equal seeds produce equal streams.
    pub fn new(seed: u64) -> Self { Self(seed) }
    /// Advance the generator and return the next value.
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    /// Uniform-ish pick in `0..n`; `n == 0` yields 0.
    pub fn pick(&mut self, n: u64) -> u64 { self.next() % n.max(1) }
}

pub mod keyed;
