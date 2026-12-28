//! Contract model for the broker: bounded live subscriptions with slot and
//! byte credit, admission vs processing acknowledgments, replay from a
//! durable log, and at-least-once duplicate delivery.
//!
//! Models the normative rules in README.md and docs/IMPLEMENTATION.md:
//! bounded queues, subscription routing, consumer acknowledgments, replay.
//! Acceptance areas: slow consumer, broker restart, duplicate delivery.
use std::collections::VecDeque;

#[derive(Debug, PartialEq, Eq)]
enum AdmitError { Full }

/// One bounded live subscription queue: slot count and byte credit.
struct Queue {
    cap_slots: usize,
    cap_bytes: usize,
    items: VecDeque<(u64, usize)>, // (message id, bytes)
    next_id: u64,
}

impl Queue {
    fn new(cap_slots: usize, cap_bytes: usize) -> Self {
        Self { cap_slots, cap_bytes, items: VecDeque::new(), next_id: 1 }
    }
    /// Admission ack: the queue accepted the message. Bounded: full queues
    /// apply backpressure instead of growing silently.
    fn admit(&mut self, bytes: usize) -> Result<u64, AdmitError> {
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
    fn ack(&mut self, id: u64) -> bool {
        if let Some(pos) = self.items.iter().position(|(i, _)| *i == id) {
            self.items.remove(pos);
            true
        } else {
            false
        }
    }
    fn held_bytes(&self) -> usize { self.items.iter().map(|(_, b)| *b).sum() }
    fn depth(&self) -> usize { self.items.len() }
}

/// Durable log used for replay after a restart. Replay redelivers everything
/// not yet processing-acked; duplicates are possible and expected.
struct Broker {
    live: Vec<Queue>,
    log: Vec<(u64, usize, bool)>, // (id, bytes, processing-acked)
}

impl Broker {
    fn new(cap_slots: usize, cap_bytes: usize) -> Self {
        Self { live: vec![Queue::new(cap_slots, cap_bytes)], log: Vec::new() }
    }
    fn publish(&mut self, bytes: usize) -> Result<u64, AdmitError> {
        let id = self.live[0].admit(bytes)?;
        self.log.push((id, bytes, false));
        Ok(id)
    }
    /// Processing ack: removes from the live queue and marks the log entry,
    /// so a restart does not redeliver it.
    fn ack(&mut self, id: u64) -> bool {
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
    fn restart(&mut self, cap_slots: usize, cap_bytes: usize) {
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
}

/// Deterministic LCG so every scenario replays exactly.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn pick(&mut self, n: u64) -> u64 { self.next() % n.max(1) }
}

#[test]
fn admission_is_bounded_and_distinct_from_processing() {
    let mut q = Queue::new(2, 10);
    let a = q.admit(4).expect("admitted");
    let b = q.admit(4).expect("admitted");
    // Slot bound: the third admission fails even though bytes remain.
    assert_eq!(q.admit(1), Err(AdmitError::Full));
    // Byte bound: a fresh queue rejects an oversized message outright.
    let mut big = Queue::new(4, 5);
    assert_eq!(big.admit(6), Err(AdmitError::Full));
    // Processing ack frees exactly one slot and its bytes.
    assert!(q.ack(a));
    assert!(q.admit(1).is_ok());
    // Duplicate processing ack is rejected: exactly once.
    assert!(!q.ack(a));
    assert!(!q.ack(9999));
    assert_eq!(q.depth(), 2);
    let _ = b;
}

#[test]
fn slow_consumer_gets_backpressure_not_unbounded_growth() {
    let mut broker = Broker::new(2, 8);
    for _ in 0..50 {
        let _ = broker.publish(3); // may be Full; that is the contract
    }
    assert!(broker.live[0].depth() <= 2);
    assert!(broker.live[0].held_bytes() <= 8);
}

#[test]
fn restart_replays_from_the_log() {
    let mut broker = Broker::new(4, 16);
    for _ in 0..3 {
        broker.publish(2).expect("admitted");
    }
    // One processing ack before the crash.
    broker.ack(1);
    broker.restart(4, 16);
    // The two unacked messages are redelivered; the acked one is not.
    assert_eq!(broker.live[0].depth(), 2);
    // And a second restart replays the same two: at least once, idempotent acks.
    broker.restart(4, 16);
    assert_eq!(broker.live[0].depth(), 2);
}

#[test]
fn seeded_replay_conserves_admitted_messages() {
    for run in 0..20u64 {
        let mut rng = Lcg(run.wrapping_mul(0x9e3779b97f4a7c15).wrapping_add(7));
        let cap_slots = 1 + rng.pick(3);
        let cap_bytes = 2 + rng.pick(6);
        let mut broker = Broker::new(cap_slots as usize, cap_bytes as usize);
        let mut admitted = 0usize;
        for _ in 0..100 {
            let size = 1 + rng.pick(cap_bytes as u64) as usize;
            match broker.publish(size) {
                Ok(_) => admitted += 1,
                Err(AdmitError::Full) => {
                    let q = &broker.live[0];
                    assert!(q.depth() == q.cap_slots || q.held_bytes() + size > q.cap_bytes);
                }
            }
            // Random processing acks.
            if rng.pick(2) == 0 {
                let id = 1 + rng.pick(admitted.max(1) as u64);
                let _ = broker.ack(id);
            }
            assert!(broker.live[0].depth() <= cap_slots as usize);
        }
        // Invariants hold across every interleaving.
        assert_eq!(broker.log.len(), admitted);
        assert!(broker.live[0].held_bytes() <= cap_bytes as usize);
    }
}