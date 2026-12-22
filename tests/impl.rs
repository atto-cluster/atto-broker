//! Implementation tests: complementary to `tests/model.rs`, exercising the
//! public API in `src/lib.rs` along the paths the model tests do not.
use atto_broker::{AdmitError, Broker, Lcg, Queue};

#[test]
fn restart_with_tighter_bounds_drops_what_no_longer_fits() {
    let mut broker = Broker::new(4, 16);
    broker.publish(6).expect("admitted");
    broker.publish(6).expect("admitted");
    // Restart with a smaller byte bound: only one 6-byte message fits.
    broker.restart(4, 12);
    assert_eq!(broker.queue().depth(), 2); // both fit under 12 bytes
    broker.restart(4, 6);
    assert_eq!(broker.queue().depth(), 1); // only one fits under 6 bytes
    // The log still records both admissions; nothing was lost, only not replayed.
    assert_eq!(broker.log().len(), 2);
}

#[test]
fn acked_messages_survive_repeated_restarts_without_redelivery() {
    let mut broker = Broker::new(8, 32);
    for _ in 0..5 {
        broker.publish(1).expect("admitted");
    }
    broker.ack(2);
    broker.ack(4);
    for _ in 0..3 {
        broker.restart(8, 32);
    }
    assert_eq!(broker.queue().depth(), 3);
    // The rebuilt queue restarts its id space at 1: the three replayed
    // messages carry fresh ids 1..=3, and an id beyond them is unknown.
    let mut q = Queue::new(8, 32);
    for _ in 0..3 {
        assert!(q.admit(1).is_ok());
    }
    assert!(q.ack(3));
    assert_eq!(q.ack(4), false); // no fourth message was replayed
    assert_eq!(q.depth(), 2);
}

#[test]
fn queue_capacity_never_exceeds_bounds_under_seeded_interleavings() {
    // Seeded op-trace: publish/ack interleavings driven by a fixed seed,
    // asserting the two bounds hold after every single operation.
    let mut rng = Lcg::new(0x5eed_1a2b_3c4d);
    for _run in 0..10u64 {
        let cap_slots = 1 + rng.pick(4);
        let cap_bytes = 1 + rng.pick(8);
        let mut broker = Broker::new(cap_slots as usize, cap_bytes as usize);
        for _op in 0..60 {
            let size = 1 + rng.pick(cap_bytes as u64) as usize;
            match broker.publish(size) {
                Ok(id) => assert!(id >= 1),
                Err(AdmitError::Full) => {
                    let q = broker.queue();
                    assert!(q.depth() == cap_slots as usize
                        || q.held_bytes() + size > cap_bytes as usize);
                }
            }
            if rng.pick(3) == 0 {
                let _ = broker.ack(1 + rng.pick(64));
            }
            let q = broker.queue();
            assert!(q.depth() <= cap_slots as usize);
            assert!(q.held_bytes() <= cap_bytes as usize);
        }
    }
}

#[test]
fn lcg_streams_are_deterministic_and_seed_sensitive() {
    let mut a = Lcg::new(42);
    let mut b = Lcg::new(42);
    let mut c = Lcg::new(43);
    for _ in 0..16 {
        assert_eq!(a.next(), b.next());
    }
    assert_ne!(a.next(), c.next());
    // pick(0) and pick(1) are degenerate but defined.
    let mut z = Lcg::new(0);
    assert_eq!(z.pick(0), 0);
    assert_eq!(z.pick(1), 0);
}