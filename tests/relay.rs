use seda::relay::{Gap, Limits, Policy, Relay, Stats};

fn limits(policy: Policy) -> Limits {
    Limits {
        policy,
        items: 2,
        bytes: 6,
    }
}

#[test]
fn overlap_is_one_delivery_and_descendants_require_a_boundary() {
    let relay = Relay::new(|v: &&str| v.len());
    let opts = Limits {
        policy: Policy::DropOldest,
        items: 1,
        bytes: 17,
    };
    for bad in [
        "", ".a", "a.", "a..b", "a.*.b", "a*b", "a.**", "*.x", "a. *",
    ] {
        assert!(relay.subscribe(&[bad], opts).is_err());
        assert!(relay.publish(bad, "x").is_err());
    }
    for bad in ["*", "room.42.*"] {
        assert!(relay.publish(bad, "x").is_err());
    }
    let mut both = relay
        .subscribe(&["room.42.timeline", "room.42.*", "*"], opts)
        .unwrap();
    let mut one = relay.subscribe(&["room.42.*"], opts).unwrap();
    assert_eq!(relay.publish("room.42.timeline", "x"), Ok(2));
    assert_eq!(relay.stats().bytes, 34);
    for sub in [&mut one, &mut both] {
        assert_eq!(*sub.try_recv().unwrap().unwrap().value, "x");
        assert!(sub.try_recv().is_none());
    }
    drop(both);
    assert_eq!(relay.stats().topics, 1);
    for name in ["room.42", "room.420.timeline"] {
        assert_eq!(relay.publish(name, "x"), Ok(0));
    }
    assert_eq!(relay.publish("room.42.a.b", "x"), Ok(1));
    drop(one);
    assert_eq!(relay.publish("room.42.timeline", "x"), Ok(0));
    assert_eq!(relay.stats(), Stats::default());
}

#[test]
fn latest_recharges_and_overflow_requests_snapshot() {
    let relay = Relay::new(|v: &&str| v.len());
    let mut s = relay
        .subscribe(&["*"], limits(Policy::LatestPerSubject))
        .unwrap();
    for (v, bytes) in [("12345", 6), ("1", 2), ("123", 4)] {
        relay.publish("a", v).unwrap();
        assert_eq!(relay.stats().bytes, bytes);
    }
    relay.publish("b", "1").unwrap();
    assert_eq!(relay.stats().items, 2);
    assert_eq!(relay.stats().coalesced, 2);
    relay.publish("c", "").unwrap();
    assert_eq!(s.try_recv().unwrap().unwrap_err(), Gap::SnapshotRequired);
    assert_eq!(relay.stats().bytes, 0);
    relay.publish("a", "123456").unwrap();
    relay.publish("a", "new").unwrap();
    assert_eq!(s.try_recv().unwrap().unwrap_err(), Gap::SnapshotRequired);
    assert_eq!(*s.try_recv().unwrap().unwrap().value, "new");
    assert_eq!(relay.stats().overflows, 2);
    assert_eq!(relay.stats().dropped, 4);
}

#[test]
fn fifo_reports_exact_loss_before_retained_items() {
    let relay = Relay::new(|v: &&str| v.len());
    let mut s = relay.subscribe(&["a"], limits(Policy::DropOldest)).unwrap();
    for v in ["1", "2", "3", "12345", "x", "y", "123456"] {
        relay.publish("a", v).unwrap();
    }
    assert_eq!(s.try_recv().unwrap().unwrap_err(), Gap::Lagged(5));
    assert_eq!(relay.stats().dropped, 5);
    for v in ["x", "y"] {
        assert_eq!(*s.try_recv().unwrap().unwrap().value, v);
    }
    assert!(s.try_recv().is_none());
}

#[tokio::test]
async fn cancellation_removes_only_the_owned_inbox() {
    let relay = Relay::new(|_: &u8| 1);
    let opts = limits(Policy::LatestPerSubject);
    let mut first = relay.subscribe(&["a", "*"], opts).unwrap();
    let mut second = relay.subscribe(&["a"], opts).unwrap();
    let mut other = relay.subscribe(&["b"], opts).unwrap();
    let (ready, wait) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        ready.send(()).unwrap();
        first.recv().await
    });
    wait.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(relay.publish("a", 1), Ok(1));
    assert_eq!(*second.recv().await.unwrap().value, 1);
    assert!(other.try_recv().is_none());
    let publisher = relay.clone();
    let thread = std::thread::spawn(move || {
        for _ in 0..1000 {
            publisher.publish("a", 2).unwrap();
        }
    });
    drop((second, other));
    thread.join().unwrap();
    assert_eq!(relay.stats().topics, 0);
    assert_eq!(relay.stats().bytes, 0);
}
