//! Lossy, process-local invalidations. Authorize patterns before subscribing.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid Relay subject or pattern")]
pub struct InvalidSubject;

fn valid(name: &str) -> bool {
    name.split('.').all(|segment| {
        !segment.is_empty() && !segment.contains('*') && !segment.contains(char::is_whitespace)
    })
}

fn matches(pattern: &str, subject: &str) -> bool {
    pattern == "*"
        || pattern == subject
        || pattern
            .strip_suffix('*')
            .is_some_and(|prefix| subject.starts_with(prefix))
}

#[derive(Clone, Copy, Debug)]
pub enum Policy {
    LatestPerSubject,
    DropOldest,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub policy: Policy,
    pub items: usize,
    /// UTF-8 subject bytes plus the value charge supplied to [`Relay::new`].
    pub bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Gap {
    /// Latest-per-subject discarded the inbox. Reload a complete snapshot.
    SnapshotRequired,
    /// FIFO entries lost since the previous read, including oversized arrivals.
    Lagged(usize),
}

#[derive(Debug)]
pub struct Notification<T> {
    pub subject: Arc<str>,
    pub value: Arc<T>,
    bytes: usize,
    at: Instant,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Stats {
    /// Distinct registered patterns, not names seen in publications.
    pub topics: usize,
    pub subscriptions: usize,
    pub items: usize,
    pub bytes: usize,
    pub dropped: usize,
    pub overflows: usize,
    pub coalesced: usize,
}

struct Inbox<T> {
    patterns: HashSet<String>,
    limits: Limits,
    ready: Arc<Notify>,
    queue: VecDeque<Notification<T>>,
    bytes: usize,
    gap: Option<Gap>,
}

impl<T> Inbox<T> {
    fn fits(&self, bytes: usize) -> bool {
        self.queue.len() < self.limits.items && bytes <= self.limits.bytes - self.bytes
    }

    fn push(
        &mut self,
        item: Notification<T>,
        stats: &mut Stats,
        discarded: &mut Vec<Notification<T>>,
    ) {
        match self.limits.policy {
            Policy::LatestPerSubject => {
                if let Some(i) = self
                    .queue
                    .iter()
                    .position(|old| old.subject == item.subject)
                {
                    let old = self.queue.remove(i).expect("matching entry");
                    self.bytes -= old.bytes;
                    discarded.push(old);
                    stats.coalesced += 1;
                }
                if !self.fits(item.bytes) {
                    stats.overflows += 1;
                    stats.dropped += self.queue.len() + 1;
                    self.bytes = 0;
                    discarded.extend(self.queue.drain(..));
                    self.gap = Some(Gap::SnapshotRequired);
                    return;
                }
            }
            Policy::DropOldest if !self.fits(item.bytes) => {
                let impossible = self.limits.items == 0 || item.bytes > self.limits.bytes;
                let mut lost = usize::from(impossible);
                while !impossible && !self.fits(item.bytes) {
                    let old = self.queue.pop_front().expect("nonempty inbox");
                    self.bytes -= old.bytes;
                    discarded.push(old);
                    lost += 1;
                }
                stats.dropped += lost;
                let previous = match self.gap {
                    Some(Gap::Lagged(n)) => n,
                    _ => 0,
                };
                self.gap = Some(Gap::Lagged(previous + lost));
                if impossible {
                    return;
                }
            }
            Policy::DropOldest => {}
        }
        self.bytes += item.bytes;
        self.queue.push_back(item);
    }
}

struct Registry<T> {
    next: u64,
    inboxes: HashMap<u64, Inbox<T>>,
    totals: Stats,
}

pub struct Relay<T> {
    registry: Arc<Mutex<Registry<T>>>,
    charge: fn(&T) -> usize,
}

impl<T> Clone for Relay<T> {
    fn clone(&self) -> Self {
        Self {
            registry: self.registry.clone(),
            charge: self.charge,
        }
    }
}

impl<T> Relay<T> {
    pub fn new(charge: fn(&T) -> usize) -> Self {
        Self {
            registry: Arc::new(Mutex::new(Registry {
                next: 0,
                inboxes: HashMap::new(),
                totals: Stats::default(),
            })),
            charge,
        }
    }

    pub fn subscribe(
        &self,
        patterns: &[&str],
        limits: Limits,
    ) -> Result<Subscription<T>, InvalidSubject> {
        if patterns.is_empty()
            || patterns
                .iter()
                .any(|&p| p != "*" && !valid(p.strip_suffix(".*").unwrap_or(p)))
        {
            return Err(InvalidSubject);
        }
        let ready = Arc::new(Notify::new());
        let inbox = Inbox {
            patterns: patterns.iter().map(|p| p.to_string()).collect(),
            limits,
            ready: ready.clone(),
            queue: VecDeque::new(),
            bytes: 0,
            gap: None,
        };
        let mut registry = self.registry.lock().expect("relay");
        let id = registry.next;
        registry.next += 1;
        registry.inboxes.insert(id, inbox);
        Ok(Subscription {
            registry: self.registry.clone(),
            id,
            ready,
        })
    }

    /// Returns the number of matching subscriptions, including those signalled about a gap.
    pub fn publish(&self, subject: &str, value: T) -> Result<usize, InvalidSubject> {
        if !valid(subject) {
            return Err(InvalidSubject);
        }
        let at = Instant::now();
        let bytes = subject.len().saturating_add((self.charge)(&value));
        let subject: Arc<str> = subject.into();
        let value = Arc::new(value);
        let mut wake = Vec::new();
        let mut discarded = Vec::new();
        let mut stats = Stats::default();
        {
            let mut registry = self.registry.lock().expect("relay");
            for inbox in registry.inboxes.values_mut() {
                if inbox.patterns.iter().any(|p| matches(p, &subject)) {
                    inbox.push(
                        Notification {
                            subject: subject.clone(),
                            value: value.clone(),
                            bytes,
                            at,
                        },
                        &mut stats,
                        &mut discarded,
                    );
                    wake.push(inbox.ready.clone());
                }
            }
            registry.totals.dropped += stats.dropped;
            registry.totals.overflows += stats.overflows;
            registry.totals.coalesced += stats.coalesced;
        }
        for ready in &wake {
            ready.notify_one();
        }
        tracing::info!(target:"seda.metrics",metric="seda.relay.publish.duration",value=at.elapsed().as_secs_f64());
        for (kind, count) in [
            ("dropped", stats.dropped),
            ("overflow", stats.overflows),
            ("coalesced", stats.coalesced),
        ] {
            if count != 0 {
                tracing::info!(target:"seda.metrics",metric="seda.relay.events",kind,count=count as u64);
            }
        }
        Ok(wake.len())
    }

    pub fn subscribers(&self, subject: &str) -> usize {
        self.registry
            .lock()
            .expect("relay")
            .inboxes
            .values()
            .filter(|i| i.patterns.iter().any(|p| matches(p, subject)))
            .count()
    }

    pub fn stats(&self) -> Stats {
        let registry = self.registry.lock().expect("relay");
        let mut topics = HashSet::new();
        let mut stats = Stats {
            subscriptions: registry.inboxes.len(),
            ..registry.totals
        };
        for inbox in registry.inboxes.values() {
            topics.extend(inbox.patterns.iter());
            stats.items += inbox.queue.len();
            stats.bytes += inbox.bytes;
        }
        stats.topics = topics.len();
        stats
    }
}

pub struct Subscription<T> {
    registry: Arc<Mutex<Registry<T>>>,
    id: u64,
    ready: Arc<Notify>,
}
impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        let removed = self
            .registry
            .lock()
            .expect("relay")
            .inboxes
            .remove(&self.id);
        drop(removed);
    }
}
impl<T> Subscription<T> {
    pub fn try_recv(&mut self) -> Option<Result<Notification<T>, Gap>> {
        let item = {
            let mut registry = self.registry.lock().expect("relay");
            let inbox = registry.inboxes.get_mut(&self.id).expect("owned inbox");
            if let Some(gap) = inbox.gap.take() {
                return Some(Err(gap));
            }
            let item = inbox.queue.pop_front()?;
            inbox.bytes -= item.bytes;
            item
        };
        tracing::info!(target:"seda.metrics",metric="seda.relay.lag.duration",value=item.at.elapsed().as_secs_f64());
        Some(Ok(item))
    }

    pub async fn recv(&mut self) -> Result<Notification<T>, Gap> {
        loop {
            if let Some(result) = self.try_recv() {
                return result;
            }
            self.ready.notified().await;
        }
    }
}

#[tokio::test]
async fn notification_between_empty_check_and_sleep_is_retained() {
    let relay = Relay::new(|_: &u8| 1);
    for bytes in [1, 2] {
        let mut sub = relay
            .subscribe(
                &["a"],
                Limits {
                    policy: Policy::LatestPerSubject,
                    items: 1,
                    bytes,
                },
            )
            .unwrap();
        assert!(sub.try_recv().is_none());
        relay.publish("a", 1).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), sub.ready.notified())
            .await
            .unwrap();
        let item = sub.try_recv().unwrap();
        if bytes == 1 {
            assert_eq!(item.unwrap_err(), Gap::SnapshotRequired);
        } else {
            assert_eq!(*item.unwrap().value, 1);
        }
    }
}
