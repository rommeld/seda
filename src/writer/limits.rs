use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug, Default)]
struct Gauge {
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl Gauge {
    fn add(&self, n: usize) {
        self.peak
            .fetch_max(self.current.fetch_add(n, Relaxed) + n, Relaxed);
    }
}

#[derive(Debug)]
struct Pool {
    slow_sends: AtomicUsize,
    bodies: Arc<Semaphore>,
    producers: Arc<Semaphore>,
    peak_producers: AtomicUsize,
    frames: Gauge,
    bytes: Gauge,
}

#[derive(Clone, Debug)]
pub struct LiveLimits(Arc<Pool>);

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LiveStats {
    pub slow_sends: usize,
    pub active_streams: usize,
    pub active_producers: usize,
    pub available_bodies: usize,
    pub available_producers: usize,
    pub peak_producers: usize,
    pub frames: usize,
    pub peak_frames: usize,
    pub bytes: usize,
    pub peak_bytes: usize,
}

const PRODUCERS: usize = 64;

impl Default for LiveLimits {
    fn default() -> Self {
        Self(Arc::new(Pool {
            slow_sends: AtomicUsize::new(0),
            bodies: Arc::new(Semaphore::new(64)),
            producers: Arc::new(Semaphore::new(PRODUCERS)),
            peak_producers: AtomicUsize::new(0),
            frames: Gauge::default(),
            bytes: Gauge::default(),
        }))
    }
}

impl LiveLimits {
    pub const PATCH_BYTES: usize = 512 * 1024;
    pub const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

    pub(super) fn slow_send(&self, _: tokio::time::error::Elapsed) -> super::WriteError {
        self.0.slow_sends.fetch_add(1, Relaxed);
        tracing::info!(target:"seda.metrics",metric="seda.writer.slow_sends",count=1_u64);
        super::WriteError::SlowSend
    }

    pub fn stats(&self) -> LiveStats {
        let pool = &self.0;
        let available_bodies = pool.bodies.available_permits();
        let available_producers = pool.producers.available_permits();
        LiveStats {
            slow_sends: pool.slow_sends.load(Relaxed),
            active_streams: 64 - available_bodies,
            active_producers: PRODUCERS - available_producers,
            available_bodies,
            available_producers,
            peak_producers: pool.peak_producers.load(Relaxed),
            frames: pool.frames.current.load(Relaxed),
            peak_frames: pool.frames.peak.load(Relaxed),
            bytes: pool.bytes.current.load(Relaxed),
            peak_bytes: pool.bytes.peak.load(Relaxed),
        }
    }

    pub fn producer(&self) -> Option<OwnedSemaphorePermit> {
        let permit = self
            .0
            .producers
            .clone()
            .try_acquire_owned()
            .inspect_err(|_| rejected("producer"))
            .ok()?;
        self.0
            .peak_producers
            .fetch_max(PRODUCERS - self.0.producers.available_permits(), Relaxed);
        Some(permit)
    }

    pub(super) fn body(&self) -> Option<OwnedSemaphorePermit> {
        self.0
            .bodies
            .clone()
            .try_acquire_owned()
            .inspect_err(|_| rejected("body"))
            .ok()
    }

    pub(super) fn charge(&self, permit: OwnedSemaphorePermit) -> Charge {
        self.0.frames.add(1);
        self.0.bytes.add(permit.num_permits());
        Charge {
            pool: self.0.clone(),
            permit,
        }
    }
}

#[derive(Debug)]
pub(super) struct Charge {
    pool: Arc<Pool>,
    permit: OwnedSemaphorePermit,
}

fn rejected(kind: &'static str) {
    tracing::info!(target:"seda.metrics", metric="seda.writer.rejections", kind, count=1_u64);
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.pool.frames.current.fetch_sub(1, Relaxed);
        self.pool
            .bytes
            .current
            .fetch_sub(self.permit.num_permits(), Relaxed);
    }
}
