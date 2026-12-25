use std::{
    collections::BTreeMap,
    io::Write,
    sync::{Arc, Mutex},
    time::Instant,
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_appender::non_blocking::{NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::{Layer, filter::filter_fn, prelude::*};
#[cfg(feature = "otlp")]
mod export;

pub struct Timer {
    metric: &'static str,
    pub kind: &'static str,
    start: Instant,
}
impl Timer {
    pub fn new(metric: &'static str, kind: &'static str) -> Self {
        Self {
            metric,
            kind,
            start: Instant::now(),
        }
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        tracing::info!(target:"seda.metrics",metric=self.metric,kind=self.kind,value=self.start.elapsed().as_secs_f64());
    }
}

#[derive(Clone)]
pub struct Notice {
    pub revision: i64,
    pub at: Instant,
    #[cfg(feature = "otlp")]
    source: opentelemetry::trace::SpanContext,
}
impl Notice {
    pub fn new(revision: i64) -> Self {
        Self {
            revision,
            at: Instant::now(),
            #[cfg(feature = "otlp")]
            source: {
                use opentelemetry::trace::TraceContextExt;
                use tracing_opentelemetry::OpenTelemetrySpanExt;
                tracing::Span::current()
                    .context()
                    .span()
                    .span_context()
                    .clone()
            },
        }
    }
    pub fn link(&self, _update: &tracing::Span) {
        #[cfg(feature = "otlp")]
        if self.source.is_sampled() {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            _update.add_link(self.source.clone());
        }
    }
}

#[derive(Default)]
struct Sample {
    name: String,
    labels: BTreeMap<&'static str, String>,
    value: f64,
    count: Option<u64>,
    delta: Option<i64>,
}
impl Visit for Sample {
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
    fn record_str(&mut self, f: &Field, v: &str) {
        match f.name() {
            "metric" => self.name = v.into(),
            "kind" | "method" | "route" => {
                self.labels.insert(f.name(), v.into());
            }
            _ => {}
        }
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        if f.name() == "committed" {
            self.labels.insert("committed", v.to_string());
        }
    }
    fn record_f64(&mut self, f: &Field, v: f64) {
        if f.name() == "value" {
            self.value = v;
        }
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        if f.name() == "delta" {
            self.delta = Some(v);
        }
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        match f.name() {
            "count" => self.count = Some(v),
            "class" => {
                self.labels.insert("class", v.to_string());
            }
            _ => {}
        }
    }
}

#[derive(Default, serde::Serialize)]
struct Summary {
    n: u64,
    sum: f64,
    max: f64,
}
#[derive(Clone, Default)]
struct Metrics {
    totals: Arc<Mutex<BTreeMap<String, Summary>>>,
    #[cfg(feature = "otlp")]
    sdk: Option<Arc<export::Instruments>>,
}
impl<S: Subscriber> Layer<S> for Metrics {
    fn on_event(&self, event: &Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut sample = Sample::default();
        event.record(&mut sample);
        if sample.name.is_empty() {
            return;
        }
        #[cfg(feature = "otlp")]
        if let Some(sdk) = &self.sdk {
            sdk.record(&sample);
        }
        let mut key = sample.name;
        for (k, v) in sample.labels {
            key.push_str(&format!(" {k}={v}"));
        }
        let mut totals = self.totals.lock().expect("metrics");
        let total = totals.entry(key).or_default();
        let value = sample
            .delta
            .map(|v| v as f64)
            .or(sample.count.map(|v| v as f64))
            .unwrap_or(sample.value);
        total.n += 1;
        total.sum += value;
        total.max = total.max.max(value);
    }
}

pub struct Telemetry {
    changes: seda::relay::Relay<Notice>,
    metrics: Metrics,
    limits: seda::LiveLimits,
    output: NonBlocking,
    _guard: WorkerGuard,
    #[cfg(feature = "otlp")]
    providers: Option<export::Providers>,
}

pub fn start(
    limits: seda::LiveLimits,
    changes: seda::relay::Relay<Notice>,
) -> anyhow::Result<Option<Telemetry>> {
    let mode = std::env::var("SEDA_TELEMETRY").unwrap_or_else(|_| "disabled".into());
    if mode == "disabled" {
        return Ok(None);
    }
    anyhow::ensure!(
        mode == "local" || (mode == "otlp" && cfg!(feature = "otlp")),
        "expected disabled, local or otlp (requires feature otlp)"
    );
    let level = std::env::var("SEDA_LOG")
        .unwrap_or_else(|_| "warn".into())
        .parse::<tracing::level_filters::LevelFilter>()?;
    let (output, guard) = NonBlockingBuilder::default()
        .buffered_lines_limit(128)
        .lossy(true)
        .finish(std::io::stderr());
    let local = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(output.clone())
        .with_filter(filter_fn(move |m| {
            allowed(m) && (m.is_span() || *m.level() <= level)
        }));
    #[cfg(feature = "otlp")]
    let providers = if mode == "otlp" {
        Some(export::Providers::new(limits.clone(), changes.clone())?)
    } else {
        None
    };
    let metrics = Metrics {
        #[cfg(feature = "otlp")]
        sdk: providers.as_ref().map(|p| p.instruments.clone()),
        ..Default::default()
    };
    let registry = tracing_subscriber::registry().with(local).with(
        metrics
            .clone()
            .with_filter(filter_fn(|m| m.target() == "seda.metrics")),
    );
    #[cfg(feature = "otlp")]
    let registry = registry
        .with(providers.as_ref().map(|p| {
            tracing_opentelemetry::layer()
                .with_tracer(p.tracer())
                .with_filter(filter_fn(allowed))
        }))
        .with(export::Loss);
    registry.try_init()?;
    Ok(Some(Telemetry {
        changes,
        metrics,
        limits,
        output,
        _guard: guard,
        #[cfg(feature = "otlp")]
        providers,
    }))
}
fn allowed(m: &tracing::Metadata<'_>) -> bool {
    matches!(
        m.target().split("::").next(),
        Some("seda" | "seda_chat" | "seda_writer")
    )
}
impl Telemetry {
    pub fn shutdown(mut self) {
        let s = self.limits.stats();
        let relay = self.changes.stats();
        let summary = serde_json::json!({
            "relay": {"topics":relay.topics,"subscriptions":relay.subscriptions,"items":relay.items,"bytes":relay.bytes,"overflows":relay.overflows,"dropped":relay.dropped,"coalesced":relay.coalesced},
            "slow_sends": s.slow_sends,
            "diagnostics_dropped": self.output.error_counter().dropped_lines(),
            "metrics": *self.metrics.totals.lock().expect("metrics"),
            "pool": {"streams":s.active_streams,"producers":s.active_producers,"frames":s.frames,"bytes":s.bytes,"peak_bytes":s.peak_bytes}
        });
        let _ = self.output.write_all(format!("{summary}\n").as_bytes());
        #[cfg(feature = "otlp")]
        if let Some(p) = self.providers {
            let _ = self
                .output
                .write_all(format!("{}\n", p.shutdown()).as_bytes());
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
