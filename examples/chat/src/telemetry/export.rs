use super::Sample;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter, MeterProvider, UpDownCounter},
    trace::TracerProvider,
};
use opentelemetry_otlp::{MetricExporter, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    metrics::{SdkMeterProvider, Temporality, data::ResourceMetrics, exporter::PushMetricExporter},
    trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

struct CountedExporter(MetricExporter);

impl PushMetricExporter for CountedExporter {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        self.0
            .export(metrics)
            .await
            .inspect(|_| {
                METRIC_BATCHES.fetch_add(1, Ordering::Relaxed);
            })
            .inspect_err(|_| {
                METRIC_FAILURES.fetch_add(1, Ordering::Relaxed);
            })
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.0.temporality()
    }
}

enum Instrument {
    Sum(Counter<u64>),
    Active(UpDownCounter<i64>),
    Distribution(Histogram<f64>),
}
pub struct Instruments {
    meter: Meter,
    by_name: Mutex<HashMap<String, Instrument>>,
}
impl Instruments {
    pub(super) fn record(&self, s: &Sample) {
        let labels: Vec<_> = s
            .labels
            .iter()
            .map(|(&k, v)| KeyValue::new(k, v.clone()))
            .collect();
        let mut all = self.by_name.lock().expect("instruments");
        let instrument = all.entry(s.name.clone()).or_insert_with(|| {
            let name = s.name.clone();
            if s.delta.is_some() {
                Instrument::Active(self.meter.i64_up_down_counter(name).build())
            } else if s.count.is_some() {
                Instrument::Sum(self.meter.u64_counter(name).build())
            } else {
                let unit = if name.ends_with("duration") {
                    "s"
                } else if name.ends_with("size") {
                    "By"
                } else {
                    "1"
                };
                let histogram = self.meter.f64_histogram(name).with_unit(unit);
                let histogram = if unit == "s" {
                    histogram.with_boundaries(vec![0.00001, 0.0001, 0.001, 0.01, 0.1, 1., 10., 60.])
                } else {
                    histogram
                };
                Instrument::Distribution(histogram.build())
            }
        });
        match instrument {
            Instrument::Active(i) => i.add(s.delta.unwrap_or_default(), &labels),
            Instrument::Sum(i) => i.add(s.count.unwrap_or_default(), &labels),
            Instrument::Distribution(i) => i.record(s.value, &labels),
        }
    }
}
pub struct Providers {
    trace: SdkTracerProvider,
    metrics: SdkMeterProvider,
    pub instruments: Arc<Instruments>,
}
impl Providers {
    pub fn new(
        limits: seda::LiveLimits,
        changes: seda::relay::Relay<super::Notice>,
    ) -> anyhow::Result<Self> {
        let rate = std::env::var("SEDA_SAMPLE")
            .unwrap_or_else(|_| "1".into())
            .parse::<f64>()?;
        anyhow::ensure!((0.0..=1.0).contains(&rate), "invalid sample rate");
        let resource = Resource::builder_empty()
            .with_service_name(
                std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "seda-chat".into()),
            )
            .build();
        let timeout = Duration::from_millis(500);
        let exporter = SpanExporter::builder()
            .with_http()
            .with_timeout(timeout)
            .build()
            .map_err(|_| anyhow::anyhow!("trace exporter configuration"))?;
        let batch = BatchSpanProcessor::builder(exporter)
            .with_batch_config(
                BatchConfigBuilder::default()
                    .with_max_queue_size(256)
                    .with_max_export_batch_size(64)
                    .with_scheduled_delay(Duration::from_millis(250))
                    .build(),
            )
            .build();
        let trace = SdkTracerProvider::builder()
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                rate,
            ))))
            .with_resource(resource.clone())
            .with_span_processor(batch)
            .build();
        let exporter = MetricExporter::builder()
            .with_http()
            .with_timeout(timeout)
            .build()
            .map_err(|_| anyhow::anyhow!("metric exporter configuration"))?;
        let metrics = SdkMeterProvider::builder()
            .with_resource(resource)
            .with_periodic_exporter(CountedExporter(exporter))
            .build();
        let meter = metrics.meter("seda-chat");
        meter
            .u64_observable_gauge("seda.relay.inboxes")
            .with_callback(move |obs| {
                let s = changes.stats();
                for (kind, value) in [
                    ("topics", s.topics),
                    ("subscriptions", s.subscriptions),
                    ("items", s.items),
                    ("bytes", s.bytes),
                ] {
                    obs.observe(value as u64, &[KeyValue::new("kind", kind)]);
                }
            })
            .build();
        meter
            .u64_observable_gauge("seda.writer.pool")
            .with_callback(move |obs| {
                let s = limits.stats();
                for (k, v) in [
                    ("streams", s.active_streams),
                    ("producers", s.active_producers),
                    ("available_bodies", s.available_bodies),
                    ("available_producers", s.available_producers),
                    ("frames", s.frames),
                    ("bytes", s.bytes),
                    ("peak_bytes", s.peak_bytes),
                    ("peak_frames", s.peak_frames),
                    ("peak_producers", s.peak_producers),
                ] {
                    obs.observe(v as u64, &[KeyValue::new("kind", k)]);
                }
            })
            .build();
        Ok(Self {
            trace,
            metrics,
            instruments: Arc::new(Instruments {
                meter,
                by_name: Mutex::default(),
            }),
        })
    }
    pub fn tracer(&self) -> opentelemetry_sdk::trace::SdkTracer {
        self.trace.tracer("seda-chat")
    }
    pub fn shutdown(self) -> serde_json::Value {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let a = self.trace.shutdown();
            let b = self.metrics.shutdown();
            let _ = tx.send(a.is_ok() && b.is_ok());
        });
        let flushed = rx.recv_timeout(Duration::from_secs(2)).unwrap_or(false);
        let metrics = METRIC_FAILURES.load(Ordering::Relaxed);
        let traces = TRACE_FAILURES.load(Ordering::Relaxed);
        let drops = QUEUE_SIGNALS.load(Ordering::Relaxed);
        serde_json::json!({
            "shutdown_ok": flushed,
            "metric_export_failures": metrics,
            "trace_export_failures": traces,
            "span_queue_drop_signals": drops,
            "export_loss_signals": metrics + traces + drops,
        })
    }
}
static METRIC_FAILURES: AtomicU64 = AtomicU64::new(0);
static METRIC_BATCHES: AtomicU64 = AtomicU64::new(0);
pub(super) fn progress() -> (u64, u64) {
    (
        METRIC_BATCHES.load(Ordering::Relaxed),
        METRIC_FAILURES.load(Ordering::Relaxed)
            + TRACE_FAILURES.load(Ordering::Relaxed)
            + QUEUE_SIGNALS.load(Ordering::Relaxed),
    )
}
static TRACE_FAILURES: AtomicU64 = AtomicU64::new(0);
static QUEUE_SIGNALS: AtomicU64 = AtomicU64::new(0);
pub struct Loss;
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Loss {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let counter = match event.metadata().name() {
            "BatchSpanProcessor.ExportError" => &TRACE_FAILURES,
            "BatchSpanProcessor.SpanDroppingStarted" | "BatchSpanProcessor.SpansDropped" => {
                &QUEUE_SIGNALS
            }
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}
