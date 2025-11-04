use once_cell::sync::Lazy;
use prometheus::{
    Encoder, IntCounter, IntCounterVec, Histogram, HistogramOpts, HistogramTimer, Opts, Registry,
    TextEncoder,
};
use std::time::Duration;

static REGISTRY: Lazy<Registry> = Lazy::new(Registry::new);

static EVENTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("search_events_total", "Processed events"),
        &["type", "outcome"],
    )
    .expect("events_total")
});

static EVENTS_DLQ_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::new("search_events_dlq_total", "Events sent to DLQ").expect("events_dlq_total")
});

static INDEX_DOCS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::new("search_index_docs_total", "Indexed documents (upserts)").expect("index_docs")
});

static INGEST_LATENCY: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("search_ingest_latency_ms", "Ingest latency in ms")
        .buckets(latency_buckets_ms());
    Histogram::with_opts(opts).expect("ingest_latency")
});

static QUERY_LATENCY: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("search_query_latency_ms", "Search latency in ms")
        .buckets(latency_buckets_ms());
    Histogram::with_opts(opts).expect("query_latency")
});

fn latency_buckets_ms() -> Vec<f64> {
    // 5,10,20,30,50,75,100,150,200,300,500,750,1000,1500,2000,3000
    vec![
        5.0, 10.0, 20.0, 30.0, 50.0, 75.0, 100.0, 150.0, 200.0, 300.0, 500.0, 750.0, 1_000.0,
        1_500.0, 2_000.0, 3_000.0,
    ]
}

fn ensure_registered() {
    // Idempotente: registrar si no existe
    let _ = REGISTRY.register(Box::new(EVENTS_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(EVENTS_DLQ_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(INDEX_DOCS_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(INGEST_LATENCY.clone()));
    let _ = REGISTRY.register(Box::new(QUERY_LATENCY.clone()));
}

// Public API

pub fn inc_event_processed(event_type: &str) {
    ensure_registered();
    EVENTS_TOTAL.with_label_values(&[event_type, "ok"]).inc();
}

pub fn inc_event_failed(event_type: &str) {
    ensure_registered();
    EVENTS_TOTAL.with_label_values(&[event_type, "error"]).inc();
}

pub fn inc_event_skipped(event_type: &str) {
    ensure_registered();
    EVENTS_TOTAL.with_label_values(&[event_type, "skipped"]).inc();
}

pub fn inc_event_dlq() {
    ensure_registered();
    EVENTS_DLQ_TOTAL.inc();
}

pub fn inc_index_upserted() {
    ensure_registered();
    INDEX_DOCS_TOTAL.inc();
}

pub fn start_ingest_timer() -> HistogramTimer {
    ensure_registered();
    INGEST_LATENCY.start_timer()
}

pub fn observe_ingest_ms(ms: f64) {
    ensure_registered();
    INGEST_LATENCY.observe(ms);
}

pub fn start_query_timer() -> HistogramTimer {
    ensure_registered();
    QUERY_LATENCY.start_timer()
}

pub fn observe_query_ms(ms: f64) {
    ensure_registered();
    QUERY_LATENCY.observe(ms);
}

pub fn gather_text() -> String {
    ensure_registered();
    let encoder = TextEncoder::new();
    let mf = REGISTRY.gather();
    let mut buf = Vec::new();
    let _ = encoder.encode(&mf, &mut buf);
    String::from_utf8_lossy(&buf).to_string()
}

// Helpers (opcional)
pub fn duration_ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1000.0) as f64
}
