//! In-process metrics: counters, histograms and gauges, with no telemetry
//! SDK — the Rust counterpart of sdk/go's `go/lib/metrics`.
//!
//! The SDK records into the process registry ([`default_registry`]); the
//! system-event recorder ([`crate::sysevents`]) turns a
//! [`Registry::snapshot`] into one `KIND_METRICS` event every
//! `W17_SYSEVENTS_METRICS_INTERVAL` (and once more at the drain), and the
//! domain's telemetry subscriber exports what the snapshots say (OTLP,
//! Prometheus). Values are cumulative since the registry started: a lost or
//! repeated snapshot does not corrupt a total.
//!
//! The hot path is lock-free once an instrument is bound to its attributes
//! ([`Counter::bind`], …): an add is an atomic.
//!
//! A tier generated before w17 0.3 still exports through OpenTelemetry: its
//! observability setup mirrors every measurement onto the OTel meter
//! through [`Registry::set_mirror`]; this module knows nothing of
//! OpenTelemetry.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use crate::pb::w17::sysevents::{
    HistogramData, MetricKind, MetricSeries, MetricsSnapshot, metric_series,
};

/// OpenTelemetry's default explicit bucket boundaries (Go: `metrics.DefaultBounds`).
pub const DEFAULT_BOUNDS: &[f64] = &[
    0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0,
    10000.0,
];

/// Bucket boundaries for durations in seconds, 5 ms … 10 s (Go: `metrics.DurationBounds`).
pub const DURATION_BOUNDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// A series' attributes, sorted by key.
pub type Attrs = [(String, String)];

/// An instrument's description.
#[derive(Clone, Debug, PartialEq)]
pub struct Desc {
    pub name: String,
    pub unit: String,
    pub description: String,
    pub kind: MetricKind,
    /// The instrumentation scope a mirror records it under.
    pub scope: String,
    /// A histogram's bucket boundaries, ascending.
    pub bounds: Vec<f64>,
}

/// What a mirror records a counter's adds with.
pub type CounterFn = Arc<dyn Fn(u64, &Attrs) + Send + Sync>;
/// What a mirror records a histogram's values with.
pub type HistogramFn = Arc<dyn Fn(f64, &Attrs) + Send + Sync>;
/// What a mirror records a gauge's values with.
pub type GaugeFn = Arc<dyn Fn(i64, &Attrs) + Send + Sync>;

/// Takes every measurement as it is made, besides the registry (an
/// OpenTelemetry bridge). Each method is called once per instrument and
/// returns what records its measurements; `None` records nothing.
pub trait Mirror: Send + Sync {
    fn counter(&self, d: &Desc) -> Option<CounterFn>;
    fn histogram(&self, d: &Desc) -> Option<HistogramFn>;
    fn gauge(&self, d: &Desc) -> Option<GaugeFn>;
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn canonical(attrs: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::with_capacity(attrs.len());
    for (k, v) in attrs {
        match out.iter_mut().find(|(ok, _)| ok == k) {
            // The last value of a repeated key wins.
            Some(e) => e.1 = (*v).to_string(),
            None => out.push(((*k).to_string(), (*v).to_string())),
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn key(attrs: &Attrs) -> String {
    let mut k = String::new();
    for (n, v) in attrs {
        k.push_str(n);
        k.push('\0');
        k.push_str(v);
        k.push('\u{1}');
    }
    k
}

/// The series of one instrument, in creation order.
struct SeriesSet<S> {
    by: Mutex<SeriesIndex<S>>,
}

/// The series by attribute key, and in creation order (a stable snapshot).
type SeriesIndex<S> = (HashMap<String, Arc<S>>, Vec<Arc<S>>);

impl<S> Default for SeriesSet<S> {
    fn default() -> Self {
        Self {
            by: Mutex::new((HashMap::new(), Vec::new())),
        }
    }
}

impl<S> SeriesSet<S> {
    fn get(&self, attrs: &[(&str, &str)], mk: impl FnOnce(Vec<(String, String)>) -> S) -> Arc<S> {
        let c = canonical(attrs);
        let k = key(&c);
        let mut g = self.by.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = g.0.get(&k) {
            return s.clone();
        }
        let s = Arc::new(mk(c));
        g.0.insert(k, s.clone());
        g.1.push(s.clone());
        s
    }

    fn all(&self) -> Vec<Arc<S>> {
        self.by.lock().unwrap_or_else(|e| e.into_inner()).1.clone()
    }
}

// ---- Counter ----

struct CounterInner {
    desc: Desc,
    series: SeriesSet<CounterSeries>,
    mirror: RwLock<Option<CounterFn>>,
}

struct CounterSeries {
    attrs: Vec<(String, String)>,
    v: AtomicI64,
}

/// A monotonic sum. Cheap to clone.
#[derive(Clone)]
pub struct Counter(Arc<CounterInner>);

/// A [`Counter`] at one attribute set.
#[derive(Clone)]
pub struct BoundCounter {
    c: Arc<CounterInner>,
    s: Arc<CounterSeries>,
}

impl Counter {
    /// The counter bound to `attrs`.
    pub fn bind(&self, attrs: &[(&str, &str)]) -> BoundCounter {
        let s = self.0.series.get(attrs, |a| CounterSeries {
            attrs: a,
            v: AtomicI64::new(0),
        });
        BoundCounter {
            c: self.0.clone(),
            s,
        }
    }

    /// Adds `n` to the series at `attrs`.
    pub fn add(&self, n: u64, attrs: &[(&str, &str)]) {
        self.bind(attrs).add(n);
    }

    /// The instrument's description.
    pub fn desc(&self) -> &Desc {
        &self.0.desc
    }
}

impl BoundCounter {
    /// Adds `n`.
    pub fn add(&self, n: u64) {
        self.s
            .v
            .fetch_add(i64::try_from(n).unwrap_or(i64::MAX), Ordering::Relaxed);
        if let Some(f) = self
            .c
            .mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            f(n, &self.s.attrs);
        }
    }

    /// The series' total.
    pub fn value(&self) -> i64 {
        self.s.v.load(Ordering::Relaxed)
    }
}

// ---- Histogram ----

struct HistogramInner {
    desc: Desc,
    series: SeriesSet<HistogramSeries>,
    mirror: RwLock<Option<HistogramFn>>,
}

struct HistogramSeries {
    attrs: Vec<(String, String)>,
    buckets: Vec<AtomicU64>,
    sum_bits: AtomicU64,
}

/// A distribution over explicit buckets. Cheap to clone.
#[derive(Clone)]
pub struct Histogram(Arc<HistogramInner>);

/// A [`Histogram`] at one attribute set.
#[derive(Clone)]
pub struct BoundHistogram {
    h: Arc<HistogramInner>,
    s: Arc<HistogramSeries>,
}

impl Histogram {
    /// The histogram bound to `attrs`.
    pub fn bind(&self, attrs: &[(&str, &str)]) -> BoundHistogram {
        let n = self.0.desc.bounds.len() + 1;
        let s = self.0.series.get(attrs, |a| HistogramSeries {
            attrs: a,
            buckets: (0..n).map(|_| AtomicU64::new(0)).collect(),
            sum_bits: AtomicU64::new(0f64.to_bits()),
        });
        BoundHistogram {
            h: self.0.clone(),
            s,
        }
    }

    /// Records `v` in the series at `attrs`.
    pub fn record(&self, v: f64, attrs: &[(&str, &str)]) {
        self.bind(attrs).record(v);
    }

    /// The instrument's description.
    pub fn desc(&self) -> &Desc {
        &self.0.desc
    }
}

impl BoundHistogram {
    /// Records `v`; NaN is ignored. A value lands in the first bucket whose
    /// upper bound is ≥ it (Prometheus' and OTel's "le" buckets).
    pub fn record(&self, v: f64) {
        if v.is_nan() {
            return;
        }
        let i = self.h.desc.bounds.partition_point(|b| *b < v);
        self.s.buckets[i].fetch_add(1, Ordering::Relaxed);
        let mut old = self.s.sum_bits.load(Ordering::Relaxed);
        while let Err(now) = self.s.sum_bits.compare_exchange_weak(
            old,
            (f64::from_bits(old) + v).to_bits(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            old = now;
        }
        if let Some(f) = self
            .h
            .mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            f(v, &self.s.attrs);
        }
    }

    /// How many values the series recorded.
    pub fn count(&self) -> u64 {
        self.s
            .buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .sum()
    }
}

// ---- Gauge ----

struct GaugeInner {
    desc: Desc,
    series: SeriesSet<GaugeSeries>,
    mirror: RwLock<Option<GaugeFn>>,
}

struct GaugeSeries {
    attrs: Vec<(String, String)>,
    v: AtomicI64,
}

/// The last value set. Cheap to clone.
#[derive(Clone)]
pub struct Gauge(Arc<GaugeInner>);

/// A [`Gauge`] at one attribute set.
#[derive(Clone)]
pub struct BoundGauge {
    g: Arc<GaugeInner>,
    s: Arc<GaugeSeries>,
}

impl Gauge {
    /// The gauge bound to `attrs`.
    pub fn bind(&self, attrs: &[(&str, &str)]) -> BoundGauge {
        let s = self.0.series.get(attrs, |a| GaugeSeries {
            attrs: a,
            v: AtomicI64::new(0),
        });
        BoundGauge {
            g: self.0.clone(),
            s,
        }
    }

    /// Sets the series at `attrs` to `v`.
    pub fn set(&self, v: i64, attrs: &[(&str, &str)]) {
        self.bind(attrs).set(v);
    }
}

impl BoundGauge {
    /// Sets the value.
    pub fn set(&self, v: i64) {
        self.s.v.store(v, Ordering::Relaxed);
        if let Some(f) = self
            .g
            .mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            f(v, &self.s.attrs);
        }
    }

    /// The last value set.
    pub fn value(&self) -> i64 {
        self.s.v.load(Ordering::Relaxed)
    }
}

// ---- Registry ----

#[derive(Clone)]
enum Inst {
    Counter(Counter),
    Histogram(Histogram),
    Gauge(Gauge),
}

impl Inst {
    fn set_mirror(&self, m: Option<&Arc<dyn Mirror>>) {
        match self {
            Inst::Counter(c) => {
                *c.0.mirror.write().unwrap_or_else(|e| e.into_inner()) =
                    m.and_then(|m| m.counter(&c.0.desc));
            }
            Inst::Histogram(h) => {
                *h.0.mirror.write().unwrap_or_else(|e| e.into_inner()) =
                    m.and_then(|m| m.histogram(&h.0.desc));
            }
            Inst::Gauge(g) => {
                *g.0.mirror.write().unwrap_or_else(|e| e.into_inner()) =
                    m.and_then(|m| m.gauge(&g.0.desc));
            }
        }
    }

    fn append_series(&self, out: &mut Vec<MetricSeries>) {
        let series = |d: &Desc, attrs: &Attrs, value| MetricSeries {
            name: d.name.clone(),
            unit: d.unit.clone(),
            kind: d.kind as i32,
            attributes: attrs.iter().cloned().collect(),
            description: d.description.clone(),
            value: Some(value),
        };
        match self {
            Inst::Counter(c) => {
                for s in c.0.series.all() {
                    out.push(series(
                        &c.0.desc,
                        &s.attrs,
                        metric_series::Value::IntValue(s.v.load(Ordering::Relaxed)),
                    ));
                }
            }
            Inst::Gauge(g) => {
                for s in g.0.series.all() {
                    out.push(series(
                        &g.0.desc,
                        &s.attrs,
                        metric_series::Value::IntValue(s.v.load(Ordering::Relaxed)),
                    ));
                }
            }
            Inst::Histogram(h) => {
                for s in h.0.series.all() {
                    let bucket_counts: Vec<u64> = s
                        .buckets
                        .iter()
                        .map(|b| b.load(Ordering::Relaxed))
                        .collect();
                    // The count is the buckets' sum, so the two always agree.
                    let count = bucket_counts.iter().sum();
                    out.push(series(
                        &h.0.desc,
                        &s.attrs,
                        metric_series::Value::Histogram(HistogramData {
                            bounds: h.0.desc.bounds.clone(),
                            bucket_counts,
                            sum: f64::from_bits(s.sum_bits.load(Ordering::Relaxed)),
                            count,
                        }),
                    ));
                }
            }
        }
    }
}

/// A set of instruments.
pub struct Registry {
    start_unix_nano: i64,
    insts: Mutex<(Vec<Inst>, HashMap<String, Inst>)>,
    mirror: RwLock<Option<Arc<dyn Mirror>>>,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registry")
            .field("start_unix_nano", &self.start_unix_nano)
            .finish_non_exhaustive()
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    /// An empty registry started now.
    pub fn new() -> Self {
        Registry {
            start_unix_nano: now_ns(),
            insts: Mutex::new((Vec::new(), HashMap::new())),
            mirror: RwLock::new(None),
        }
    }

    /// When the registry started: the start of every cumulative value.
    pub fn start_unix_nano(&self) -> i64 {
        self.start_unix_nano
    }

    /// Makes `m` take every measurement from now on, of every instrument,
    /// existing or created later; `None` stops mirroring.
    pub fn set_mirror(&self, m: Option<Arc<dyn Mirror>>) {
        let insts = self.insts.lock().unwrap_or_else(|e| e.into_inner());
        *self.mirror.write().unwrap_or_else(|e| e.into_inner()) = m.clone();
        for i in &insts.0 {
            i.set_mirror(m.as_ref());
        }
    }

    /// Whether a mirror is set.
    pub fn mirrored(&self) -> bool {
        self.mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    fn register(
        &self,
        d: Desc,
        mk: impl FnOnce(Desc) -> Inst,
        same: impl Fn(&Inst) -> bool,
    ) -> Inst {
        let mut g = self.insts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = g.1.get(&d.name) {
            if same(i) {
                return i.clone();
            }
            // Another kind under the name: a fresh, unregistered instrument
            // (kept, never reported), so a clash never breaks a tier.
            return mk(d);
        }
        let i = mk(d.clone());
        i.set_mirror(
            self.mirror
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref(),
        );
        g.1.insert(d.name, i.clone());
        g.0.push(i.clone());
        i
    }

    fn desc(
        name: &str,
        unit: &str,
        description: &str,
        kind: MetricKind,
        scope: &str,
        bounds: Vec<f64>,
    ) -> Desc {
        Desc {
            name: name.to_string(),
            unit: unit.to_string(),
            description: description.to_string(),
            kind,
            scope: scope.to_string(),
            bounds,
        }
    }

    /// The monotonic counter `name`, created on first use; `scope` is the
    /// instrumentation scope a mirror records it under.
    pub fn counter(&self, name: &str, unit: &str, description: &str, scope: &str) -> Counter {
        let d = Self::desc(
            name,
            unit,
            description,
            MetricKind::Counter,
            scope,
            Vec::new(),
        );
        let mk = |d| {
            Inst::Counter(Counter(Arc::new(CounterInner {
                desc: d,
                series: SeriesSet::default(),
                mirror: RwLock::new(None),
            })))
        };
        match self.register(d, mk, |i| matches!(i, Inst::Counter(_))) {
            Inst::Counter(c) => c,
            _ => unreachable!("register returns the kind asked for"),
        }
    }

    /// The histogram `name`, created on first use with `bounds` (empty →
    /// [`DEFAULT_BOUNDS`]; ascending).
    pub fn histogram(
        &self,
        name: &str,
        unit: &str,
        description: &str,
        bounds: &[f64],
        scope: &str,
    ) -> Histogram {
        let b = if bounds.is_empty() {
            DEFAULT_BOUNDS
        } else {
            bounds
        };
        let d = Self::desc(
            name,
            unit,
            description,
            MetricKind::Histogram,
            scope,
            b.to_vec(),
        );
        let mk = |d| {
            Inst::Histogram(Histogram(Arc::new(HistogramInner {
                desc: d,
                series: SeriesSet::default(),
                mirror: RwLock::new(None),
            })))
        };
        match self.register(d, mk, |i| matches!(i, Inst::Histogram(_))) {
            Inst::Histogram(h) => h,
            _ => unreachable!("register returns the kind asked for"),
        }
    }

    /// The gauge `name`, created on first use: the last value set per series.
    pub fn gauge(&self, name: &str, unit: &str, description: &str, scope: &str) -> Gauge {
        let d = Self::desc(
            name,
            unit,
            description,
            MetricKind::Gauge,
            scope,
            Vec::new(),
        );
        let mk = |d| {
            Inst::Gauge(Gauge(Arc::new(GaugeInner {
                desc: d,
                series: SeriesSet::default(),
                mirror: RwLock::new(None),
            })))
        };
        match self.register(d, mk, |i| matches!(i, Inst::Gauge(_))) {
            Inst::Gauge(g) => g,
            _ => unreachable!("register returns the kind asked for"),
        }
    }

    /// Every series' cumulative value now, as `w17.sysevents.MetricsSnapshot`.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let insts = self
            .insts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .clone();
        let mut series = Vec::new();
        for i in &insts {
            i.append_series(&mut series);
        }
        MetricsSnapshot {
            start_unix_nano: self.start_unix_nano,
            time_unix_nano: now_ns(),
            series,
        }
    }
}

/// The process registry.
pub fn default_registry() -> Arc<Registry> {
    static DEFAULT: OnceLock<Arc<Registry>> = OnceLock::new();
    DEFAULT.get_or_init(|| Arc::new(Registry::new())).clone()
}
