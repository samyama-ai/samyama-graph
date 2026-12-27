//! Entity Signal & Kinematic Overlay Store (`NDS-03b`, #2646).
//!
//! Infrastructure topology graphs (`G_topo = (V_infra, E_corridor)`) mutate at
//! `10^-4 .. 10^-1 Hz`, while sensor telemetry (`speed_kmh`, `flow_rate`,
//! `queue_depth`, `delay_sec`, `temperature_c`) and moving-entity kinematics
//! (metro trains, rail locomotives, highway vehicles, maritime AIS vessels)
//! arrive at `1 .. 10^3+ Hz`.
//!
//! Encoding every 1 Hz tick as MVCC edge deletes/creates causes severe WAL
//! amplification and CSR compaction churn. [`SignalOverlayStore`] decouples
//! high-frequency scalar telemetry and 1D barycentric edge-progress coordinates
//! into 64-way cache-line-padded shards with fixed-capacity circular ring
//! buffers and coalesced dirty-entity delta frames (`VIS-14`), requiring zero
//! `&mut GraphStore` locks and triggering zero CSR segment compactions.
//!
//! The overlay is **in memory only**: it is not in the WAL or in snapshots, and
//! is empty after a restart. [`SignalOverlayStore::export_checkpoint_ndjson`]
//! and [`SignalOverlayStore::ingest_ndjson`] let a caller save and restore it;
//! nothing calls them for you.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};

use super::types::{EdgeId, NodeId};

/// Number of cache-line-isolated shards (`2^6 = 64`).
const NUM_SHARDS: usize = 64;
const SHARD_MASK: usize = NUM_SHARDS - 1;

/// Default per-`(entity, channel)` circular ring capacity.
pub const DEFAULT_RING_CAPACITY: usize = 256;
/// Minimum allowed circular ring capacity.
pub const MIN_RING_CAPACITY: usize = 4;
/// Maximum allowed circular ring capacity.
pub const MAX_RING_CAPACITY: usize = 65_536;

/// Largest id and timestamp magnitude accepted: `2^53 - 1`, what a JSON number
/// carries exactly. It also keeps time arithmetic inside `i64`.
const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;
/// Longest signal channel name, in bytes.
const MAX_CHANNEL_LEN: usize = 128;
/// Largest signal value magnitude.
const MAX_SIGNAL_VALUE: f64 = 1e12;
/// Largest kinematic speed magnitude.
const MAX_VELOCITY: f32 = 1e6;
/// Deleted relationships remembered before positions on them are dropped.
const MAX_PENDING_CARRIERS: usize = 65_536;

/// Cache-line-aligned wrapper preventing false sharing across cores during
/// concurrent multi-threaded telemetry ingestion.
#[repr(align(64))]
struct CachePadded<T>(T);

/// Graph entity to which a scalar signal series is attached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "entity_type", content = "entity_id", rename_all = "lowercase")]
pub enum SignalEntity {
    Node(NodeId),
    Edge(EdgeId),
}

impl SignalEntity {
    /// Pack into a single 64-bit integer key (bit 63 = 0 for Node, 1 for Edge).
    #[inline]
    pub fn packed_key(self) -> u64 {
        match self {
            Self::Node(id) => id.as_u64() & 0x7FFF_FFFF_FFFF_FFFF,
            Self::Edge(id) => (id.as_u64() & 0x7FFF_FFFF_FFFF_FFFF) | 0x8000_0000_0000_0000,
        }
    }

    /// Unpack a 64-bit tagged key back into a [`SignalEntity`].
    #[inline]
    pub fn from_packed_key(key: u64) -> Self {
        let raw = key & 0x7FFF_FFFF_FFFF_FFFF;
        if (key & 0x8000_0000_0000_0000) == 0 {
            Self::Node(NodeId::new(raw))
        } else {
            Self::Edge(EdgeId::new(raw))
        }
    }

    /// Parse `"node"` or `"edge"` (case-insensitive) plus raw numeric ID.
    pub fn parse(entity_type: &str, entity_id: u64) -> Result<Self, String> {
        if entity_type.eq_ignore_ascii_case("node") {
            Ok(Self::Node(NodeId::new(entity_id)))
        } else if entity_type.eq_ignore_ascii_case("edge")
            || entity_type.eq_ignore_ascii_case("rel")
            || entity_type.eq_ignore_ascii_case("relationship")
        {
            Ok(Self::Edge(EdgeId::new(entity_id)))
        } else {
            Err(format!(
                "invalid signal entity_type {entity_type:?}: expected \"node\" or \"edge\""
            ))
        }
    }

    pub const fn entity_type_str(self) -> &'static str {
        match self {
            Self::Node(_) => "node",
            Self::Edge(_) => "edge",
        }
    }

    #[inline]
    pub fn raw_id(self) -> u64 {
        match self {
            Self::Node(id) => id.as_u64(),
            Self::Edge(id) => id.as_u64(),
        }
    }
}

/// Scalar payload stored in a signal ring sample (`f64 | i64 | status_code`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SignalScalar {
    Integer(i64),
    Float(f64),
}

impl SignalScalar {
    /// Construct a status-code sample.
    #[inline]
    pub const fn status_code(code: i32) -> Self {
        Self::Integer(code as i64)
    }

    /// Lossless / standard numeric view for windowed aggregations.
    #[inline]
    pub const fn as_f64(self) -> f64 {
        match self {
            Self::Integer(i) => i as f64,
            Self::Float(f) => f,
        }
    }

    #[inline]
    pub fn is_finite(self) -> bool {
        match self {
            Self::Integer(_) => true,
            Self::Float(f) => f.is_finite(),
        }
    }
}

/// One timestamped measurement in a [`SignalRingBuffer`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignalSample {
    pub timestamp_ms: i64,
    pub value: SignalScalar,
}

/// Supported windowed aggregations over a signal series (`NDS-03b`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalWindowOp {
    Avg,
    Max,
    Min,
    Slope,
    Sum,
    Count,
}

impl SignalWindowOp {
    pub fn parse(op: &str) -> Result<Self, String> {
        match op.trim().to_ascii_lowercase().as_str() {
            "avg" | "mean" => Ok(Self::Avg),
            "max" => Ok(Self::Max),
            "min" => Ok(Self::Min),
            "slope" | "rate" => Ok(Self::Slope),
            "sum" => Ok(Self::Sum),
            "count" => Ok(Self::Count),
            other => Err(format!(
                "unsupported signal window aggregation {other:?}: expected 'avg', 'max', 'min', 'slope', 'sum', or 'count'"
            )),
        }
    }
}

/// Fixed-capacity circular ring buffer for one `(SignalEntity, channel)` series.
#[derive(Debug, Clone)]
pub struct SignalRingBuffer {
    buf: Box<[SignalSample]>,
    head: usize,
    len: usize,
    last_dirty_seq: u64,
    /// The stored sample with the greatest timestamp, the later push on a tie.
    latest: Option<SignalSample>,
}

impl SignalRingBuffer {
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.clamp(MIN_RING_CAPACITY, MAX_RING_CAPACITY);
        let dummy = SignalSample {
            timestamp_ms: 0,
            value: SignalScalar::Float(0.0),
        };
        Self {
            buf: vec![dummy; cap].into_boxed_slice(),
            head: 0,
            len: 0,
            last_dirty_seq: 0,
            latest: None,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// Push a sample without heap allocation: O(1), except when it arrives late
    /// and takes the slot of the latest one, which scans the ring once.
    #[inline]
    pub fn push(&mut self, sample: SignalSample, seq: u64) {
        let cap = self.buf.len();
        if cap == 0 {
            return;
        }
        let evicted = (self.len == cap).then(|| self.buf[self.head]);
        self.buf[self.head] = sample;
        self.head = (self.head + 1) % cap;
        if self.len < cap {
            self.len += 1;
        }
        match self.latest {
            Some(l) if sample.timestamp_ms < l.timestamp_ms => {
                if evicted.is_some_and(|e| e.timestamp_ms == l.timestamp_ms) {
                    self.latest = self.iter_chronological().max_by_key(|s| s.timestamp_ms);
                }
            }
            _ => self.latest = Some(sample),
        }
        // Writers reach the shard lock out of sequence order.
        self.last_dirty_seq = self.last_dirty_seq.max(seq);
    }

    /// The stored sample with the greatest timestamp.
    #[inline]
    pub fn latest(&self) -> Option<SignalSample> {
        self.latest
    }

    /// Iterate stored samples from oldest insertion slot to newest insertion slot.
    pub fn iter_chronological(&self) -> impl Iterator<Item = SignalSample> + '_ {
        let cap = self.buf.len();
        let start = if self.len < cap { 0 } else { self.head };
        (0..self.len).map(move |offset| self.buf[(start + offset) % cap])
    }

    /// Materialize up to `max_samples` most recent samples sorted by `timestamp_ms`.
    pub fn recent_samples(&self, max_samples: usize) -> Vec<SignalSample> {
        if self.len == 0 || max_samples == 0 {
            return Vec::new();
        }
        let mut v: Vec<SignalSample> = self.iter_chronological().collect();
        v.sort_by_key(|s| s.timestamp_ms);
        if v.len() > max_samples {
            v.drain(0..(v.len() - max_samples));
        }
        v
    }

    /// Compute windowed statistic over `[anchor_ms - window_ms, anchor_ms]`.
    ///
    /// When `anchor_override_ms` is `None`, `anchor_ms` defaults to the latest
    /// sample's `timestamp_ms` so both live streams and historical replay queries
    /// evaluate deterministically against the series' clock.
    pub fn aggregate_window(
        &self,
        window_ms: i64,
        op: SignalWindowOp,
        anchor_override_ms: Option<i64>,
    ) -> Option<f64> {
        if self.len == 0 || window_ms < 0 {
            return None;
        }
        let anchor_ms = match anchor_override_ms {
            Some(a) => a,
            None => self.latest()?.timestamp_ms,
        };
        let cutoff_ms = anchor_ms.saturating_sub(window_ms);

        match op {
            SignalWindowOp::Avg => {
                let mut sum = 0.0_f64;
                let mut n = 0_usize;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        sum += s.value.as_f64();
                        n += 1;
                    }
                }
                if n == 0 { None } else { Some(sum / (n as f64)) }
            }
            SignalWindowOp::Sum => {
                let mut sum = 0.0_f64;
                let mut n = 0_usize;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        sum += s.value.as_f64();
                        n += 1;
                    }
                }
                if n == 0 { None } else { Some(sum) }
            }
            SignalWindowOp::Count => {
                let mut n = 0_usize;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        n += 1;
                    }
                }
                Some(n as f64)
            }
            SignalWindowOp::Max => {
                let mut best: Option<f64> = None;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        let val = s.value.as_f64();
                        best = Some(match best {
                            Some(cur) if cur >= val => cur,
                            _ => val,
                        });
                    }
                }
                best
            }
            SignalWindowOp::Min => {
                let mut best: Option<f64> = None;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        let val = s.value.as_f64();
                        best = Some(match best {
                            Some(cur) if cur <= val => cur,
                            _ => val,
                        });
                    }
                }
                best
            }
            SignalWindowOp::Slope => {
                // Ordinary Least Squares (OLS) linear regression slope dv/dt in
                // units per second across all samples inside `[cutoff_ms, anchor_ms]`.
                // Center timestamps around `anchor_ms` to avoid catastrophic cancellation.
                let mut n = 0_usize;
                let mut sum_t = 0.0_f64;
                let mut sum_y = 0.0_f64;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        let dt_sec = ((s.timestamp_ms - anchor_ms) as f64) * 1e-3;
                        sum_t += dt_sec;
                        sum_y += s.value.as_f64();
                        n += 1;
                    }
                }
                if n < 2 {
                    return None;
                }
                let mean_t = sum_t / (n as f64);
                let mean_y = sum_y / (n as f64);
                let mut cov_ty = 0.0_f64;
                let mut var_t = 0.0_f64;
                for s in self.iter_chronological() {
                    if s.timestamp_ms >= cutoff_ms && s.timestamp_ms <= anchor_ms {
                        let dt = ((s.timestamp_ms - anchor_ms) as f64) * 1e-3 - mean_t;
                        let dy = s.value.as_f64() - mean_y;
                        cov_ty += dt * dy;
                        var_t += dt * dt;
                    }
                }
                if var_t <= 1e-18 {
                    Some(0.0)
                } else {
                    Some(cov_ty / var_t)
                }
            }
        }
    }
}

/// First-class 1D Barycentric Kinematic State for a moving entity `m` along a
/// directed topology edge `carrier_edge_id` (`NDS-03b`, #2646).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct KinematicState {
    pub carrier_edge_id: EdgeId,
    /// Normalized 1D position along `carrier_edge_id` in `[0.0, 1.0]`.
    pub progress_alpha: f32,
    /// Scalar speed along the corridor (e.g. m/s or km/h in user domain units).
    pub velocity: f32,
    /// Compass heading in degrees `[0.0, 360.0)`.
    pub heading_deg: f32,
    /// Epoch timestamp in milliseconds of the latest position fix.
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy)]
struct KinematicEntry {
    state: KinematicState,
    last_dirty_seq: u64,
}

#[derive(Default)]
struct SignalShard {
    /// `packed_entity_key -> (channel -> ring_buffer)`
    series: FxHashMap<u64, HashMap<String, SignalRingBuffer>>,
    /// `moving_entity_id -> KinematicEntry`
    kinematics: FxHashMap<u64, KinematicEntry>,
}

impl SignalShard {
    fn push_signal(&mut self, key: u64, channel: &str, sample: SignalSample, seq: u64, cap: usize) {
        let channels = self.series.entry(key).or_default();
        if let Some(ring) = channels.get_mut(channel) {
            ring.push(sample, seq);
        } else {
            let mut ring = SignalRingBuffer::with_capacity(cap);
            ring.push(sample, seq);
            channels.insert(channel.to_string(), ring);
        }
    }

    /// Keep the newer fix: one that arrives late does not move the entity back.
    fn put_kinematic(&mut self, entity_id: u64, state: KinematicState, seq: u64) {
        match self.kinematics.get_mut(&entity_id) {
            Some(e) if e.state.updated_at_ms > state.updated_at_ms => {}
            Some(e) => {
                e.state = state;
                e.last_dirty_seq = e.last_dirty_seq.max(seq);
            }
            None => {
                self.kinematics.insert(entity_id, KinematicEntry { state, last_dirty_seq: seq });
            }
        }
    }
}

fn check_id(what: &str, id: u64) -> Result<(), String> {
    if id > MAX_SAFE_INT {
        return Err(format!("{what} {id} exceeds maximum {MAX_SAFE_INT}"));
    }
    Ok(())
}

fn check_timestamp(what: &str, ts: i64) -> Result<(), String> {
    if ts.unsigned_abs() > MAX_SAFE_INT {
        return Err(format!("{what} {ts} is outside ±{MAX_SAFE_INT}"));
    }
    Ok(())
}

/// The one set of limits for a signal tick, whatever door it came through.
fn check_signal(channel: &str, timestamp_ms: i64, value: SignalScalar) -> Result<(), String> {
    let allowed = |c: u8| c.is_ascii_alphanumeric() || b"_.:/-".contains(&c);
    if channel.is_empty() || channel.len() > MAX_CHANNEL_LEN || !channel.bytes().all(allowed) {
        return Err(format!(
            "invalid signal channel {channel:?}: expected 1..={MAX_CHANNEL_LEN} ASCII [A-Za-z0-9_.:/-] chars"
        ));
    }
    check_timestamp("signal timestamp_ms", timestamp_ms)?;
    let v = value.as_f64();
    if !(-MAX_SIGNAL_VALUE..=MAX_SIGNAL_VALUE).contains(&v) {
        return Err(format!("signal value {v} is outside ±{MAX_SIGNAL_VALUE}"));
    }
    Ok(())
}

/// The one set of limits for a kinematic tick. `contains` is false for NaN.
fn check_kinematic(k: &KinematicTickInput) -> Result<(), String> {
    check_id("kinematic entity_id", k.entity_id)?;
    check_id("kinematic carrier_edge_id", k.carrier_edge_id)?;
    if !(0.0..=1.0).contains(&k.progress_alpha) {
        return Err(format!(
            "kinematic progress_alpha must lie in [0.0, 1.0], got {}",
            k.progress_alpha
        ));
    }
    if !(-MAX_VELOCITY..=MAX_VELOCITY).contains(&k.velocity) {
        return Err(format!("kinematic velocity {} is outside ±{MAX_VELOCITY}", k.velocity));
    }
    if !(-360.0..=360.0).contains(&k.heading_deg) {
        return Err(format!("kinematic heading_deg {} is outside ±360", k.heading_deg));
    }
    check_timestamp("kinematic updated_at_ms", k.updated_at_ms)
}

/// The limits, over a whole batch.
pub(crate) fn check_batch(
    signals: &[SignalTickInput],
    kinematics: &[KinematicTickInput],
) -> Result<(), String> {
    for tick in signals {
        check_id("signal entity_id", tick.entity_id)?;
        check_signal(&tick.channel, tick.timestamp_ms, tick.value)?;
    }
    kinematics.iter().try_for_each(check_kinematic)
}

/// Why a batch was refused. Nothing of a refused batch is stored.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SignalIngestError {
    /// A tick is malformed or outside the limits.
    #[error("{0}")]
    Invalid(String),
    /// A tick names a node or relationship the graph does not have.
    #[error("{0}")]
    NotFound(String),
}

/// An integer field as JSON Schema defines one: `5.0` is the integer 5, and
/// clients whose numbers are all floating point send it that way.
pub(crate) fn json_i64<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    match SignalScalar::deserialize(d)? {
        SignalScalar::Integer(i) => Ok(i),
        SignalScalar::Float(f) if f.fract() == 0.0 && f.abs() <= MAX_SAFE_INT as f64 => Ok(f as i64),
        SignalScalar::Float(f) => Err(serde::de::Error::custom(format!(
            "expected an integer within ±{MAX_SAFE_INT}, got {f}"
        ))),
    }
}

/// [`json_i64`] for an id, which is not negative.
pub(crate) fn json_u64<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let i = json_i64(d)?;
    u64::try_from(i).map_err(|_| serde::de::Error::custom(format!("expected an id, got {i}")))
}

/// Wire format for one scalar telemetry tick in `POST /api/signals/ingest`,
/// NDJSON checkpoints, and SDK ingestion calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalTickInput {
    #[serde(default = "default_entity_type")]
    pub entity_type: String,
    #[serde(deserialize_with = "json_u64")]
    pub entity_id: u64,
    pub channel: String,
    #[serde(deserialize_with = "json_i64")]
    pub timestamp_ms: i64,
    pub value: SignalScalar,
}

fn default_entity_type() -> String {
    "node".to_string()
}

/// Wire format for one 1D barycentric kinematic update tick.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct KinematicTickInput {
    #[serde(deserialize_with = "json_u64")]
    pub entity_id: u64,
    #[serde(deserialize_with = "json_u64")]
    pub carrier_edge_id: u64,
    pub progress_alpha: f32,
    #[serde(default)]
    pub velocity: f32,
    #[serde(default)]
    pub heading_deg: f32,
    #[serde(deserialize_with = "json_i64")]
    pub updated_at_ms: i64,
}

/// Summary returned by batch ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalIngestReport {
    pub ingested_signals: usize,
    pub ingested_kinematics: usize,
    pub sequence: u64,
}

/// One coalesced dirty signal entry emitted in a [`SignalDeltaFrame`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DirtySignalDelta {
    pub entity_type: String,
    pub entity_id: u64,
    pub channel: String,
    pub timestamp_ms: i64,
    pub value: SignalScalar,
}

/// One coalesced dirty kinematic entry emitted in a [`SignalDeltaFrame`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DirtyKinematicDelta {
    pub entity_id: u64,
    pub carrier_edge_id: u64,
    pub progress_alpha: f32,
    pub velocity: f32,
    pub heading_deg: f32,
    pub updated_at_ms: i64,
}

/// Coalesced delta frame after `from_sequence`, holding every write up to
/// `to_sequence` (a value may already be newer, and then comes again next time), for `/api/subscribe` / `/api/signals/delta` (`VIS-14`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalDeltaFrame {
    pub from_sequence: u64,
    pub to_sequence: u64,
    pub signals: Vec<DirtySignalDelta>,
    pub kinematics: Vec<DirtyKinematicDelta>,
}

/// SplitMix64 mixer mapping a 64-bit entity key onto `[0, 64)`.
#[inline]
const fn shard_index(mut x: u64) -> usize {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x = x ^ (x >> 31);
    (x as usize) & SHARD_MASK
}

/// 64-way shard-striped Entity Signal & Kinematic Overlay Store (`NDS-03b`).
pub struct SignalOverlayStore {
    shards: Box<[CachePadded<RwLock<SignalShard>>; NUM_SHARDS]>,
    ring_capacity: usize,
    sequence: AtomicU64,
    /// Held shared from taking a sequence number until its data is in the
    /// shards, so that whoever holds it exclusively sees a sequence number with
    /// no write below it still on its way.
    in_flight: RwLock<()>,
    /// Bumped after every change is visible; see [`Self::generation`].
    generation: AtomicU64,
    /// Relationships deleted since positions were last checked against them.
    /// Dropping the positions on one is a scan, so many deletes share one.
    dead_carriers: Mutex<FxHashSet<u64>>,
    has_dead_carriers: AtomicBool,
    total_signal_ticks: AtomicU64,
    total_kinematic_ticks: AtomicU64,
    notify_tx: tokio::sync::watch::Sender<u64>,
}

impl Default for SignalOverlayStore {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for SignalOverlayStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignalOverlayStore")
            .field("ring_capacity", &self.ring_capacity)
            .field("sequence", &self.current_sequence())
            .field("total_signal_ticks", &self.total_signal_ticks())
            .field("total_kinematic_ticks", &self.total_kinematic_ticks())
            .finish()
    }
}

impl SignalOverlayStore {
    pub fn new() -> Self {
        Self::with_ring_capacity(DEFAULT_RING_CAPACITY)
    }

    pub fn with_ring_capacity(ring_capacity: usize) -> Self {
        let cap = ring_capacity.clamp(MIN_RING_CAPACITY, MAX_RING_CAPACITY);
        let shards_vec: Vec<CachePadded<RwLock<SignalShard>>> = (0..NUM_SHARDS)
            .map(|_| CachePadded(RwLock::new(SignalShard::default())))
            .collect();
        let shards: Box<[CachePadded<RwLock<SignalShard>>; NUM_SHARDS]> = match shards_vec.try_into() {
            Ok(arr) => arr,
            Err(_) => unreachable!(),
        };
        let (notify_tx, _) = tokio::sync::watch::channel(0_u64);
        Self {
            shards,
            ring_capacity: cap,
            sequence: AtomicU64::new(0),
            in_flight: RwLock::new(()),
            generation: AtomicU64::new(0),
            dead_carriers: Mutex::new(FxHashSet::default()),
            has_dead_carriers: AtomicBool::new(false),
            total_signal_ticks: AtomicU64::new(0),
            total_kinematic_ticks: AtomicU64::new(0),
            notify_tx,
        }
    }

    /// The sequence number of the last write, with every write up to it visible.
    /// Waits for writes in progress. It never goes back while the store lives.
    pub fn current_sequence(&self) -> u64 {
        let _settled = self.in_flight.write().unwrap_or_else(|p| p.into_inner());
        self.sequence.load(Ordering::Acquire)
    }

    /// Moves after every change to what this store answers, deletes included.
    /// An answer computed under one value and still under it afterwards may be
    /// cached for as long as the value stays.
    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Whether anything was ever recorded; a graph that uses no signals pays
    /// two loads for a delete.
    pub(crate) fn is_used(&self) -> bool {
        self.total_signal_ticks() > 0 || self.total_kinematic_ticks() > 0
    }

    fn shard_write(&self, idx: usize) -> std::sync::RwLockWriteGuard<'_, SignalShard> {
        self.shards[idx].0.write().unwrap_or_else(|p| p.into_inner())
    }

    /// Run `write` under a sequence number of its own, then announce it. In
    /// this order a sequence number is never seen before its data.
    fn commit(&self, write: impl FnOnce(u64)) -> u64 {
        self.drop_dead_carriers();
        let seq = {
            let _writing = self.in_flight.read().unwrap_or_else(|p| p.into_inner());
            let seq = self.sequence.fetch_add(1, Ordering::AcqRel) + 1;
            write(seq);
            seq
        };
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.notify_tx.send_if_modified(|announced| {
            let newer = seq > *announced;
            if newer {
                *announced = seq;
            }
            newer
        });
        seq
    }

    /// Drop what `entity` recorded. Its id is reused, and the next entity to
    /// take it must not answer for this one.
    pub(crate) fn forget(&self, entity: SignalEntity) {
        if !self.is_used() {
            return;
        }
        let key = entity.packed_key();
        self.shard_write(shard_index(key)).series.remove(&key);
        match entity {
            SignalEntity::Node(id) => {
                let id = id.as_u64();
                self.shard_write(shard_index(id)).kinematics.remove(&id);
            }
            SignalEntity::Edge(id) if self.total_kinematic_ticks() > 0 => {
                let full = {
                    let mut dead = self.dead_carriers.lock().unwrap_or_else(|p| p.into_inner());
                    dead.insert(id.as_u64());
                    self.has_dead_carriers.store(true, Ordering::Release);
                    dead.len() >= MAX_PENDING_CARRIERS
                };
                if full {
                    self.drop_dead_carriers();
                }
            }
            SignalEntity::Edge(_) => {}
        }
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// Drop everything, keeping the sequence number: a poller's position must
    /// not be ahead of the store.
    pub(crate) fn clear(&self) {
        if !self.is_used() {
            return;
        }
        for idx in 0..NUM_SHARDS {
            *self.shard_write(idx) = SignalShard::default();
        }
        self.dead_carriers.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// Drop positions on relationships deleted since the last call. Runs before
    /// any position is read or written, so none is seen on a deleted one.
    fn drop_dead_carriers(&self) {
        if !self.has_dead_carriers.load(Ordering::Acquire) {
            return;
        }
        let mut dead = self.dead_carriers.lock().unwrap_or_else(|p| p.into_inner());
        if !dead.is_empty() {
            for idx in 0..NUM_SHARDS {
                self.shard_write(idx)
                    .kinematics
                    .retain(|_, e| !dead.contains(&e.state.carrier_edge_id.as_u64()));
            }
            dead.clear();
        }
        self.has_dead_carriers.store(false, Ordering::Release);
    }

    /// Total scalar telemetry ticks ingested since store creation.
    #[inline]
    pub fn total_signal_ticks(&self) -> u64 {
        self.total_signal_ticks.load(Ordering::Relaxed)
    }

    /// Total 1D kinematic updates ingested since store creation.
    #[inline]
    pub fn total_kinematic_ticks(&self) -> u64 {
        self.total_kinematic_ticks.load(Ordering::Relaxed)
    }

    /// Subscribe to zero-copy sequence wakeups for real-time change feeds (`VIS-14`).
    pub fn subscribe_sequence(&self) -> tokio::sync::watch::Receiver<u64> {
        self.notify_tx.subscribe()
    }

    /// Record a single scalar measurement on `entity` and `channel` without
    /// acquiring `&mut GraphStore` or disturbing CSR adjacency segments.
    pub fn record_signal(
        &self,
        entity: SignalEntity,
        channel: &str,
        timestamp_ms: i64,
        value: SignalScalar,
    ) -> Result<u64, String> {
        check_signal(channel, timestamp_ms, value)?;
        check_id("signal entity_id", entity.raw_id())?;
        let key = entity.packed_key();
        let sample = SignalSample { timestamp_ms, value };
        let seq = self.commit(|seq| {
            self.total_signal_ticks.fetch_add(1, Ordering::Relaxed);
            self.shard_write(shard_index(key))
                .push_signal(key, channel, sample, seq, self.ring_capacity);
        });
        Ok(seq)
    }

    /// Update a moving entity's 1D barycentric edge-progress coordinate in O(1).
    pub fn update_kinematic(
        &self,
        entity_id: u64,
        carrier_edge_id: EdgeId,
        progress_alpha: f32,
        velocity: f32,
        heading_deg: f32,
        updated_at_ms: i64,
    ) -> Result<u64, String> {
        check_kinematic(&KinematicTickInput {
            entity_id,
            carrier_edge_id: carrier_edge_id.as_u64(),
            progress_alpha,
            velocity,
            heading_deg,
            updated_at_ms,
        })?;
        let state = KinematicState {
            carrier_edge_id,
            progress_alpha,
            velocity,
            heading_deg: heading_deg.rem_euclid(360.0),
            updated_at_ms,
        };
        let seq = self.commit(|seq| {
            self.total_kinematic_ticks.fetch_add(1, Ordering::Relaxed);
            self.shard_write(shard_index(entity_id)).put_kinematic(entity_id, state, seq);
        });
        Ok(seq)
    }

    /// High-throughput shard-grouped batch ingestion.
    ///
    /// Validates every tick upfront (atomic all-or-nothing validation), assigns
    /// one batch sequence number, partitions ticks across the 64 shards so each
    /// touched shard lock is acquired at most once, and emits one coalesced
    /// wakeup notification.
    pub fn ingest_batch(
        &self,
        signals: &[SignalTickInput],
        kinematics: &[KinematicTickInput],
    ) -> Result<SignalIngestReport, String> {
        if signals.is_empty() && kinematics.is_empty() {
            return Ok(SignalIngestReport {
                ingested_signals: 0,
                ingested_kinematics: 0,
                sequence: self.current_sequence(),
            });
        }

        // 1. Validate all inputs before mutating any shard.
        check_batch(signals, kinematics)?;
        let mut parsed_signals: Vec<(usize, u64, &str, SignalSample)> =
            Vec::with_capacity(signals.len());
        for tick in signals {
            let entity = SignalEntity::parse(&tick.entity_type, tick.entity_id)?;
            let key = entity.packed_key();
            parsed_signals.push((
                shard_index(key),
                key,
                tick.channel.as_str(),
                SignalSample {
                    timestamp_ms: tick.timestamp_ms,
                    value: tick.value,
                },
            ));
        }

        let mut parsed_kinematics: Vec<(usize, u64, KinematicState)> =
            Vec::with_capacity(kinematics.len());
        for k in kinematics {
            parsed_kinematics.push((
                shard_index(k.entity_id),
                k.entity_id,
                KinematicState {
                    carrier_edge_id: EdgeId::new(k.carrier_edge_id),
                    progress_alpha: k.progress_alpha,
                    velocity: k.velocity,
                    heading_deg: k.heading_deg.rem_euclid(360.0),
                    updated_at_ms: k.updated_at_ms,
                },
            ));
        }

        // 2. Partition by shard so each shard write lock is acquired once.
        let seq = self.commit(|seq| {
            self.total_signal_ticks
                .fetch_add(signals.len() as u64, Ordering::Relaxed);
            self.total_kinematic_ticks
                .fetch_add(kinematics.len() as u64, Ordering::Relaxed);
            if parsed_signals.len() + parsed_kinematics.len() <= 8 {
                for (sidx, key, ch, sample) in parsed_signals {
                    self.shard_write(sidx).push_signal(key, ch, sample, seq, self.ring_capacity);
                }
                for (sidx, eid, state) in parsed_kinematics {
                    self.shard_write(sidx).put_kinematic(eid, state, seq);
                }
                return;
            }
            let mut sig_buckets: Vec<Vec<(u64, &str, SignalSample)>> =
                (0..NUM_SHARDS).map(|_| Vec::new()).collect();
            for (sidx, key, ch, sample) in parsed_signals {
                sig_buckets[sidx].push((key, ch, sample));
            }
            let mut kin_buckets: Vec<Vec<(u64, KinematicState)>> =
                (0..NUM_SHARDS).map(|_| Vec::new()).collect();
            for (sidx, eid, state) in parsed_kinematics {
                kin_buckets[sidx].push((eid, state));
            }
            for sidx in 0..NUM_SHARDS {
                if sig_buckets[sidx].is_empty() && kin_buckets[sidx].is_empty() {
                    continue;
                }
                let mut shard = self.shard_write(sidx);
                for &(key, ch, sample) in &sig_buckets[sidx] {
                    shard.push_signal(key, ch, sample, seq, self.ring_capacity);
                }
                for &(eid, state) in &kin_buckets[sidx] {
                    shard.put_kinematic(eid, state, seq);
                }
            }
        });

        Ok(SignalIngestReport {
            ingested_signals: signals.len(),
            ingested_kinematics: kinematics.len(),
            sequence: seq,
        })
    }

    /// Read the latest scalar sample for `(entity, channel)`.
    pub fn last_sample(&self, entity: SignalEntity, channel: &str) -> Option<SignalSample> {
        let key = entity.packed_key();
        let idx = shard_index(key);
        let guard = self.shards[idx]
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.series.get(&key)?.get(channel)?.latest()
    }

    /// Compute a windowed statistic over `(entity, channel)`.
    pub fn window_aggregate(
        &self,
        entity: SignalEntity,
        channel: &str,
        window_ms: i64,
        op: SignalWindowOp,
        anchor_override_ms: Option<i64>,
    ) -> Option<f64> {
        let key = entity.packed_key();
        let idx = shard_index(key);
        let guard = self.shards[idx]
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .series
            .get(&key)?
            .get(channel)?
            .aggregate_window(window_ms, op, anchor_override_ms)
    }

    /// Materialize the stored series samples for `(entity, channel)` in
    /// chronological order (`[[timestamp_ms, value], ...]`).
    pub fn series_samples(&self, entity: SignalEntity, channel: &str) -> Vec<SignalSample> {
        let key = entity.packed_key();
        let idx = shard_index(key);
        let guard = self.shards[idx]
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.series.get(&key).and_then(|m| m.get(channel)) {
            Some(ring) => ring.recent_samples(ring.capacity()),
            None => Vec::new(),
        }
    }

    /// Read the latest 1D barycentric kinematic state for `entity_id`.
    pub fn kinematic_state(&self, entity_id: u64) -> Option<KinematicState> {
        self.drop_dead_carriers();
        let idx = shard_index(entity_id);
        let guard = self.shards[idx]
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.kinematics.get(&entity_id).map(|e| e.state)
    }

    /// Collect a coalesced delta frame of every signal channel and kinematic
    /// entity dirtied strictly after `since_sequence` (`VIS-14`).
    ///
    /// If an entity received 1,000 updates between `since_sequence` and now,
    /// only its latest value/coordinate is emitted once in the delta frame.
    ///
    /// Every write up to `to_sequence` is in the frame, so polling again from
    /// `to_sequence` misses nothing. A `since_sequence` past the end is from
    /// before a restart and is answered with everything, from 0. What a deleted
    /// entity recorded just stops coming; there is no frame for its removal.
    pub fn drain_delta_frame(&self, since_sequence: u64) -> SignalDeltaFrame {
        self.drop_dead_carriers();
        let to_sequence = self.current_sequence();
        let since_sequence = if since_sequence > to_sequence { 0 } else { since_sequence };
        if since_sequence == to_sequence {
            return SignalDeltaFrame {
                from_sequence: since_sequence,
                to_sequence,
                signals: Vec::new(),
                kinematics: Vec::new(),
            };
        }

        let mut signals = Vec::new();
        let mut kinematics = Vec::new();

        for shard in self.shards.iter() {
            let guard = shard
                .0
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (&packed_key, channels) in &guard.series {
                let entity = SignalEntity::from_packed_key(packed_key);
                for (channel, ring) in channels {
                    if ring.last_dirty_seq > since_sequence {
                        if let Some(latest) = ring.latest() {
                            signals.push(DirtySignalDelta {
                                entity_type: entity.entity_type_str().to_string(),
                                entity_id: entity.raw_id(),
                                channel: channel.clone(),
                                timestamp_ms: latest.timestamp_ms,
                                value: latest.value,
                            });
                        }
                    }
                }
            }
            for (&entity_id, entry) in &guard.kinematics {
                if entry.last_dirty_seq > since_sequence {
                    kinematics.push(DirtyKinematicDelta {
                        entity_id,
                        carrier_edge_id: entry.state.carrier_edge_id.as_u64(),
                        progress_alpha: entry.state.progress_alpha,
                        velocity: entry.state.velocity,
                        heading_deg: entry.state.heading_deg,
                        updated_at_ms: entry.state.updated_at_ms,
                    });
                }
            }
        }

        signals.sort_by(|a, b| {
            a.entity_type
                .cmp(&b.entity_type)
                .then_with(|| a.entity_id.cmp(&b.entity_id))
                .then_with(|| a.channel.cmp(&b.channel))
        });
        kinematics.sort_by_key(|k| k.entity_id);

        SignalDeltaFrame {
            from_sequence: since_sequence,
            to_sequence,
            signals,
            kinematics,
        }
    }

    /// Export a sampled NDJSON checkpoint (`max_samples_per_series` most recent
    /// samples per channel plus every current kinematic state) for durable
    /// checkpoint/restore without per-tick WAL amplification.
    pub fn export_checkpoint_ndjson(&self, max_samples_per_series: usize) -> String {
        self.drop_dead_carriers();
        let cap = max_samples_per_series.max(1);
        let mut lines = Vec::new();
        for shard in self.shards.iter() {
            let guard = shard
                .0
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (&packed_key, channels) in &guard.series {
                let entity = SignalEntity::from_packed_key(packed_key);
                for (channel, ring) in channels {
                    for sample in ring.recent_samples(cap) {
                        let rec = serde_json::json!({
                            "kind": "signal",
                            "entity_type": entity.entity_type_str(),
                            "entity_id": entity.raw_id(),
                            "channel": channel,
                            "timestamp_ms": sample.timestamp_ms,
                            "value": sample.value,
                        });
                        lines.push(rec.to_string());
                    }
                }
            }
            for (&entity_id, entry) in &guard.kinematics {
                let rec = serde_json::json!({
                    "kind": "kinematic",
                    "entity_id": entity_id,
                    "carrier_edge_id": entry.state.carrier_edge_id.as_u64(),
                    "progress_alpha": entry.state.progress_alpha,
                    "velocity": entry.state.velocity,
                    "heading_deg": entry.state.heading_deg,
                    "updated_at_ms": entry.state.updated_at_ms,
                });
                lines.push(rec.to_string());
            }
        }
        lines.join("\n")
    }

    /// Parse and ingest an NDJSON stream of mixed signal and kinematic ticks.
    ///
    /// Lines containing `"carrier_edge_id"` (or `"kind": "kinematic"`) parse as
    /// [`KinematicTickInput`]; lines containing `"channel"` parse as
    /// [`SignalTickInput`]. Blank lines are skipped.
    pub fn ingest_ndjson(&self, body: &str) -> Result<SignalIngestReport, String> {
        let (signals, kinematics) = Self::parse_ndjson(body, usize::MAX)?;
        self.ingest_batch(&signals, &kinematics)
    }

    /// The parsing half of [`Self::ingest_ndjson`], refusing more than
    /// `max_items` ticks of either kind.
    pub(crate) fn parse_ndjson(
        body: &str,
        max_items: usize,
    ) -> Result<(Vec<SignalTickInput>, Vec<KinematicTickInput>), String> {
        let mut signals = Vec::new();
        let mut kinematics = Vec::new();

        for (idx, raw_line) in body.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let val: serde_json::Value = serde_json::from_str(line)
                .map_err(|e| format!("invalid NDJSON on line {}: {e}", idx + 1))?;
            if !val.is_object() {
                return Err(format!("NDJSON line {} is not an object", idx + 1));
            }
            let is_kinematic = val
                .get("kind")
                .and_then(|k| k.as_str())
                .is_some_and(|k| k.eq_ignore_ascii_case("kinematic"))
                || val.get("carrier_edge_id").is_some();
            if is_kinematic {
                let k: KinematicTickInput = serde_json::from_value(val)
                    .map_err(|e| format!("invalid kinematic tick on line {}: {e}", idx + 1))?;
                kinematics.push(k);
            } else {
                let s: SignalTickInput = serde_json::from_value(val)
                    .map_err(|e| format!("invalid signal tick on line {}: {e}", idx + 1))?;
                signals.push(s);
            }
            if signals.len() > max_items || kinematics.len() > max_items {
                return Err(format!("batch exceeds maximum {max_items} items"));
            }
        }

        Ok((signals, kinematics))
    }
}
