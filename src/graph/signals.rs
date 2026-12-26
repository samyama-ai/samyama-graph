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

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use rustc_hash::FxHashMap;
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

    /// Push a sample in O(1) without heap allocation.
    #[inline]
    pub fn push(&mut self, sample: SignalSample, seq: u64) {
        let cap = self.buf.len();
        if cap == 0 {
            return;
        }
        self.buf[self.head] = sample;
        self.head = (self.head + 1) % cap;
        if self.len < cap {
            self.len += 1;
        }
        self.last_dirty_seq = seq;
    }

    /// Return the sample with the maximum timestamp (fast O(1) when monotonic,
    /// fallback scan only if out-of-order samples were pushed).
    #[inline]
    pub fn latest(&self) -> Option<SignalSample> {
        if self.len == 0 {
            return None;
        }
        let cap = self.buf.len();
        let newest_idx = (self.head + cap - 1) % cap;
        let newest = self.buf[newest_idx];
        if self.len == 1 {
            return Some(newest);
        }
        let prev_idx = (self.head + cap - 2) % cap;
        if newest.timestamp_ms >= self.buf[prev_idx].timestamp_ms {
            return Some(newest);
        }
        let mut best = newest;
        for s in self.iter_chronological() {
            if s.timestamp_ms > best.timestamp_ms {
                best = s;
            }
        }
        Some(best)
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

/// Wire format for one scalar telemetry tick in `POST /api/signals/ingest`,
/// NDJSON checkpoints, and SDK ingestion calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalTickInput {
    #[serde(default = "default_entity_type")]
    pub entity_type: String,
    pub entity_id: u64,
    pub channel: String,
    pub timestamp_ms: i64,
    pub value: SignalScalar,
}

fn default_entity_type() -> String {
    "node".to_string()
}

/// Wire format for one 1D barycentric kinematic update tick.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct KinematicTickInput {
    pub entity_id: u64,
    pub carrier_edge_id: u64,
    pub progress_alpha: f32,
    #[serde(default)]
    pub velocity: f32,
    #[serde(default)]
    pub heading_deg: f32,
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

/// Coalesced delta frame between `from_sequence` (exclusive) and `to_sequence`
/// (inclusive) for `/api/subscribe` / `/api/signals/delta` (`VIS-14`).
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
            total_signal_ticks: AtomicU64::new(0),
            total_kinematic_ticks: AtomicU64::new(0),
            notify_tx,
        }
    }

    /// Monotonic overlay sequence number bumped on every signal or kinematic write.
    #[inline]
    pub fn current_sequence(&self) -> u64 {
        self.sequence.load(Ordering::Acquire)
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

    #[inline]
    fn next_sequence_and_notify(&self) -> u64 {
        let seq = self.sequence.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.notify_tx.send(seq);
        seq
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
        if channel.trim().is_empty() {
            return Err("signal channel name must not be empty".to_string());
        }
        if !value.is_finite() {
            return Err("signal value must be finite".to_string());
        }
        let seq = self.sequence.fetch_add(1, Ordering::AcqRel) + 1;
        let key = entity.packed_key();
        let idx = shard_index(key);
        let mut guard = self.shards[idx]
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entity_map = guard.series.entry(key).or_default();
        if let Some(ring) = entity_map.get_mut(channel) {
            ring.push(SignalSample { timestamp_ms, value }, seq);
        } else {
            let mut ring = SignalRingBuffer::with_capacity(self.ring_capacity);
            ring.push(SignalSample { timestamp_ms, value }, seq);
            entity_map.insert(channel.to_string(), ring);
        }
        drop(guard);
        self.total_signal_ticks.fetch_add(1, Ordering::Relaxed);
        let _ = self.notify_tx.send(seq);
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
        if !progress_alpha.is_finite() || !(0.0..=1.0).contains(&progress_alpha) {
            return Err(format!(
                "kinematic progress_alpha must lie in [0.0, 1.0], got {progress_alpha}"
            ));
        }
        if !velocity.is_finite() || !heading_deg.is_finite() {
            return Err("kinematic velocity and heading_deg must be finite".to_string());
        }
        let seq = self.sequence.fetch_add(1, Ordering::AcqRel) + 1;
        let idx = shard_index(entity_id);
        let state = KinematicState {
            carrier_edge_id,
            progress_alpha,
            velocity,
            heading_deg: heading_deg.rem_euclid(360.0),
            updated_at_ms,
        };
        let mut guard = self.shards[idx]
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.kinematics.insert(
            entity_id,
            KinematicEntry {
                state,
                last_dirty_seq: seq,
            },
        );
        drop(guard);
        self.total_kinematic_ticks.fetch_add(1, Ordering::Relaxed);
        let _ = self.notify_tx.send(seq);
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
        let mut parsed_signals: Vec<(usize, u64, &str, SignalSample)> =
            Vec::with_capacity(signals.len());
        for tick in signals {
            if tick.channel.trim().is_empty() {
                return Err("signal channel name must not be empty".to_string());
            }
            if !tick.value.is_finite() {
                return Err(format!(
                    "signal value for channel {:?} on entity {} must be finite",
                    tick.channel, tick.entity_id
                ));
            }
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
            if !k.progress_alpha.is_finite() || !(0.0..=1.0).contains(&k.progress_alpha) {
                return Err(format!(
                    "kinematic progress_alpha for entity {} must lie in [0.0, 1.0], got {}",
                    k.entity_id, k.progress_alpha
                ));
            }
            if !k.velocity.is_finite() || !k.heading_deg.is_finite() {
                return Err(format!(
                    "kinematic velocity and heading_deg for entity {} must be finite",
                    k.entity_id
                ));
            }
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
        let seq = self.next_sequence_and_notify();
        if parsed_signals.len() + parsed_kinematics.len() <= 8 {
            for (sidx, key, ch, sample) in parsed_signals {
                let mut guard = self.shards[sidx]
                    .0
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let entity_map = guard.series.entry(key).or_default();
                if let Some(ring) = entity_map.get_mut(ch) {
                    ring.push(sample, seq);
                } else {
                    let mut ring = SignalRingBuffer::with_capacity(self.ring_capacity);
                    ring.push(sample, seq);
                    entity_map.insert(ch.to_string(), ring);
                }
            }
            for (sidx, eid, state) in parsed_kinematics {
                let mut guard = self.shards[sidx]
                    .0
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.kinematics.insert(
                    eid,
                    KinematicEntry {
                        state,
                        last_dirty_seq: seq,
                    },
                );
            }
        } else {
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
                let mut guard = self.shards[sidx]
                    .0
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for &(key, ch, sample) in &sig_buckets[sidx] {
                    let entity_map = guard.series.entry(key).or_default();
                    if let Some(ring) = entity_map.get_mut(ch) {
                        ring.push(sample, seq);
                    } else {
                        let mut ring = SignalRingBuffer::with_capacity(self.ring_capacity);
                        ring.push(sample, seq);
                        entity_map.insert(ch.to_string(), ring);
                    }
                }
                for &(eid, state) in &kin_buckets[sidx] {
                    guard.kinematics.insert(
                        eid,
                        KinematicEntry {
                            state,
                            last_dirty_seq: seq,
                        },
                    );
                }
            }
        }

        if !signals.is_empty() {
            self.total_signal_ticks
                .fetch_add(signals.len() as u64, Ordering::Relaxed);
        }
        if !kinematics.is_empty() {
            self.total_kinematic_ticks
                .fetch_add(kinematics.len() as u64, Ordering::Relaxed);
        }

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
    pub fn drain_delta_frame(&self, since_sequence: u64) -> SignalDeltaFrame {
        let to_sequence = self.current_sequence();
        if since_sequence >= to_sequence {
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
                    if ring.last_dirty_seq > since_sequence && ring.last_dirty_seq <= to_sequence {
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
                if entry.last_dirty_seq > since_sequence && entry.last_dirty_seq <= to_sequence {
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
        let mut signals = Vec::new();
        let mut kinematics = Vec::new();

        for (idx, raw_line) in body.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let val: serde_json::Value = serde_json::from_str(line)
                .map_err(|e| format!("invalid NDJSON on line {}: {e}", idx + 1))?;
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
        }

        self.ingest_batch(&signals, &kinematics)
    }
}
