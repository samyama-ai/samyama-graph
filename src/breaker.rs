//! Circuit-breakers for the services the engine calls out to: embedding and
//! language-model providers (#2220).
//!
//! When Ollama is down or stalled, every call to it costs the caller a full
//! timeout to learn the same thing. After [`FAILURES_TO_OPEN`] failures in a
//! row the breaker opens, and callers are told at once: what is unavailable,
//! why, and when to try again. When that time is up one call goes through to
//! see; if it works the breaker closes, and if not the wait doubles, up to
//! [`MAX_WAIT`].
//!
//! **What counts as a failure** is the service not answering: no connection, a
//! timeout, or a 5xx. A 4xx is an answer -- a wrong key or model name, or too
//! many requests -- and closes the breaker, because waiting would not help the
//! next caller.
//!
//! **Background work is never refused.** Embedding nodes as they load has
//! nobody waiting, and a refused node would stay without an embedding. Such
//! calls report how they went and always go through.
//!
//! State is per process and per service address: tenants that share a
//! provider's address share what is known about it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use crate::clock::{Duration, Instant};

use crate::outbound::{RequestBuilder, StatusCode};
use serde_json::{json, Value};

/// Failures in a row that open the breaker.
pub const FAILURES_TO_OPEN: u32 = 3;

/// How long the breaker stays open the first time.
pub const FIRST_WAIT: Duration = Duration::from_secs(5);

/// The longest it stays open between tries.
pub const MAX_WAIT: Duration = Duration::from_secs(60);

/// What a caller is told to wait while another caller's try is under way.
const WAIT_FOR_PROBE: Duration = Duration::from_secs(1);

/// Time to connect. A service that is off answers, or fails to, in far less;
/// the rest of a request's timeout is for the model to think.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Addresses remembered. Past it, those that are answering are forgotten.
const MAX_BREAKERS: usize = 1024;

/// A service that is not answering, as a caller is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable {
    /// The service, e.g. `embedding (Ollama)`. Not its address.
    pub backend: String,
    pub reason: String,
    /// When a call may go through again; 0 when the next one may.
    pub retry_after: Duration,
}

impl Unavailable {
    /// `backend`, `alive`, `reason` and `retry_after_ms`.
    pub fn to_json(&self) -> Value {
        json!({
            "backend": self.backend,
            "alive": false,
            "reason": self.reason,
            "retry_after_ms": self.retry_after.as_millis() as u64,
        })
    }

    /// The `Retry-After` header's value: whole seconds, rounded up.
    pub fn retry_after_secs(&self) -> u64 {
        self.retry_after.as_millis().div_ceil(1000) as u64
    }
}

impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} is not answering ({}); try again in {} ms", self.backend, self.reason, self.retry_after.as_millis())
    }
}

#[derive(Debug, Default)]
struct State {
    /// In a row.
    failures: u32,
    open: Option<Open>,
    /// Whether any call has said how it went: until then nothing is known.
    known: bool,
}

#[derive(Debug)]
struct Open {
    until: Instant,
    wait: Duration,
    reason: String,
    /// A call is under way to see whether the service is back.
    probing: bool,
}

/// One service's breaker.
#[derive(Debug)]
pub struct Breaker {
    backend: String,
    state: Mutex<State>,
}

impl Breaker {
    pub fn new(backend: impl Into<String>) -> Self {
        Breaker { backend: backend.into(), state: Mutex::default() }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update leaves the state whole, so a panic elsewhere does not
        // spoil it.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// May a call go out? The permit makes it and reports how it went.
    pub fn admit(self: &Arc<Self>) -> Result<Permit, Unavailable> {
        self.admit_at(Instant::now())
    }

    fn admit_at(self: &Arc<Self>, now: Instant) -> Result<Permit, Unavailable> {
        let mut state = self.lock();
        let mut probe = false;
        if let Some(open) = state.open.as_mut() {
            if now < open.until || open.probing {
                let left = open.until.saturating_duration_since(now);
                return Err(Unavailable {
                    backend: self.backend.clone(),
                    reason: open.reason.clone(),
                    retry_after: if left.is_zero() { WAIT_FOR_PROBE } else { left },
                });
            }
            open.probing = true;
            probe = true;
        }
        Ok(self.permit(probe))
    }

    /// A permit for work nobody is waiting on: it reports, and is not refused.
    pub fn admit_background(self: &Arc<Self>) -> Permit {
        self.permit(false)
    }

    fn permit(self: &Arc<Self>, probe: bool) -> Permit {
        Permit { breaker: self.clone(), probe, reported: AtomicBool::new(false) }
    }

    /// Why callers are being refused, or `None` when they are not.
    pub fn unavailable(&self) -> Option<Unavailable> {
        self.unavailable_at(Instant::now())
    }

    fn unavailable_at(&self, now: Instant) -> Option<Unavailable> {
        self.lock().open.as_ref().map(|open| Unavailable {
            backend: self.backend.clone(),
            reason: open.reason.clone(),
            retry_after: open.until.saturating_duration_since(now),
        })
    }

    /// Report an outcome without a call.
    #[cfg(test)]
    pub(crate) fn report_for_test(&self, ok: bool) {
        if ok {
            self.succeeded();
        } else {
            self.failed_at("test".into(), false, Instant::now());
        }
    }

    fn succeeded(&self) {
        let mut state = self.lock();
        state.known = true;
        state.failures = 0;
        if state.open.take().is_some() {
            tracing::info!("{} is answering again", self.backend);
        }
    }

    fn failed_at(&self, reason: String, probe: bool, now: Instant) {
        let mut state = self.lock();
        state.known = true;
        state.failures = state.failures.saturating_add(1);
        let failures = state.failures;
        match state.open.as_mut() {
            Some(open) if probe => {
                open.wait = (open.wait * 2).min(MAX_WAIT);
                open.until = now + open.wait;
                open.probing = false;
                open.reason = reason;
            }
            // A call that was already out when it opened: nothing new.
            Some(_) => {}
            None if failures >= FAILURES_TO_OPEN => {
                tracing::warn!("{} is not answering ({reason}); refusing calls for {FIRST_WAIT:?}", self.backend);
                state.open = Some(Open { until: now + FIRST_WAIT, wait: FIRST_WAIT, reason, probing: false });
            }
            None => {}
        }
    }
}

/// Leave to make a call. Dropped without a report -- the caller went away --
/// it lets another caller try.
#[derive(Debug)]
pub struct Permit {
    breaker: Arc<Breaker>,
    probe: bool,
    reported: AtomicBool,
}

/// A service's whole answer.
#[derive(Debug)]
pub struct Answer {
    pub status: StatusCode,
    pub body: Vec<u8>,
}

impl Answer {
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.body)
    }
}

impl Permit {
    /// Send `request` and read the whole answer, reporting how it went. The
    /// error is fit to show a caller: it leaves out the address.
    pub async fn send(&self, request: RequestBuilder) -> Result<Answer, String> {
        let answer = async {
            let response = request.send().await?;
            let status = response.status();
            Ok::<_, crate::outbound::Error>(Answer { status, body: response.bytes().await?.to_vec() })
        };
        match answer.await {
            Ok(a) => {
                if a.status.is_server_error() {
                    self.failed(format!("it answered {}", a.status));
                } else {
                    self.succeeded();
                }
                Ok(a)
            }
            Err(e) => {
                let why = describe(e);
                self.failed(why.clone());
                Err(why)
            }
        }
    }

    fn succeeded(&self) {
        self.reported.store(true, Ordering::Relaxed);
        self.breaker.succeeded();
    }

    fn failed(&self, reason: String) {
        // Only a probe's first report moves the wait: a batch sends several.
        let first = !self.reported.swap(true, Ordering::Relaxed);
        self.breaker.failed_at(reason, self.probe && first, Instant::now());
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.probe && !self.reported.load(Ordering::Relaxed) {
            if let Some(open) = self.breaker.lock().open.as_mut() {
                open.probing = false;
            }
        }
    }
}

/// What went wrong, without the address it went wrong at.
fn describe(e: crate::outbound::Error) -> String {
    if e.is_timeout() {
        return if e.is_connect() { "no connection in time" } else { "no answer in time" }.into();
    }
    let e = e.without_url();
    // The first message is general ("error sending request"); the last says
    // why ("Connection refused").
    let mut last: &dyn std::error::Error = &e;
    while let Some(source) = last.source() {
        last = source;
    }
    let (what, why) = (e.to_string(), last.to_string());
    if what == why { what } else { format!("{what}: {why}") }
}

type Registry = Mutex<HashMap<(String, String), Arc<Breaker>>>;

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// The breaker for `backend` at `address`, one for all its callers.
pub fn for_backend(backend: &str, address: &str) -> Arc<Breaker> {
    let mut all = registry().lock().unwrap_or_else(|e| e.into_inner());
    if all.len() >= MAX_BREAKERS {
        all.retain(|_, b| b.lock().open.is_some());
    }
    all.entry((backend.to_string(), address.to_string())).or_insert_with(|| Arc::new(Breaker::new(backend))).clone()
}

/// Every service that has answered, or failed to, since the process started, by name: `alive`, and for
/// one that is not, why and when to try again. Addresses are left out.
pub fn report() -> Value {
    let all = registry().lock().unwrap_or_else(|e| e.into_inner());
    let mut backends: Vec<Value> = all
        .values()
        .filter(|b| b.lock().known)
        .map(|b| match b.unavailable() {
            Some(u) => u.to_json(),
            None => json!({"backend": b.backend, "alive": true}),
        })
        .collect();
    backends.sort_by_key(Value::to_string);
    json!({"backends": backends})
}

#[cfg(test)]
#[path = "breaker_tests.rs"]
mod tests;
