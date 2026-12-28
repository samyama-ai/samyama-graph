//! Alerts, as Alertmanager and Prometheus publish them.
//!
//! Accepted, in JSON or one document per line:
//! - an Alertmanager webhook payload, `{"alerts": [...]}`;
//! - Prometheus's `GET /api/v1/alerts`, `{"data": {"alerts": [...]}}`;
//! - Alertmanager's `GET /api/v2/alerts`, a bare array;
//! - a single alert object.
//!
//! An alert is identified by its labels; its time by `startsAt` (Alertmanager)
//! or `activeAt` (Prometheus), and `endsAt` when it has resolved.

use serde_json::Value as J;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub struct Alert {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    /// `firing`, `resolved`, `active`, `pending`, `suppressed`, ...
    pub status: String,
    pub starts_at: Option<String>,
    pub ends_at: Option<String>,
    pub fingerprint: Option<String>,
}

fn string_map(v: Option<&J>) -> BTreeMap<String, String> {
    v.and_then(J::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| v.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn text(v: &J, key: &str) -> Option<String> {
    v.get(key)
        .and_then(J::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Alertmanager sets `endsAt` to the zero time while an alert is firing.
fn real_time(t: Option<String>) -> Option<String> {
    t.filter(|t| !t.starts_with("0001-01-01"))
}

fn alert(v: &J) -> Option<Alert> {
    let labels = string_map(v.get("labels"));
    if labels.is_empty() {
        return None;
    }
    let status = text(v, "status")
        .or_else(|| {
            v.pointer("/status/state")
                .and_then(J::as_str)
                .map(str::to_string)
        })
        .or_else(|| text(v, "state"))
        .unwrap_or_default();
    Some(Alert {
        labels,
        annotations: string_map(v.get("annotations")),
        status,
        starts_at: real_time(text(v, "startsAt").or_else(|| text(v, "activeAt"))),
        ends_at: real_time(text(v, "endsAt")),
        fingerprint: text(v, "fingerprint"),
    })
}

fn alerts_in(doc: &J, out: &mut Vec<Alert>, skipped: &mut usize) {
    let list = doc
        .get("alerts")
        .or_else(|| doc.pointer("/data/alerts"))
        .and_then(J::as_array)
        .or_else(|| doc.as_array());
    match list {
        Some(items) => {
            for a in items {
                match alert(a) {
                    Some(x) => out.push(x),
                    None => *skipped += 1,
                }
            }
        }
        None => match alert(doc) {
            Some(x) => out.push(x),
            None => *skipped += 1,
        },
    }
}

/// Every alert in `text`, and a note for what could not be read.
pub fn parse(text: &str) -> (Vec<Alert>, Vec<String>) {
    let mut out = Vec::new();
    let mut errors = Vec::new();
    let mut skipped = 0;
    if let Ok(doc) = serde_json::from_str::<J>(text) {
        alerts_in(&doc, &mut out, &mut skipped);
    } else {
        for (n, line) in text
            .lines()
            .enumerate()
            .filter(|(_, l)| !l.trim().is_empty())
        {
            match serde_json::from_str::<J>(line) {
                Ok(doc) => alerts_in(&doc, &mut out, &mut skipped),
                Err(e) => errors.push(format!("line {}: not JSON: {e}", n + 1)),
            }
        }
    }
    if skipped > 0 {
        errors.push(format!(
            "{skipped} entries with no labels, which is not an alert"
        ));
    }
    (out, errors)
}

/// Milliseconds since the epoch for an RFC 3339 time.
pub fn epoch_ms(t: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(t)
        .ok()
        .map(|d| d.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_prometheus_api_and_bare_array_all_read() {
        let webhook = r#"{"version":"4","status":"firing","alerts":[{"status":"firing","labels":{"alertname":"HighLatency","pod":"cart-1","namespace":"shop"},
            "annotations":{"summary":"p99 over 1s"},"startsAt":"2026-11-30T10:00:00Z","endsAt":"0001-01-01T00:00:00Z","fingerprint":"abc"}]}"#;
        let api_v1 = r#"{"status":"success","data":{"alerts":[{"labels":{"alertname":"X"},"state":"firing","activeAt":"2026-11-30T10:00:00.5Z"}]}}"#;
        let api_v2 = r#"[{"labels":{"alertname":"Y"},"status":{"state":"active"},"startsAt":"2026-11-30T10:00:00Z","endsAt":"2026-11-30T10:05:00Z"}]"#;
        let (a, _) = parse(webhook);
        assert_eq!(a[0].status, "firing");
        assert_eq!(a[0].ends_at, None, "the zero time means still firing");
        assert_eq!(a[0].annotations["summary"], "p99 over 1s");
        let (b, _) = parse(api_v1);
        assert_eq!(
            (b[0].status.as_str(), b[0].starts_at.as_deref()),
            ("firing", Some("2026-11-30T10:00:00.5Z"))
        );
        let (c, _) = parse(api_v2);
        assert_eq!(c[0].status, "active");
        assert_eq!(c[0].ends_at.as_deref(), Some("2026-11-30T10:05:00Z"));
    }

    #[test]
    fn times_convert_to_epoch_milliseconds() {
        assert_eq!(epoch_ms("1970-01-01T00:00:01.5Z"), Some(1500));
        assert_eq!(epoch_ms("not a time"), None);
    }

    #[test]
    fn an_entry_without_labels_is_counted_not_dropped_silently() {
        let (a, e) = parse(r#"{"alerts":[{"status":"firing"}]}"#);
        assert!(a.is_empty());
        assert_eq!(e.len(), 1);
    }
}
