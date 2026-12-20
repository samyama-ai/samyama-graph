//! OpenTelemetry traces in OTLP's JSON encoding.
//!
//! An `ExportTraceServiceRequest` (`{"resourceSpans": [...]}`), as the
//! collector's `file` exporter writes it -- one request per line -- or as a
//! single document. Field names are accepted in protobuf-JSON's lowerCamelCase
//! and in the proto's snake_case, and 64-bit integers as strings or numbers,
//! because the encoding allows all of them.
//! <https://opentelemetry.io/docs/specs/otlp/#json-protobuf-encoding>

use serde_json::Value as J;
use std::collections::BTreeMap;

/// One span, reduced to what the call graph needs.
#[derive(Clone, Debug, PartialEq)]
pub struct Span {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub name: String,
    /// The resource the span came from: `service.name`, `k8s.pod.name`, ...
    pub resource: BTreeMap<String, String>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub error: bool,
}

fn field<'a>(v: &'a J, names: &[&str]) -> Option<&'a J> {
    names.iter().find_map(|n| v.get(*n))
}

fn as_u64(v: Option<&J>) -> u64 {
    match v {
        Some(J::String(s)) => s.parse().unwrap_or(0),
        Some(J::Number(n)) => n.as_u64().unwrap_or(0),
        _ => 0,
    }
}

/// An OTLP `AnyValue` as a string; arrays and maps as their JSON.
fn any_value(v: &J) -> String {
    if let Some(s) = field(v, &["stringValue", "string_value"]).and_then(J::as_str) {
        return s.to_string();
    }
    for k in [
        "intValue",
        "int_value",
        "doubleValue",
        "double_value",
        "boolValue",
        "bool_value",
    ] {
        if let Some(x) = v.get(k) {
            return match x {
                J::String(s) => s.clone(),
                other => other.to_string(),
            };
        }
    }
    v.to_string()
}

fn attributes(v: Option<&J>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for a in v.and_then(J::as_array).into_iter().flatten() {
        if let (Some(k), Some(val)) = (a.get("key").and_then(J::as_str), a.get("value")) {
            out.insert(k.to_string(), any_value(val));
        }
    }
    out
}

/// Whether a span's status is an error: code 2, or `STATUS_CODE_ERROR`.
fn is_error(span: &J) -> bool {
    match span.get("status").and_then(|s| s.get("code")) {
        Some(J::Number(n)) => n.as_u64() == Some(2),
        Some(J::String(s)) => s == "STATUS_CODE_ERROR" || s == "2",
        _ => false,
    }
}

/// The spans in one `ExportTraceServiceRequest`.
pub fn spans_in(request: &J) -> Vec<Span> {
    let mut out = Vec::new();
    for rs in field(request, &["resourceSpans", "resource_spans"])
        .and_then(J::as_array)
        .into_iter()
        .flatten()
    {
        let resource = attributes(rs.get("resource").and_then(|r| r.get("attributes")));
        // `instrumentationLibrarySpans` is the name before OTLP 0.15.
        let scopes = field(
            rs,
            &["scopeSpans", "scope_spans", "instrumentationLibrarySpans"],
        );
        for ss in scopes.and_then(J::as_array).into_iter().flatten() {
            for s in ss.get("spans").and_then(J::as_array).into_iter().flatten() {
                let id = |names: &[&str]| {
                    field(s, names)
                        .and_then(J::as_str)
                        .unwrap_or("")
                        .to_string()
                };
                out.push(Span {
                    trace_id: id(&["traceId", "trace_id"]),
                    span_id: id(&["spanId", "span_id"]),
                    parent_span_id: id(&["parentSpanId", "parent_span_id"]),
                    name: s.get("name").and_then(J::as_str).unwrap_or("").to_string(),
                    resource: resource.clone(),
                    start_ns: as_u64(field(s, &["startTimeUnixNano", "start_time_unix_nano"])),
                    end_ns: as_u64(field(s, &["endTimeUnixNano", "end_time_unix_nano"])),
                    error: is_error(s),
                });
            }
        }
    }
    out
}

/// Every span in `text`: one JSON document, or one per line.
pub fn parse(text: &str) -> (Vec<Span>, Vec<String>) {
    if let Ok(doc) = serde_json::from_str::<J>(text) {
        return (spans_in(&doc), Vec::new());
    }
    let mut spans = Vec::new();
    let mut errors = Vec::new();
    for (n, line) in text
        .lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty())
    {
        match serde_json::from_str::<J>(line) {
            Ok(doc) => spans.extend(spans_in(&doc)),
            Err(e) => errors.push(format!("line {}: not JSON: {e}", n + 1)),
        }
    }
    (spans, errors)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_and_snake_case_and_string_or_number_times_read_the_same() {
        let camel = r#"{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"cart"}}]},
            "scopeSpans":[{"spans":[{"traceId":"t1","spanId":"s1","parentSpanId":"","name":"GET",
            "startTimeUnixNano":"1000","endTimeUnixNano":"3000","status":{"code":2}}]}]}]}"#;
        let snake = r#"{"resource_spans":[{"resource":{"attributes":[{"key":"service.name","value":{"string_value":"cart"}}]},
            "scope_spans":[{"spans":[{"trace_id":"t1","span_id":"s1","parent_span_id":"","name":"GET",
            "start_time_unix_nano":1000,"end_time_unix_nano":3000,"status":{"code":"STATUS_CODE_ERROR"}}]}]}]}"#;
        let (a, _) = parse(camel);
        let (b, _) = parse(snake);
        assert_eq!(a, b);
        assert_eq!(a[0].resource["service.name"], "cart");
        assert_eq!(a[0].end_ns - a[0].start_ns, 2000);
        assert!(a[0].error);
    }

    #[test]
    fn one_request_per_line_as_the_collector_writes_it() {
        let line = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"t","spanId":"a","name":"x"}]}]}]}"#;
        let (s, e) = parse(&format!("{line}\n{line}\nnot json\n"));
        assert_eq!(s.len(), 2);
        assert_eq!(e.len(), 1, "the bad line is reported: {e:?}");
    }
}
