//! The Prometheus text exposition format, and OpenMetrics text.
//!
//! <https://prometheus.io/docs/instrumenting/exposition_formats/> and
//! <https://github.com/OpenObservability/OpenMetrics/blob/main/specification/OpenMetrics.md>.

use std::collections::BTreeMap;

/// One sample line.
#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub metric: String,
    pub labels: BTreeMap<String, String>,
    pub value: f64,
    /// Milliseconds since the epoch, when the line carried a timestamp.
    pub timestamp_ms: Option<i64>,
    /// The `# TYPE` of its family, when one was declared.
    pub kind: Option<String>,
}

/// Every sample in `text`, and a description of each line that could not be
/// read. Comments other than `# TYPE` are skipped; `# EOF` ends the input.
pub fn parse(text: &str) -> (Vec<Sample>, Vec<String>) {
    let mut types: BTreeMap<String, String> = BTreeMap::new();
    let mut out = Vec::new();
    let mut errors = Vec::new();
    for (n, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('#') {
            let mut parts = rest.split_whitespace();
            match (parts.next(), parts.next(), parts.next()) {
                (Some("TYPE"), Some(name), Some(kind)) => {
                    types.insert(name.to_string(), kind.to_string());
                }
                (Some("EOF"), None, None) => break,
                _ => {}
            }
            continue;
        }
        match parse_line(line) {
            Ok(mut s) => {
                s.kind = family(&s.metric, &types);
                out.push(s);
            }
            Err(e) => errors.push(format!("line {}: {e}: `{}`", n + 1, truncate(line))),
        }
    }
    (out, errors)
}

/// The declared type of the family a sample belongs to: a histogram's
/// `x_bucket`, `x_sum` and `x_count` belong to `x`, a counter's `x_total` to `x`.
fn family(metric: &str, types: &BTreeMap<String, String>) -> Option<String> {
    if let Some(t) = types.get(metric) {
        return Some(t.clone());
    }
    [
        "_bucket", "_sum", "_count", "_total", "_created", "_gsum", "_gcount", "_info",
    ]
    .iter()
    .find_map(|suffix| {
        metric
            .strip_suffix(suffix)
            .and_then(|base| types.get(base))
            .cloned()
    })
}

fn truncate(s: &str) -> &str {
    &s[..s.len().min(120)]
}

fn parse_line(line: &str) -> Result<Sample, String> {
    let (metric, rest) = match line.find(['{', ' ', '\t']) {
        Some(i) => (&line[..i], &line[i..]),
        None => return Err("no value".into()),
    };
    if metric.is_empty() {
        return Err("no metric name".into());
    }
    let (labels, rest) = if let Some(body) = rest.strip_prefix('{') {
        parse_labels(body)?
    } else {
        (BTreeMap::new(), rest)
    };
    let mut fields = rest.split_whitespace();
    let value = parse_value(fields.next().ok_or("no value")?)?;
    let timestamp_ms = match fields.next() {
        Some(t) => Some(parse_timestamp(t)?),
        None => None,
    };
    Ok(Sample {
        metric: metric.to_string(),
        labels,
        value,
        timestamp_ms,
        kind: None,
    })
}

/// `l1="v1",l2="v2"}` and what follows it.
fn parse_labels(body: &str) -> Result<(BTreeMap<String, String>, &str), String> {
    let mut labels = BTreeMap::new();
    let bytes = body.as_bytes();
    let mut i = 0;
    loop {
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b',') {
            i += 1;
        }
        if i < bytes.len() && bytes[i] == b'}' {
            return Ok((labels, &body[i + 1..]));
        }
        let start = i;
        while i < bytes.len() && bytes[i] != b'=' {
            i += 1;
        }
        if i >= bytes.len() {
            return Err("unterminated label set".into());
        }
        let name = body[start..i].trim().to_string();
        i += 1;
        if i >= bytes.len() || bytes[i] != b'"' {
            return Err(format!("label `{name}` has no quoted value"));
        }
        i += 1;
        let mut value = String::new();
        loop {
            match bytes.get(i) {
                None => return Err(format!("label `{name}`: unterminated value")),
                Some(b'"') => {
                    i += 1;
                    break;
                }
                Some(b'\\') => {
                    match bytes.get(i + 1) {
                        Some(b'n') => value.push('\n'),
                        Some(b'"') => value.push('"'),
                        Some(b'\\') => value.push('\\'),
                        Some(&c) => {
                            value.push('\\');
                            value.push(c as char);
                        }
                        None => return Err(format!("label `{name}`: dangling escape")),
                    }
                    i += 2;
                }
                Some(_) => {
                    // A whole UTF-8 character, not one byte of it.
                    let ch = body[i..].chars().next().unwrap();
                    value.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
        labels.insert(name, value);
    }
}

fn parse_value(s: &str) -> Result<f64, String> {
    match s {
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        "NaN" => Ok(f64::NAN),
        _ => s
            .parse()
            .map_err(|_| format!("value `{s}` is not a number")),
    }
}

/// Prometheus writes milliseconds as an integer; OpenMetrics writes seconds,
/// possibly fractional. A value below 1e11 is read as seconds: as milliseconds
/// it would be before March 1973.
fn parse_timestamp(s: &str) -> Result<i64, String> {
    let v: f64 = s
        .parse()
        .map_err(|_| format!("timestamp `{s}` is not a number"))?;
    if !v.is_finite() {
        return Err(format!("timestamp `{s}` is not finite"));
    }
    Ok(if v.abs() < 1e11 {
        (v * 1000.0).round() as i64
    } else {
        v.round() as i64
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_labels_values_timestamps_and_types() {
        let text = "# HELP http_requests_total Requests.\n\
                    # TYPE http_requests_total counter\n\
                    http_requests_total{method=\"post\",code=\"200\"} 1027 1395066363000\n\
                    http_requests_total{method=\"post\",code=\"400\"}    3 1395066363000\n\
                    # TYPE up gauge\n\
                    up 1\n";
        let (s, e) = parse(text);
        assert!(e.is_empty(), "{e:?}");
        assert_eq!(s.len(), 3);
        assert_eq!(s[0].labels["code"], "200");
        assert_eq!(s[0].value, 1027.0);
        assert_eq!(s[0].timestamp_ms, Some(1_395_066_363_000));
        assert_eq!(s[0].kind.as_deref(), Some("counter"));
        assert_eq!(s[2].timestamp_ms, None);
    }

    #[test]
    fn histogram_parts_belong_to_their_family() {
        let text = "# TYPE latency histogram\nlatency_bucket{le=\"0.5\"} 3\nlatency_sum 1.5\nlatency_count 4\n";
        let (s, _) = parse(text);
        assert!(s.iter().all(|x| x.kind.as_deref() == Some("histogram")));
        assert_eq!(s[0].labels["le"], "0.5");
    }

    #[test]
    fn escapes_infinities_and_nan() {
        let (s, e) = parse("m{path=\"C:\\\\dir\",msg=\"say \\\"hi\\\"\\n\"} +Inf\nn NaN\n");
        assert!(e.is_empty(), "{e:?}");
        assert_eq!(s[0].labels["path"], "C:\\dir");
        assert_eq!(s[0].labels["msg"], "say \"hi\"\n");
        assert!(s[0].value.is_infinite());
        assert!(s[1].value.is_nan());
    }

    #[test]
    fn openmetrics_seconds_are_read_as_seconds_and_eof_ends_it() {
        let (s, _) = parse("# TYPE a gauge\na 1 1520879607.789\n# EOF\nafter 1\n");
        assert_eq!(s.len(), 1, "nothing after # EOF");
        assert_eq!(s[0].timestamp_ms, Some(1_520_879_607_789));
    }

    #[test]
    fn a_bad_line_is_reported_and_the_rest_are_read() {
        let (s, e) = parse("good 1\nbad{x=\"1\" 2\nworse abc\nalso_good 2\n");
        assert_eq!(s.len(), 2);
        assert_eq!(e.len(), 2, "{e:?}");
        assert!(e[0].starts_with("line 2"), "{e:?}");
    }
}
