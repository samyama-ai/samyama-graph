//! What per-operator spans cost a query (#2077).
//!
//! One 2-hop count over a synthetic graph, timed in three modes, interleaved
//! round by round so drift on the host lands on all three:
//!
//! - `off`      no subscriber: what a server without OTLP export runs;
//! - `export`   the server's export layer installed, operator spans not sampled;
//! - `sampled`  the same, every query sampled (`SAMYAMA_OTEL_OPERATOR_SAMPLE=1`).
//!
//! The exporter discards what it receives, so the cost measured is building
//! the spans, not sending them.
//!
//!     cargo run --release --example operator_span_overhead -- [nodes] [rounds]

// Timed on the allocator that ships, as every measuring example is.
#[global_allocator]
static GLOBAL: samyama::allocator::Shipped = samyama::allocator::SHIPPED;

#[cfg(feature = "otel")]
fn main() {
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
    use samyama::graph::GraphStore;
    use samyama::query::executor::operator_trace;
    use samyama::query::QueryEngine;
    use std::time::{Duration, Instant};
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Debug)]
    struct Discard;
    impl SpanExporter for Discard {
        async fn export(&self, _batch: Vec<SpanData>) -> OTelSdkResult {
            Ok(())
        }
    }

    let args: Vec<usize> = std::env::args().skip(1).filter_map(|a| a.parse().ok()).collect();
    let nodes = args.first().copied().unwrap_or(20_000);
    let rounds = args.get(1).copied().unwrap_or(200);

    let mut s = GraphStore::new();
    let ids: Vec<_> = (0..nodes).map(|_| s.create_node("P")).collect();
    for i in 0..nodes {
        for k in [1, 7, 31, 101] {
            s.create_edge(ids[i], ids[(i * 13 + k) % nodes], "R").unwrap();
        }
    }
    let q = "MATCH (a:P)-[:R]->(b)-[:R]->(c) RETURN count(c)";
    let engine = QueryEngine::new();
    let expected = engine.execute(q, &s).unwrap().records.len();

    let provider = SdkTracerProvider::builder().with_simple_exporter(Discard).build();
    let export = tracing_subscriber::registry().with(samyama::otel::layer(&provider));
    let dispatch = tracing::Dispatch::new(export);

    let time = |mode: &str| -> Duration {
        let run = || {
            let t = Instant::now();
            let rows = engine.execute(q, &s).unwrap().records.len();
            assert_eq!(rows, expected);
            t.elapsed()
        };
        match mode {
            "off" => run(),
            "export" => {
                operator_trace::set_sample_every(0);
                tracing::dispatcher::with_default(&dispatch, run)
            }
            _ => {
                operator_trace::set_sample_every(1);
                let d = tracing::dispatcher::with_default(&dispatch, run);
                operator_trace::set_sample_every(0);
                d
            }
        }
    };

    let modes = ["off", "export", "sampled"];
    for m in modes {
        for _ in 0..5 {
            time(m); // warm-up
        }
    }
    let mut samples: Vec<Vec<Duration>> = vec![Vec::new(); modes.len()];
    for _ in 0..rounds {
        for (i, m) in modes.iter().enumerate() {
            samples[i].push(time(m));
        }
    }
    println!("{nodes} nodes, {} edges, {rounds} rounds, query: {q}", nodes * 4);
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let median = |v: &mut Vec<Duration>| {
        v.sort();
        v[v.len() / 2]
    };
    let base = median(&mut samples[0].clone());
    for (i, m) in modes.iter().enumerate() {
        let mut v = samples[i].clone();
        let med = median(&mut v);
        let p90 = v[v.len() * 9 / 10];
        println!(
            "{m:<8} median {:>8.3} ms  p90 {:>8.3} ms  {:.2}x off",
            ms(med),
            ms(p90),
            ms(med) / ms(base)
        );
    }
}

#[cfg(not(feature = "otel"))]
fn main() {
    eprintln!("needs the `otel` feature (on by default)");
}
