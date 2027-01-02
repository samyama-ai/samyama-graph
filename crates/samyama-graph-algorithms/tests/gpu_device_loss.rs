//! A GPU lost or busy mid-kernel fails no query, and says so (HW-10, #2260).
//!
//! Each GPU-eligible algorithm is run through its public entry point -- the
//! code a query reaches -- on a graph routed to the GPU, with the read-back of
//! every kernel failed by `samyama_gpu::fault::READBACK`. The answer must equal
//! the CPU path's exactly (the fallback *is* the CPU path), and the warning
//! must carry the injected error. The second assertion is what proves the
//! fault was reached: an answer equal to the CPU's would also come from a run
//! that never left the CPU, which on a host with no GPU is every run.
//!
//! Its own test binary because it changes the process-wide dispatch threshold
//! and failpoint registry; the parity tests in the library change the same
//! threshold.
//!
//! Run: `cargo test -p samyama-graph-algorithms --features gpu,failpoints --test gpu_device_loss`
//! With `SAMYAMA_REQUIRE_GPU=1` a host without a GPU fails instead of skipping.

use samyama_gpu::fault::{INJECTED_LOSS, READBACK};
use samyama_graph_algorithms::cpu_fallback::LOG_TARGET;
use samyama_graph_algorithms::{
    article_rank, cdlp, count_triangles, hits, katz_centrality, local_clustering_coefficient,
    page_rank, personalised_page_rank, CdlpConfig, GraphView, NodeId, PageRankConfig,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const MIN_NODES_ENV: &str = samyama_gpu::threshold::MIN_GPU_NODES_ENV;

/// Above the dispatch threshold set below, so every algorithm goes to the GPU.
const NODES: usize = 2000;

/// One the `f32` kernel accepts: below `HITS_MIN_TOLERANCE` HITS never reaches
/// the GPU, and nothing would be injected.
const HITS_TOLERANCE: f64 = 1e-5;

/// Deterministic random graph, the same shape the parity tests use.
fn graph(n: usize, avg_degree: usize) -> GraphView {
    let index_to_node: Vec<NodeId> = (0..n).map(|i| i as NodeId).collect();
    let node_to_index: HashMap<NodeId, usize> = index_to_node
        .iter()
        .enumerate()
        .map(|(i, &id)| (id, i))
        .collect();
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };
    let mut outgoing = vec![Vec::new(); n];
    for (u, out) in outgoing.iter_mut().enumerate() {
        for _ in 0..avg_degree {
            let v = next() % n;
            if v != u {
                out.push(v);
            }
        }
    }
    let mut incoming = vec![Vec::new(); n];
    for (u, out) in outgoing.iter().enumerate() {
        for &v in out {
            incoming[v].push(u);
        }
    }
    GraphView::from_adjacency_list(n, index_to_node, node_to_index, outgoing, incoming, None)
}

fn pr_config() -> PageRankConfig {
    PageRankConfig {
        damping_factor: 0.85,
        iterations: 30,
        tolerance: 0.0,
        dangling_redistribution: false,
    }
}

/// Every answer, in a form that compares exactly.
#[derive(Debug, PartialEq)]
struct Answers {
    pagerank: Vec<(NodeId, u64)>,
    lcc: Vec<(NodeId, u64)>,
    triangles: u64,
    cdlp: Vec<(NodeId, NodeId)>,
    article_rank: Vec<u64>,
    katz: Vec<u64>,
    personalised: Vec<u64>,
    hits: (Vec<u64>, Vec<u64>),
}

fn bits(v: &[f64]) -> Vec<u64> {
    v.iter().map(|x| x.to_bits()).collect()
}

fn sorted_bits(m: &HashMap<NodeId, f64>) -> Vec<(NodeId, u64)> {
    let mut v: Vec<_> = m.iter().map(|(&k, &x)| (k, x.to_bits())).collect();
    v.sort_unstable();
    v
}

fn run_all(view: &GraphView) -> Answers {
    let mut labels: Vec<_> = cdlp(view, &CdlpConfig { max_iterations: 10 })
        .labels
        .into_iter()
        .collect();
    labels.sort_unstable();
    let (hubs, authorities) = hits(view, 500, HITS_TOLERANCE).expect("HITS converges");
    Answers {
        pagerank: sorted_bits(&page_rank(view, pr_config())),
        lcc: sorted_bits(&local_clustering_coefficient(view).coefficients),
        triangles: count_triangles(view) as u64,
        cdlp: labels,
        article_rank: bits(&article_rank(view, 0.85, 20)),
        // alpha below 1/lambda_max for an average degree of 8.
        katz: bits(&katz_centrality(view, 0.05, 1.0, 1000, 1e-6).expect("Katz converges")),
        personalised: bits(&personalised_page_rank(view, &[1, 2, 3], 0.85, 100, 1e-10)),
        hits: (bits(&hubs), bits(&authorities)),
    }
}

/// Records the message of every event on the GPU fallback target.
#[derive(Clone, Default)]
struct Messages(Arc<Mutex<Vec<String>>>);

struct Recorder(Messages);

struct MessageText<'a>(&'a mut String);

impl tracing::field::Visit for MessageText<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Recorder {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == LOG_TARGET
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut text = String::new();
        event.record(&mut MessageText(&mut text));
        (self.0).0.lock().unwrap().push(text);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// `run_all` under a recorder; the answers and what was logged.
fn run_logged(view: &GraphView) -> (Answers, Vec<String>) {
    let messages = Messages::default();
    let answers = tracing::subscriber::with_default(Recorder(messages.clone()), || run_all(view));
    let logged = messages.0.lock().unwrap().clone();
    (answers, logged)
}

const ALGORITHMS: [&str; 8] = [
    "PageRank",
    "CDLP",
    "LCC",
    "triangle count",
    "ArticleRank",
    "Katz",
    "personalised PageRank",
    "HITS",
];

fn kernel_failures<'a>(logged: &'a [String], algorithm: &str) -> Vec<&'a String> {
    let prefix = format!("{algorithm} ran on the CPU, not a GPU: the GPU kernel failed: ");
    logged.iter().filter(|m| m.starts_with(&prefix)).collect()
}

fn gpu_or_skip() -> bool {
    if samyama_gpu::gpu_available() {
        return true;
    }
    assert!(
        std::env::var("SAMYAMA_REQUIRE_GPU").as_deref() != Ok("1"),
        "SAMYAMA_REQUIRE_GPU=1 and no GPU is available: failing instead of skipping"
    );
    eprintln!("[gpu-device-loss] no GPU on this host: skipping; nothing was injected");
    false
}

#[test]
fn a_lost_or_busy_device_mid_kernel_falls_back_to_the_cpu_answer_and_says_why() {
    if !gpu_or_skip() {
        return;
    }
    let view = graph(NODES, 8);
    let scenario = fail::FailScenario::setup();

    // The CPU answer: a threshold no graph here clears keeps every one on the CPU.
    std::env::set_var(MIN_NODES_ENV, "100000000");
    let cpu = run_all(&view);

    std::env::set_var(MIN_NODES_ENV, "1000");

    // Control: with nothing injected, every algorithm reaches the GPU and none
    // reports a kernel failure, so a failure seen below is the injection's.
    let (_gpu, logged) = run_logged(&view);
    for algorithm in ALGORITHMS {
        assert!(
            kernel_failures(&logged, algorithm).is_empty(),
            "{algorithm} failed on the GPU with nothing injected: {logged:?}"
        );
    }

    for (action, expected) in [
        ("return(lost)", INJECTED_LOSS),
        ("return(timeout)", "GPU computation timed out"),
    ] {
        fail::cfg(READBACK, action).unwrap();
        let (answers, logged) = run_logged(&view);
        fail::remove(READBACK);

        assert_eq!(
            answers, cpu,
            "with `{action}` at {READBACK}, an answer differs from the CPU path's"
        );
        for algorithm in ALGORITHMS {
            let failures = kernel_failures(&logged, algorithm);
            assert!(
                failures.iter().any(|m| m.contains(expected)),
                "{algorithm} with `{action}`: no warning naming `{expected}`; logged {logged:?}"
            );
            // One call, one try at the GPU: a dispatch inside an iteration loop
            // retries the lost device, and warns, once per iteration.
            assert_eq!(
                failures.len(),
                1,
                "{algorithm} with `{action}` tried the GPU more than once"
            );
        }
    }

    std::env::remove_var(MIN_NODES_ENV);
    scenario.teardown();
}
